"""PostgreSQL two-phase-commit participant for Catalog reservations (LM-014)."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol
from uuid import UUID

from ledgermesh_messaging import record_prepared_hold
from psycopg import connect, sql
from psycopg.errors import LockNotAvailable, UniqueViolation
from sqlalchemy import Engine, insert, select, text, update
from sqlalchemy.engine import make_url

from services.catalog.app.db.schema import participant_transactions, reservations
from services.catalog.app.errors import (
    ParticipantConflict,
    ParticipantTransactionNotFound,
    StaleFencingToken,
)
from services.catalog.app.fencing import check_fencing_token
from services.catalog.app.repository import MAX_VERSION_ATTEMPTS

logger = logging.getLogger(__name__)

# A prepare that waits on the row lock of an already PREPARED transaction holds a
# pooled connection until the Coordinator decides that transaction. If every pooled
# connection is held that way, the decision that would release the lock cannot get
# one, and the participant stays stuck (LM-057). So:
# - only a few prepares run at once; the rest queue without holding a connection,
#   which leaves the rest of the pool for commit/abort, and
# - a prepare that cannot get its row lock in time votes NO instead of waiting forever.
DEFAULT_PREPARE_SLOTS = int(os.environ.get("CATALOG_PREPARE_SLOTS", "4"))
DEFAULT_PREPARE_LOCK_TIMEOUT_MS = int(os.environ.get("CATALOG_PREPARE_LOCK_TIMEOUT_MS", "5000"))


@dataclass(frozen=True)
class ParticipantRecord:
    transaction_id: UUID
    state: str
    updated_at: datetime


class CatalogParticipantRepository(Protocol):
    def prepare(
        self,
        transaction_id: UUID,
        correlation_id: UUID,
        reward_id: str,
        quantity: int,
        expected_reward_version: int,
        expected_point_cost: int,
        fencing_token: int = 0,
    ) -> ParticipantRecord: ...

    def commit(self, transaction_id: UUID, fencing_token: int = 0) -> ParticipantRecord: ...

    def abort(self, transaction_id: UUID, fencing_token: int = 0) -> ParticipantRecord: ...

    def get(self, transaction_id: UUID) -> ParticipantRecord: ...


def request_hash(
    correlation_id: UUID,
    reward_id: str,
    quantity: int,
    expected_reward_version: int,
    expected_point_cost: int,
) -> str:
    payload = json.dumps(
        {
            "correlation_id": str(correlation_id),
            "expected_point_cost": expected_point_cost,
            "expected_reward_version": expected_reward_version,
            "quantity": quantity,
            "reward_id": reward_id,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode()).hexdigest()


def prepared_gid(transaction_id: UUID) -> str:
    return f"ledgermesh:catalog:{transaction_id}"


class PostgresCatalogParticipantRepository:
    def __init__(
        self,
        engine: Engine,
        *,
        prepare_slots: int = DEFAULT_PREPARE_SLOTS,
        prepare_lock_timeout_ms: int = DEFAULT_PREPARE_LOCK_TIMEOUT_MS,
    ) -> None:
        self.engine = engine
        self._prepare_slots = threading.BoundedSemaphore(max(prepare_slots, 1))
        self._prepare_lock_timeout_ms = prepare_lock_timeout_ms

    @contextmanager
    def _transaction_lock(self, transaction_id: UUID) -> Iterator[None]:
        connection = self.engine.connect().execution_options(isolation_level="AUTOCOMMIT")
        key = str(transaction_id)
        connection.execute(text("SELECT pg_advisory_lock(hashtextextended(:key, 0))"), {"key": key})
        try:
            yield
        finally:
            connection.execute(
                text("SELECT pg_advisory_unlock(hashtextextended(:key, 0))"), {"key": key}
            )
            connection.close()

    def prepare(
        self,
        transaction_id: UUID,
        correlation_id: UUID,
        reward_id: str,
        quantity: int,
        expected_reward_version: int,
        expected_point_cost: int,
        fencing_token: int = 0,
    ) -> ParticipantRecord:
        expected_hash = request_hash(
            correlation_id,
            reward_id,
            quantity,
            expected_reward_version,
            expected_point_cost,
        )
        with self._prepare_slots, self._transaction_lock(transaction_id):
            accepted, highest = check_fencing_token(
                self.engine,
                fencing_token,
                transaction_id,
                "catalog.prepare",
                "two_phase_commit",
            )
            if not accepted:
                raise StaleFencingToken(
                    f"fencing token {fencing_token} is older than accepted token {highest}",
                    transaction_id,
                )
            return self._prepare_fenced(
                transaction_id,
                correlation_id,
                reward_id,
                quantity,
                expected_reward_version,
                expected_point_cost,
                fencing_token,
                expected_hash,
            )

    def _prepare_fenced(
        self,
        transaction_id: UUID,
        correlation_id: UUID,
        reward_id: str,
        quantity: int,
        expected_reward_version: int,
        expected_point_cost: int,
        fencing_token: int,
        expected_hash: str,
    ) -> ParticipantRecord:
        existing = self._load(transaction_id)
        if existing is not None:
            if existing.request_hash is None:
                return self._record(existing)
            if existing.request_hash != expected_hash:
                raise ParticipantConflict(
                    "The transaction ID is already associated with a different prepare request.",
                    transaction_id,
                )
            if existing.state != "IN_DOUBT":
                return self._record(existing)
            reconciled = self._reconcile_in_doubt(transaction_id)
            if reconciled is not None:
                return reconciled
        else:
            self._insert_claim(
                transaction_id,
                correlation_id,
                reward_id,
                quantity,
                expected_hash,
            )

        if self._effect_exists(transaction_id):
            self._set_state(transaction_id, "ABORTED")
            raise ParticipantConflict(
                "The transaction ID is already used by a Catalog reservation.", transaction_id
            )
        try:
            vote = self._prepare_business_transaction(
                transaction_id,
                reward_id,
                quantity,
                expected_point_cost,
            )
        except UniqueViolation as error:
            self._set_state(transaction_id, "ABORTED")
            raise ParticipantConflict(
                "The transaction ID is already used by a Catalog reservation.", transaction_id
            ) from error
        return self._set_state(transaction_id, vote)

    def commit(self, transaction_id: UUID, fencing_token: int = 0) -> ParticipantRecord:
        with self._transaction_lock(transaction_id):
            self._accept_decision_token(transaction_id, "catalog.commit", fencing_token)
            current = self._load(transaction_id)
            if current is None:
                raise ParticipantTransactionNotFound(
                    "The transaction is unknown to the Catalog participant.", transaction_id
                )
            if current.state == "COMMITTED":
                return self._record(current)
            if current.state == "ABORTED":
                raise ParticipantConflict(
                    "An aborted Catalog transaction cannot be committed.", transaction_id
                )
            if self._prepared_exists(transaction_id):
                self._finish_prepared(transaction_id, commit=True)
                record_prepared_hold(
                    service="catalog", decision="commit", prepared_at=current.updated_at
                )
            elif not self._effect_exists(transaction_id):
                raise ParticipantConflict(
                    "No durable prepared Catalog transaction exists to commit.", transaction_id
                )
            return self._set_state(transaction_id, "COMMITTED")

    def abort(self, transaction_id: UUID, fencing_token: int = 0) -> ParticipantRecord:
        with self._transaction_lock(transaction_id):
            self._accept_decision_token(transaction_id, "catalog.abort", fencing_token)
            current = self._load(transaction_id)
            if current is None:
                with self.engine.begin() as connection:
                    row = connection.execute(
                        insert(participant_transactions)
                        .values(transaction_id=transaction_id, state="ABORTED")
                        .returning(*participant_transactions.c)
                    ).one()
                return self._record(row)
            if current.state == "ABORTED":
                return self._record(current)
            if current.state == "COMMITTED" or self._effect_exists(transaction_id):
                if current.state != "COMMITTED":
                    self._set_state(transaction_id, "COMMITTED")
                raise ParticipantConflict(
                    "A committed Catalog transaction cannot be aborted.", transaction_id
                )
            if self._prepared_exists(transaction_id):
                self._finish_prepared(transaction_id, commit=False)
                record_prepared_hold(
                    service="catalog", decision="abort", prepared_at=current.updated_at
                )
            return self._set_state(transaction_id, "ABORTED")

    def get(self, transaction_id: UUID) -> ParticipantRecord:
        current = self._load(transaction_id)
        if current is None:
            raise ParticipantTransactionNotFound(
                "The transaction is unknown to the Catalog participant.", transaction_id
            )
        return self._record(current)

    def _accept_decision_token(self, transaction_id: UUID, command_type: str, token: int) -> None:
        accepted, highest = check_fencing_token(
            self.engine, token, transaction_id, command_type, "two_phase_commit"
        )
        if not accepted:
            raise StaleFencingToken(
                f"fencing token {token} is older than accepted token {highest}", transaction_id
            )

    def _insert_claim(
        self,
        transaction_id: UUID,
        correlation_id: UUID,
        reward_id: str,
        quantity: int,
        expected_hash: str,
    ) -> None:
        with self.engine.begin() as connection:
            connection.execute(
                insert(participant_transactions).values(
                    transaction_id=transaction_id,
                    state="IN_DOUBT",
                    correlation_id=correlation_id,
                    reward_id=reward_id,
                    quantity=quantity,
                    request_hash=expected_hash,
                )
            )

    def _prepare_business_transaction(
        self,
        transaction_id: UUID,
        reward_id: str,
        quantity: int,
        expected_point_cost: int,
    ) -> str:
        url = make_url(self.engine.url.render_as_string(hide_password=False)).set(
            drivername="postgresql"
        )
        connection = connect(url.render_as_string(hide_password=False))
        try:
            # Wait for a row lock held by another PREPARED transaction only for a
            # bounded time; past that, vote NO rather than hold the slot forever.
            connection.execute(
                "SELECT set_config('lock_timeout', %s, false)",
                (f"{self._prepare_lock_timeout_ms}ms",),
            )
            # Optimistic concurrency, as in the Catalog repository and the Wallet participant
            # (ADR-001 section 8): read the reward, decide from what is there now, then update
            # only if its version is unchanged. A lost race reloads and decides again; running
            # out of attempts votes NO. The version the Coordinator quoted is NOT compared:
            # every reservation bumps it, so racing redemptions of one reward would all be
            # stale but the first, and participants must not reject on a Coordinator-supplied
            # aggregate version (section 8.2). The quoted price is still checked, because the
            # Wallet has already priced the redemption with it.
            for _attempt in range(MAX_VERSION_ATTEMPTS):
                reward = connection.execute(
                    "SELECT version, point_cost, available_inventory FROM rewards "
                    "WHERE reward_id = %s",
                    (reward_id,),
                ).fetchone()
                if reward is None:
                    connection.rollback()
                    return "ABORTED"  # unknown reward
                version, point_cost, available = reward
                if point_cost != expected_point_cost or available < quantity:
                    connection.rollback()
                    return "ABORTED"  # the price moved, or not enough stock
                reserved = connection.execute(
                    """
                    UPDATE rewards
                       SET available_inventory = available_inventory - %s,
                           version = version + 1,
                           updated_at = now()
                     WHERE reward_id = %s
                       AND version = %s
                       AND point_cost = %s
                       AND available_inventory >= %s
                    RETURNING version
                    """,
                    (quantity, reward_id, version, expected_point_cost, quantity),
                ).fetchone()
                if reserved is not None:
                    break
            else:
                connection.rollback()
                return "ABORTED"  # kept losing the race

            connection.execute(
                """
                INSERT INTO reservations
                    (transaction_id, reward_id, quantity, status)
                VALUES (%s, %s, %s, 'reserved')
                """,
                (transaction_id, reward_id, quantity),
            )
            connection.execute(
                sql.SQL("PREPARE TRANSACTION {}").format(sql.Literal(prepared_gid(transaction_id)))
            )
            return "PREPARED"
        except LockNotAvailable:
            logger.warning(
                "2PC prepare voted NO: row lock not available within %d ms",
                self._prepare_lock_timeout_ms,
                extra={"transaction_id": transaction_id},
            )
            connection.rollback()
            return "ABORTED"
        finally:
            connection.close()

    def _reconcile_in_doubt(self, transaction_id: UUID) -> ParticipantRecord | None:
        if self._prepared_exists(transaction_id):
            return self._set_state(transaction_id, "PREPARED")
        if self._effect_exists(transaction_id):
            return self._set_state(transaction_id, "COMMITTED")
        return None

    def _load(self, transaction_id: UUID):
        with self.engine.connect() as connection:
            return connection.execute(
                select(participant_transactions).where(
                    participant_transactions.c.transaction_id == transaction_id
                )
            ).one_or_none()

    def _set_state(self, transaction_id: UUID, state: str) -> ParticipantRecord:
        with self.engine.begin() as connection:
            row = connection.execute(
                update(participant_transactions)
                .where(participant_transactions.c.transaction_id == transaction_id)
                .values(state=state, updated_at=datetime.now(UTC))
                .returning(*participant_transactions.c)
            ).one()
        logger.info(
            "2PC participant is %s",
            state,
            extra={
                "transaction_id": transaction_id,
                "correlation_id": row.correlation_id,
                "state": state,
            },
        )
        return self._record(row)

    def _prepared_exists(self, transaction_id: UUID) -> bool:
        with self.engine.connect() as connection:
            return bool(
                connection.scalar(
                    text(
                        "SELECT EXISTS (SELECT 1 FROM pg_prepared_xacts "
                        "WHERE database = current_database() AND gid = :gid)"
                    ),
                    {"gid": prepared_gid(transaction_id)},
                )
            )

    def _effect_exists(self, transaction_id: UUID) -> bool:
        with self.engine.connect() as connection:
            return bool(
                connection.scalar(
                    select(reservations.c.id).where(
                        reservations.c.transaction_id == transaction_id,
                        reservations.c.status == "reserved",
                    )
                )
            )

    def _finish_prepared(self, transaction_id: UUID, *, commit: bool) -> None:
        verb = "COMMIT" if commit else "ROLLBACK"
        literal = "'" + prepared_gid(transaction_id).replace("'", "''") + "'"
        with self.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            connection.exec_driver_sql(f"{verb} PREPARED {literal}")

    @staticmethod
    def _record(row) -> ParticipantRecord:
        return ParticipantRecord(row.transaction_id, row.state, row.updated_at)
