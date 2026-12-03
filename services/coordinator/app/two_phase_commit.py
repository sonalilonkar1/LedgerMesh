"""Durable Two-Phase Commit orchestration for redemptions (LM-015)."""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import Protocol
from uuid import UUID

import httpx
from ledgermesh_messaging import CORRELATION_HEADER, log_context, trace_engine
from ledgermesh_messaging.logs import current_context
from sqlalchemy import Engine, create_engine

from services.coordinator.app.errors import InvalidTransition
from services.coordinator.app.repository import PostgresCoordinatorRepository, WorkflowRecord

logger = logging.getLogger(__name__)


def _propagate_correlation(request: httpx.Request) -> None:
    """Send the bound correlation id, so participant logs join this transaction."""
    if correlation_id := current_context().get("correlation_id"):
        request.headers[CORRELATION_HEADER] = str(correlation_id)


def _participant_client(base_url: str, timeout: float) -> httpx.Client:
    return httpx.Client(
        base_url=base_url, timeout=timeout, event_hooks={"request": [_propagate_correlation]}
    )


@dataclass(frozen=True)
class ParticipantVote:
    state: str


@dataclass(frozen=True)
class RewardQuote:
    point_cost: int
    version: int


class WalletParticipant(Protocol):
    def prepare(self, record: WorkflowRecord) -> ParticipantVote: ...

    def commit(self, transaction_id: UUID, fencing_token: int = 0) -> None: ...

    def abort(self, transaction_id: UUID, fencing_token: int = 0) -> None: ...


class CatalogParticipant(Protocol):
    def quote(self, reward_id: str) -> RewardQuote: ...

    def prepare(self, record: WorkflowRecord) -> ParticipantVote: ...

    def commit(self, transaction_id: UUID, fencing_token: int = 0) -> None: ...

    def abort(self, transaction_id: UUID, fencing_token: int = 0) -> None: ...


class ParticipantUnavailable(RuntimeError):
    pass


class LeadershipUnavailable(RuntimeError):
    """The instance lost its lease and must leave durable work for recovery."""


class HttpWalletParticipant:
    def __init__(self, base_url: str, timeout: float = 2.0) -> None:
        self.client = _participant_client(base_url, timeout)

    def prepare(self, record: WorkflowRecord) -> ParticipantVote:
        response = self.client.post(
            f"/v1/transactions/{record.transaction_id}/prepare",
            json={
                "correlation_id": str(record.correlation_id),
                "user_id": record.user_id,
                "points": record.total_points,
                "fencing_token": record.fencing_token,
            },
        )
        return ParticipantVote(_participant_state(response))

    def commit(self, transaction_id: UUID, fencing_token: int = 0) -> None:
        _final_ack(
            self.client.post(
                f"/v1/transactions/{transaction_id}/commit",
                headers={"X-Fencing-Token": str(fencing_token)},
            )
        )

    def abort(self, transaction_id: UUID, fencing_token: int = 0) -> None:
        _final_ack(
            self.client.post(
                f"/v1/transactions/{transaction_id}/abort",
                headers={"X-Fencing-Token": str(fencing_token)},
            )
        )


class HttpCatalogParticipant:
    def __init__(self, base_url: str, timeout: float = 2.0) -> None:
        self.client = _participant_client(base_url, timeout)

    def quote(self, reward_id: str) -> RewardQuote:
        response = self.client.get(f"/v1/rewards/{reward_id}")
        if response.status_code != 200:
            raise ParticipantUnavailable(f"Catalog quote failed with HTTP {response.status_code}")
        body = response.json()
        return RewardQuote(point_cost=body["point_cost"], version=body["version"])

    def prepare(self, record: WorkflowRecord) -> ParticipantVote:
        response = self.client.post(
            f"/v1/transactions/{record.transaction_id}/prepare",
            json={
                "correlation_id": str(record.correlation_id),
                "reward_id": record.reward_id,
                "quantity": record.quantity,
                "expected_reward_version": record.reward_version,
                "expected_point_cost": record.point_cost,
                "fencing_token": record.fencing_token,
            },
        )
        return ParticipantVote(_participant_state(response))

    def commit(self, transaction_id: UUID, fencing_token: int = 0) -> None:
        _final_ack(
            self.client.post(
                f"/v1/transactions/{transaction_id}/commit",
                headers={"X-Fencing-Token": str(fencing_token)},
            )
        )

    def abort(self, transaction_id: UUID, fencing_token: int = 0) -> None:
        _final_ack(
            self.client.post(
                f"/v1/transactions/{transaction_id}/abort",
                headers={"X-Fencing-Token": str(fencing_token)},
            )
        )


def _participant_state(response: httpx.Response) -> str:
    if response.status_code != 200:
        return "ABORTED"
    return str(response.json().get("state", "ABORTED"))


def _final_ack(response: httpx.Response) -> None:
    if response.status_code != 200:
        raise ParticipantUnavailable(f"Final decision failed with HTTP {response.status_code}")


class TwoPhaseCommitWorkflow:
    def __init__(
        self,
        repository: PostgresCoordinatorRepository,
        wallet: WalletParticipant,
        catalog: CatalogParticipant,
        lock_engine: Engine | None = None,
        current_fencing_token: Callable[[], int | None] | None = None,
    ) -> None:
        self.repository = repository
        self.wallet = wallet
        self.catalog = catalog
        self.current_fencing_token = current_fencing_token
        self.lock_engine = lock_engine or _dedicated_lock_engine(repository.engine)

    def execute(self, transaction_id: UUID) -> WorkflowRecord:
        with log_context(transaction_id=transaction_id), self._workflow_lock(transaction_id):
            return self._execute_locked(transaction_id)

    def recover(self, transaction_id: UUID) -> WorkflowRecord:
        """Resume a transaction using only its durable state.

        A PREPARING record has no durable decision. Recovery therefore uses
        presumed abort; it must never repeat prepare and invent a COMMIT after
        a crash. Already-decided records retransmit the same decision.
        """
        with log_context(transaction_id=transaction_id), self._workflow_lock(transaction_id):
            record = self.repository.get_workflow(transaction_id)
            if record.coordination_mode != "two_phase_commit":
                raise InvalidTransition("The redemption is not a 2PC transaction.", transaction_id)
            if record.status == "PREPARING":
                self.repository.transition(
                    transaction_id,
                    "ABORT_DECIDED",
                    "recovery presumed abort: no durable decision existed",
                )
                record = self.repository.get_workflow(transaction_id)
            if record.status == "REQUESTED":
                return self._execute_locked(transaction_id)
            if record.status in {"COMMIT_DECIDED", "ABORT_DECIDED"}:
                record = self._deliver_decision(record)
            return self.repository.get_workflow(transaction_id)

    @contextmanager
    def _workflow_lock(self, transaction_id: UUID) -> Iterator[None]:
        connection = self.lock_engine.connect().execution_options(isolation_level="AUTOCOMMIT")
        key = f"coordinator:{transaction_id}"
        connection.exec_driver_sql("SELECT pg_advisory_lock(hashtextextended(%s, 0))", (key,))
        try:
            yield
        finally:
            connection.exec_driver_sql("SELECT pg_advisory_unlock(hashtextextended(%s, 0))", (key,))
            connection.close()

    def _execute_locked(self, transaction_id: UUID) -> WorkflowRecord:
        record = self.repository.get_workflow(transaction_id)
        if record.coordination_mode != "two_phase_commit":
            raise InvalidTransition("The redemption is not a 2PC transaction.", transaction_id)

        if record.status == "REQUESTED":
            self.repository.transition(transaction_id, "PREPARING", "2PC prepare started")
            record = self.repository.get_workflow(transaction_id)

        if record.status == "PREPARING":
            decision = self._prepare_and_decide(record)
            record = self.repository.get_workflow(transaction_id)
            if record.status != decision:
                raise InvalidTransition(
                    f"Durable decision is {record.status}, expected {decision}.", transaction_id
                )

        if record.status in {"COMMIT_DECIDED", "ABORT_DECIDED"}:
            record = self._deliver_decision(record)

        return self.repository.get_workflow(transaction_id)

    def _prepare_and_decide(self, record: WorkflowRecord) -> str:
        # The correlation id rides on every participant call (X-Correlation-Id).
        with log_context(correlation_id=record.correlation_id):
            votes: list[str] = []
            try:
                quote = self.catalog.quote(record.reward_id)
                record = self.repository.record_quote(
                    record.transaction_id, quote.point_cost, quote.version
                )
                votes.append(self.wallet.prepare(self._with_current_token(record)).state)
                votes.append(self.catalog.prepare(self._with_current_token(record)).state)
            except (httpx.TimeoutException, httpx.TransportError, ParticipantUnavailable):
                votes.append("ABORTED")
            logger.info("2PC votes collected: %s", votes, extra={"state": "PREPARING"})

            if len(votes) == 2 and all(vote == "PREPARED" for vote in votes):
                self.repository.transition(
                    record.transaction_id, "COMMIT_DECIDED", "all participants voted YES"
                )
                return "COMMIT_DECIDED"
            self.repository.transition(
                record.transaction_id, "ABORT_DECIDED", "NO vote or prepare timeout"
            )
            return "ABORT_DECIDED"

    def _with_current_token(self, record: WorkflowRecord) -> WorkflowRecord:
        if self.current_fencing_token is None:
            return record
        token = self.current_fencing_token()
        if token is None:
            raise LeadershipUnavailable("Coordinator no longer holds leadership")
        return replace(record, fencing_token=token)

    def _deliver_decision(self, record: WorkflowRecord) -> WorkflowRecord:
        operation = "commit" if record.status == "COMMIT_DECIDED" else "abort"
        terminal = "COMMITTED" if operation == "commit" else "ABORTED"
        with log_context(correlation_id=record.correlation_id):
            try:
                getattr(self.wallet, operation)(record.transaction_id, self._current_token(record))
                getattr(self.catalog, operation)(record.transaction_id, self._current_token(record))
            except (httpx.TimeoutException, httpx.TransportError, ParticipantUnavailable) as error:
                logger.warning(
                    "2PC %s not acknowledged yet; it will be retransmitted: %r",
                    operation,
                    error,
                    extra={"state": record.status},
                )
                return record
            finalized, _envelope = self.repository.finalize_with_audit(
                record.transaction_id, terminal, "all participants acknowledged final decision"
            )
            return finalized

    def _current_token(self, record: WorkflowRecord) -> int:
        if self.current_fencing_token is None:
            return int(record.fencing_token or 0)
        token = self.current_fencing_token()
        if token is None:
            raise LeadershipUnavailable("Coordinator no longer holds leadership")
        return token


def _dedicated_lock_engine(repository_engine: Engine) -> Engine:
    """Create a bounded pool used only for session advisory locks.

    A workflow deliberately keeps this connection while participant HTTP calls
    run. Keeping it separate from the repository pool prevents lock holders
    from starving the database work required to finish those same workflows.
    """

    url = getattr(repository_engine, "url", None)
    if url is None:
        # Lightweight fake repositories in unit tests provide their own engine.
        return repository_engine
    return trace_engine(
        create_engine(
            url,
            pool_pre_ping=True,
            pool_size=int(os.environ.get("COORDINATOR_LOCK_POOL_SIZE", "5")),
            max_overflow=int(os.environ.get("COORDINATOR_LOCK_MAX_OVERFLOW", "10")),
            pool_timeout=float(os.environ.get("COORDINATOR_LOCK_POOL_TIMEOUT_SECONDS", "30")),
        )
    )


def default_workflow(
    repository: PostgresCoordinatorRepository,
    *,
    current_fencing_token: Callable[[], int | None] | None = None,
) -> TwoPhaseCommitWorkflow:
    timeout = float(os.environ.get("COORDINATOR_HTTP_TIMEOUT_SECONDS", "2"))
    return TwoPhaseCommitWorkflow(
        repository,
        HttpWalletParticipant(os.environ.get("WALLET_URL", "http://wallet:8001"), timeout),
        HttpCatalogParticipant(os.environ.get("CATALOG_URL", "http://catalog:8002"), timeout),
        current_fencing_token=current_fencing_token,
    )
