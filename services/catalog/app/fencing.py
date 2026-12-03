"""Durable Catalog-side fencing for stale Coordinator terms (LM-039)."""

from collections.abc import Iterator
from contextlib import contextmanager
from uuid import UUID

from sqlalchemy import Connection, Engine, func, select, text
from sqlalchemy.dialects.postgresql import insert as postgresql_insert

from services.catalog.app.db.schema import fencing_rejections, participant_fencing_state
from services.catalog.app.errors import StaleFencingToken


def accept_fencing_token(
    connection: Connection,
    token: int,
    transaction_id: UUID,
    command_type: str,
    coordination_mode: str,
    *,
    acquire_lock: bool = True,
) -> tuple[bool, int]:
    """Advance the high-water mark or record a durable stale-token rejection."""
    if acquire_lock:
        connection.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended('ledgermesh:fencing', 0))")
        )
    advanced = connection.execute(
        postgresql_insert(participant_fencing_state)
        .values(singleton_id=1, highest_token=token)
        .on_conflict_do_update(
            index_elements=[participant_fencing_state.c.singleton_id],
            set_={"highest_token": token, "updated_at": func.now()},
            where=participant_fencing_state.c.highest_token <= token,
        )
        .returning(participant_fencing_state.c.highest_token)
    ).scalar_one_or_none()
    if advanced is not None:
        return True, int(advanced)

    highest = int(
        connection.execute(
            select(participant_fencing_state.c.highest_token).where(
                participant_fencing_state.c.singleton_id == 1
            )
        ).scalar_one()
    )
    connection.execute(
        fencing_rejections.insert().values(
            transaction_id=transaction_id,
            supplied_token=token,
            highest_token=highest,
            command_type=command_type,
            coordination_mode=coordination_mode,
        )
    )
    return False, highest


@contextmanager
def fencing_prepare_lock(
    engine: Engine,
    token: int,
    transaction_id: UUID,
    command_type: str,
    coordination_mode: str,
) -> Iterator[None]:
    """Allow same-term prepares concurrently while fencing term changes."""
    lock_connection = engine.connect().execution_options(isolation_level="AUTOCOMMIT")
    key = "hashtextextended('ledgermesh:fencing', 0)"
    shared = exclusive = False

    def acquire_shared() -> None:
        nonlocal shared
        lock_connection.execute(text(f"SELECT pg_advisory_lock_shared({key})"))
        shared = True

    def release_shared() -> None:
        nonlocal shared
        if shared:
            lock_connection.execute(text(f"SELECT pg_advisory_unlock_shared({key})"))
            shared = False

    def acquire_exclusive() -> None:
        nonlocal exclusive
        lock_connection.execute(text(f"SELECT pg_advisory_lock({key})"))
        exclusive = True

    def release_exclusive() -> None:
        nonlocal exclusive
        if exclusive:
            lock_connection.execute(text(f"SELECT pg_advisory_unlock({key})"))
            exclusive = False

    def accept() -> tuple[bool, int]:
        with engine.begin() as connection:
            return accept_fencing_token(
                connection,
                token,
                transaction_id,
                command_type,
                coordination_mode,
                acquire_lock=False,
            )

    try:
        acquire_shared()
        with engine.connect() as connection:
            highest = connection.scalar(
                select(participant_fencing_state.c.highest_token).where(
                    participant_fencing_state.c.singleton_id == 1
                )
            )
        if highest is None or token > highest:
            release_shared()
            acquire_exclusive()
            accepted, highest = accept()
            if not accepted:
                raise StaleFencingToken(
                    f"fencing token {token} is older than accepted token {highest}",
                    transaction_id,
                )
            release_exclusive()
            # Keep the exclusive high-water update short. Revalidate after
            # joining the shared prepare set in case a still-newer term won
            # between releasing and reacquiring the advisory lock.
            acquire_shared()
            accepted, highest = accept()
            if not accepted:
                raise StaleFencingToken(
                    f"fencing token {token} is older than accepted token {highest}",
                    transaction_id,
                )
        else:
            accepted, highest = accept()
            if not accepted:
                raise StaleFencingToken(
                    f"fencing token {token} is older than accepted token {highest}",
                    transaction_id,
                )
        yield
    finally:
        release_shared()
        release_exclusive()
        lock_connection.close()
