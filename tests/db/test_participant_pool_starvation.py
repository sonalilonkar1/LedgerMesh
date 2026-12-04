"""Prepares waiting on a PREPARED row must not starve the decision that frees it (LM-057)."""

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from sqlalchemy import Engine, create_engine

from services.wallet.app.db.schema import wallets
from services.wallet.app.participant import PostgresWalletParticipantRepository

from .conftest import upgrade

pytestmark = pytest.mark.database

POOL = 6  # connections the participant may use; far fewer than the competing prepares
COMPETING = 12


@pytest.fixture
def small_pool_engine(database_url: str, engine: Engine):
    upgrade("wallet", database_url)
    with engine.begin() as connection:
        connection.execute(
            wallets.insert().values(user_id="user-1", available_points=10_000, version=0)
        )
    constrained = create_engine(database_url, pool_size=POOL, max_overflow=0, pool_timeout=5)
    yield constrained
    constrained.dispose()


def test_a_decision_still_runs_while_many_prepares_wait_on_a_prepared_row(small_pool_engine):
    repository = PostgresWalletParticipantRepository(
        small_pool_engine, prepare_slots=2, prepare_lock_timeout_ms=500
    )
    holder = uuid4()
    assert repository.prepare(holder, uuid4(), "user-1", 10).state == "PREPARED"

    # Every one of these updates the same wallet row, so each waits behind `holder`.
    waiting = [uuid4() for _ in range(COMPETING)]
    outcomes: dict[object, str] = {}
    started = threading.Barrier(COMPETING + 1)

    def prepare(transaction_id):
        started.wait(timeout=10)
        try:
            outcomes[transaction_id] = repository.prepare(
                transaction_id, uuid4(), "user-1", 10
            ).state
        except Exception as error:  # noqa: BLE001 - the test reports what happened
            outcomes[transaction_id] = f"{type(error).__name__}"

    with ThreadPoolExecutor(max_workers=COMPETING) as pool:
        futures = [pool.submit(prepare, transaction_id) for transaction_id in waiting]
        started.wait(timeout=10)
        time.sleep(1)  # let the prepares reach the row lock
        begin = time.monotonic()
        # The Coordinator's decision for `holder` is what releases the row lock.
        decision = repository.abort(holder)
        assert decision.state == "ABORTED"
        assert time.monotonic() - begin < 4, "the decision had to wait for a free connection"
        for future in futures:
            future.result(timeout=30)

    assert set(outcomes) == set(waiting)
    assert set(outcomes.values()) <= {"PREPARED", "ABORTED"}, outcomes
    for transaction_id, state in outcomes.items():  # leave nothing prepared behind
        if state == "PREPARED":
            repository.abort(transaction_id)


def test_a_prepare_that_cannot_get_the_row_lock_in_time_votes_no(small_pool_engine):
    repository = PostgresWalletParticipantRepository(small_pool_engine, prepare_lock_timeout_ms=300)
    holder, blocked = uuid4(), uuid4()
    repository.prepare(holder, uuid4(), "user-1", 10)

    begin = time.monotonic()
    vote = repository.prepare(blocked, uuid4(), "user-1", 10)

    assert vote.state == "ABORTED"  # a durable NO vote, not a hang or an error
    assert time.monotonic() - begin < 5
    assert repository.get(blocked).state == "ABORTED"
    assert repository.commit(holder).state == "COMMITTED"  # the holder is unaffected
