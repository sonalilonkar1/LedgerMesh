"""Shared check that a Saga handler never blocks the event loop on a database lock.

The Saga workers run the inbox consumers and the outbox publisher on one event
loop. A handler that waits on a lock *synchronously* freezes that loop, and with
it every other task's open transaction. In the LM-036 incident a schema reset
queued ``DROP TABLE`` behind the publisher's open transaction; the worker's
blocking fencing check then queued behind the ``DROP``, so the publisher could
never finish its transaction: a deadlock Postgres cannot see.
"""

import asyncio
import threading
import time
from collections.abc import Callable

from ledgermesh_messaging import EventEnvelope, process_once
from sqlalchemy import Engine, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine


def assert_loop_stays_responsive_while_fencing_waits(
    database_url: str,
    engine: Engine,
    make_handler: Callable[[], object],
    envelope: EventEnvelope,
    *,
    fencing_table: str = "participant_fencing_state",
) -> None:
    # Stand in for the reset's DROP TABLE: an ACCESS EXCLUSIVE lock the fencing
    # check must wait for. The timer releases it even if the handler wrongly
    # blocks the loop, so a regression fails the assertion instead of hanging.
    blocker = engine.connect()
    blocker.execute(text(f"LOCK TABLE {fencing_table} IN ACCESS EXCLUSIVE MODE"))
    released = threading.Event()

    def release() -> None:
        if not released.is_set():
            released.set()
            blocker.rollback()
            blocker.close()

    timer = threading.Timer(3.0, release)
    timer.start()

    async def go() -> tuple[int, bool, float]:
        async_engine = create_async_engine(database_url)
        try:
            sessions = async_sessionmaker(async_engine, expire_on_commit=False)
            work = asyncio.create_task(
                process_once(sessions, "saga-loop", envelope, make_handler())
            )
            ticks = 0
            started = time.monotonic()
            while time.monotonic() - started < 0.5:
                await asyncio.sleep(0.01)
                ticks += 1
            waited = time.monotonic() - started
            still_waiting = not work.done()
            release()
            await asyncio.wait_for(work, timeout=15)
            return ticks, still_waiting, waited
        finally:
            await async_engine.dispose()

    try:
        ticks, still_waiting, waited = asyncio.run(go())
    finally:
        timer.cancel()
        release()

    assert still_waiting, "the command should be waiting on the fencing lock"
    # A free loop ticks about 50 times in half a second; a blocked one barely at all.
    assert ticks >= 10, f"event loop was blocked for {waited:.1f}s by the fencing check"
