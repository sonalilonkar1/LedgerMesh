# ruff: noqa: F811  (the `harness` fixture is imported, then used as a test argument)
"""LM-045: different 2PC redemptions racing for the same balance or the last unit.

Each test starts N redemptions at the same moment against a resource that can only
satisfy some of them, then checks how many succeeded and that the losers left no
trace. The seed fixes the submission order only; see ``races.SEEDS``.

Two shared resources are tested separately:
- the user's balance: every redemption uses its own reward, so only the Wallet
  can decide the race;
- the reward's stock: every redemption uses one reward, so the Catalog decides.
"""

from __future__ import annotations

import random
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import pytest

from tests.integration.races import (
    POINT_COST,
    SEEDS,
    add_rewards,
    balance,
    inventory,
    set_balance,
    set_stock,
)
from tests.integration.test_2pc_atomicity import (  # noqa: F401  (harness is a fixture)
    Harness,
    assert_zero_violations,
    harness,
)

pytestmark = [pytest.mark.database, pytest.mark.integration]

RACERS = 8


def race(harness: Harness, reward_ids: list[str], seed: int) -> Counter:
    """Create one redemption per reward id, then execute all of them at the same moment."""
    created = [harness.create(reward_id=reward_id).transaction_id for reward_id in reward_ids]
    random.Random(seed).shuffle(created)
    start = threading.Barrier(len(created))

    def execute(transaction_id) -> str:
        start.wait()
        return harness.workflow.execute(transaction_id).status

    with ThreadPoolExecutor(max_workers=len(created)) as pool:
        return Counter(pool.map(execute, created))


@pytest.mark.parametrize("seed", SEEDS)
def test_same_user_race_succeeds_exactly_as_often_as_the_balance_allows(
    harness: Harness, lm017_report, seed: int
):
    affordable = 2
    points = affordable * POINT_COST
    set_balance(harness, points)
    reward_ids = add_rewards(harness, RACERS)

    outcomes = race(harness, reward_ids, seed)

    assert outcomes == Counter({"COMMITTED": affordable, "ABORTED": RACERS - affordable})
    assert balance(harness) == 0, outcomes  # never overspent, and losers cost nothing
    assert inventory(harness, reward_ids) == 10 * RACERS - affordable, outcomes
    assert_zero_violations(harness, lm017_report, f"2pc same-user race seed {seed}")


@pytest.mark.parametrize("seed", SEEDS)
def test_last_unit_race_has_exactly_one_winner_and_no_trace_from_the_losers(
    harness: Harness, lm017_report, seed: int
):
    set_balance(harness, 1_000)
    set_stock(harness, 1)

    outcomes = race(harness, ["reward-stocked"] * RACERS, seed)

    assert outcomes == Counter({"COMMITTED": 1, "ABORTED": RACERS - 1})
    assert balance(harness) == 1_000 - POINT_COST, outcomes
    assert inventory(harness) == 0, outcomes
    assert_zero_violations(harness, lm017_report, f"2pc last-unit race seed {seed}")


@pytest.mark.xfail(
    strict=True,
    reason="#108: the 2PC Catalog prepare votes NO when the Coordinator-quoted reward "
    "version is stale (ADR-001 lines 180, 191), so racing redemptions of one reward abort "
    "even with stock and balance left. Remove this mark once that issue is fixed.",
)
@pytest.mark.parametrize("seed", SEEDS)
def test_same_reward_race_with_enough_stock_and_balance_lets_every_redemption_succeed(
    harness: Harness, lm017_report, seed: int
):
    set_balance(harness, 1_000)
    set_stock(harness, 10)

    outcomes = race(harness, ["reward-stocked"] * RACERS, seed)

    assert outcomes == Counter({"COMMITTED": RACERS})
