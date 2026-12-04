"""Shared helpers for the LM-045 competing-redemption tests (2PC and Saga)."""

from __future__ import annotations

from sqlalchemy import func, insert, select, update

from services.catalog.app.db.schema import rewards
from services.wallet.app.db.schema import wallets

# The seed fixes which redemption is submitted first. Once the start barrier
# opens, the OS scheduler and PostgreSQL lock order decide the interleaving, so
# a seed does not replay an exact run; failure messages list every outcome.
SEEDS = (1, 2, 3)
POINT_COST = 100  # the seeded "reward-stocked" reward and every race reward cost 100 points
USER = "user-funded"
SHARED_REWARD = "reward-stocked"


def set_balance(harness, points: int) -> None:
    with harness.engines["wallet"].begin() as connection:
        connection.execute(
            update(wallets).where(wallets.c.user_id == USER).values(available_points=points)
        )


def set_stock(harness, stock: int, reward_id: str = SHARED_REWARD) -> None:
    with harness.engines["catalog"].begin() as connection:
        connection.execute(
            update(rewards)
            .where(rewards.c.reward_id == reward_id)
            .values(total_inventory=max(stock, 10), available_inventory=stock)
        )


def add_rewards(harness, count: int, *, stock: int = 10) -> list[str]:
    """Create ``count`` separate rewards, so the Catalog is never the shared resource."""
    reward_ids = [f"race-{index}" for index in range(count)]
    with harness.engines["catalog"].begin() as connection:
        connection.execute(
            insert(rewards),
            [
                {
                    "reward_id": reward_id,
                    "name": f"Race reward {index}",
                    "point_cost": POINT_COST,
                    "total_inventory": stock,
                    "available_inventory": stock,
                }
                for index, reward_id in enumerate(reward_ids)
            ],
        )
    return reward_ids


def balance(harness) -> int:
    with harness.engines["wallet"].connect() as connection:
        return connection.scalar(
            select(wallets.c.available_points).where(wallets.c.user_id == USER)
        )


def inventory(harness, reward_ids: list[str] | tuple[str, ...] = (SHARED_REWARD,)) -> int:
    """Total available inventory across ``reward_ids``."""
    with harness.engines["catalog"].connect() as connection:
        return connection.scalar(
            select(func.sum(rewards.c.available_inventory)).where(
                rewards.c.reward_id.in_(reward_ids)
            )
        )
