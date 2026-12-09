"""Rewards for the public guest demo (LM-051).

Staging is not seeded (infra/scripts/seed.py refuses outside local and test),
so without this the demo would list only the hosted smoke suite's fixtures.
``stack.sh up`` runs this file on every deploy, piped into ``python -`` inside
the running ``catalog`` container, so it uses Catalog's own image, schema and
database credentials (the same way as fixtures.py):

    stack.sh demo-rewards

Rules:

- Only ``demo-*`` rewards and the failure lab's ``lab-*`` rewards (LM-058)
  are written; no other row is read or changed. The web app never lists
  ``lab-*`` rewards: the lab redeems them from fresh lab wallets only.
- A missing demo reward is inserted. An existing one keeps its history.
- Restock: when a demo reward falls below ``RESTOCK_BELOW`` available units,
  ``total_inventory`` and ``available_inventory`` both grow by the same amount,
  back to ``STOCK`` available. Reserved units (total minus available) do not
  change, and ``version`` is bumped, so a reservation running at the same time
  retries against the new row (services/catalog/app/repository.py).
- Rows are never deleted: reservations refer to them.
- Sold out: a reward with ``stock=0`` (``demo-hoodie``) is created with no
  units and is never restocked, so every guest can redeem it and watch it
  fail: 2PC aborts on Catalog's NO vote, and a Saga refunds the points it
  deducted. With ``total_inventory`` 0, Catalog can never reserve a unit
  of it, so sharing it between guests is safe.
- Refuses unless ``LEDGERMESH_ENV`` is staging, local or test.
"""

from __future__ import annotations

import json
import os
import sys
from dataclasses import dataclass

ALLOWED_ENVIRONMENTS = frozenset({"staging", "local", "test"})
PREFIX = "demo-"
LAB_PREFIX = "lab-"
# A guest has 1,000 points and at most 20 redemptions of up to 5 units each;
# new guests are rate-limited per client. A million units lasts a long time,
# and every deploy restocks.
STOCK = 1_000_000
RESTOCK_BELOW = STOCK // 2


@dataclass(frozen=True)
class DemoReward:
    reward_id: str
    name: str
    point_cost: int
    stock: int = STOCK

    @property
    def sold_out(self) -> bool:
        return self.stock == 0


REWARDS = (
    DemoReward("demo-coffee", "Coffee voucher", 100),
    DemoReward("demo-movie", "Movie ticket", 250),
    DemoReward("demo-book", "Paperback book", 400),
    DemoReward("demo-earbuds", "Wireless earbuds", 900),
    # The guest demo's failure case (LM-051): always sold out.
    DemoReward("demo-hoodie", "Limited edition hoodie", 300, stock=0),
    # Failure scenario lab (LM-058, services/lab/app/registry.py). A lab wallet
    # has 1,000 points: the race scenarios redeem 600-point headphones, so
    # exactly one of 20 concurrent requests can succeed.
    DemoReward("lab-sticker", "Lab sticker", 100),
    DemoReward("lab-headphones", "Lab headphones", 600),
)


def require_environment() -> str:
    environment = os.environ.get("LEDGERMESH_ENV", "")
    if environment not in ALLOWED_ENVIRONMENTS:
        raise SystemExit(
            f"demo-rewards: refusing to run with LEDGERMESH_ENV={environment!r}; "
            f"allowed: {', '.join(sorted(ALLOWED_ENVIRONMENTS))}"
        )
    return environment


def ensure(url: str | None = None) -> dict[str, list[str]]:
    """Insert missing demo rewards and restock low ones, in one transaction."""
    require_environment()
    if not all(reward.reward_id.startswith((PREFIX, LAB_PREFIX)) for reward in REWARDS):
        raise ValueError(f"every demo reward id must start with {PREFIX} or {LAB_PREFIX}")

    # Imported here so the pure parts above work without the service code.
    from sqlalchemy import create_engine, func, insert, select, update

    from services.catalog.app.db.schema import rewards
    from services.catalog.app.repository import database_url

    ids = [reward.reward_id for reward in REWARDS]
    restockable = [reward.reward_id for reward in REWARDS if not reward.sold_out]
    engine = create_engine(url or database_url())
    try:
        with engine.begin() as connection:
            existing = set(
                connection.execute(
                    select(rewards.c.reward_id).where(rewards.c.reward_id.in_(ids))
                ).scalars()
            )
            missing = [reward for reward in REWARDS if reward.reward_id not in existing]
            if missing:
                connection.execute(
                    insert(rewards),
                    [
                        {
                            "reward_id": reward.reward_id,
                            "name": reward.name,
                            "point_cost": reward.point_cost,
                            "total_inventory": reward.stock,
                            "available_inventory": reward.stock,
                        }
                        for reward in missing
                    ],
                )
            restocked = connection.execute(
                update(rewards)
                .where(
                    rewards.c.reward_id.in_(restockable),
                    rewards.c.available_inventory < RESTOCK_BELOW,
                )
                .values(
                    total_inventory=rewards.c.total_inventory
                    + (STOCK - rewards.c.available_inventory),
                    available_inventory=STOCK,
                    version=rewards.c.version + 1,
                    updated_at=func.now(),
                )
                .returning(rewards.c.reward_id)
            ).scalars()
            restocked = sorted(restocked)
    finally:
        engine.dispose()
    return {"created": sorted(r.reward_id for r in missing), "restocked": restocked}


def main() -> int:
    try:
        result = ensure()
    except Exception as error:
        cause = getattr(error, "orig", None) or error
        first = (str(cause).strip().splitlines() or [""])[0][:300]
        print(f"demo-rewards: {type(error).__name__}: {first}", file=sys.stderr)
        return 1
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
