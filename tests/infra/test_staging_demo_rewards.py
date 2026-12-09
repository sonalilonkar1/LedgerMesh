"""The guest demo's rewards in staging, offline (LM-051).

infra/staging/demo_rewards.py runs inside the catalog container on every
deploy. Here it runs against an SQLite copy of Catalog's own ``rewards``
table: it creates the demo-* rewards once, restocks only low ones without
changing reserved units, never touches another row, and refuses outside
staging/local/test.
"""

import importlib.util
import re
import sys
from pathlib import Path

import pytest
from sqlalchemy import create_engine, insert, select, update

from services.catalog.app.db.schema import rewards

ROOT = Path(__file__).resolve().parents[2]
STAGING = ROOT / "infra" / "staging"


def load_demo_rewards():
    spec = importlib.util.spec_from_file_location(
        "staging_demo_rewards", STAGING / "demo_rewards.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses look their module up
    # No __pycache__ in infra/staging: it is the deploy bundle.
    previous, sys.dont_write_bytecode = sys.dont_write_bytecode, True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous
    return module


demo = load_demo_rewards()
OTHER = {
    "reward_id": "smoke-gh1a1-completed",
    "name": "Hosted smoke",
    "point_cost": 100,
    "total_inventory": 3,
    "available_inventory": 1,
}


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    monkeypatch.setenv("LEDGERMESH_ENV", "staging")
    url = f"sqlite:///{tmp_path / 'catalog.db'}"
    engine = create_engine(url)
    rewards.create(engine)
    with engine.begin() as connection:
        connection.execute(insert(rewards), [OTHER])
    engine.dispose()
    return url


def rows(url: str) -> dict[str, dict]:
    engine = create_engine(url)
    try:
        with engine.connect() as connection:
            return {r.reward_id: dict(r._mapping) for r in connection.execute(select(rewards))}
    finally:
        engine.dispose()


def set_available(url: str, reward_id: str, available: int) -> None:
    engine = create_engine(url)
    with engine.begin() as connection:
        connection.execute(
            update(rewards)
            .where(rewards.c.reward_id == reward_id)
            .values(available_inventory=available)
        )
    engine.dispose()


def test_demo_rewards_are_affordable_and_clearly_named():
    assert {r.reward_id for r in demo.REWARDS} == {
        "demo-coffee",
        "demo-movie",
        "demo-book",
        "demo-earbuds",
        "demo-hoodie",
        "lab-sticker",
        "lab-headphones",
    }
    for reward in demo.REWARDS:
        assert re.fullmatch(r"(demo|lab)-[a-z]+", reward.reward_id)
        # A guest starts with 1,000 points (services/wallet/app/service.py).
        assert 1 <= reward.point_cost <= 1_000


def test_creates_the_demo_rewards_once_and_touches_nothing_else(catalog):
    first = demo.ensure(catalog)
    second = demo.ensure(catalog)

    assert first == {"created": sorted(r.reward_id for r in demo.REWARDS), "restocked": []}
    assert second == {"created": [], "restocked": []}
    stored = rows(catalog)
    assert stored.pop(OTHER["reward_id"]).items() >= OTHER.items()
    assert set(stored) == {r.reward_id for r in demo.REWARDS}
    hoodie = stored.pop("demo-hoodie")
    assert hoodie["total_inventory"] == hoodie["available_inventory"] == 0
    assert hoodie["name"] == "Limited edition hoodie"
    for reward in stored.values():
        assert reward["total_inventory"] == reward["available_inventory"] == demo.STOCK


def test_exactly_one_demo_reward_is_sold_out():
    # The guest demo's failure case: 2PC aborts and a Saga is compensated.
    assert [r.reward_id for r in demo.REWARDS if r.sold_out] == ["demo-hoodie"]


def test_the_sold_out_reward_is_never_restocked(catalog):
    demo.ensure(catalog)
    before = rows(catalog)["demo-hoodie"]

    for _ in range(3):
        assert demo.ensure(catalog) == {"created": [], "restocked": []}

    assert rows(catalog)["demo-hoodie"] == before


def test_restocks_only_low_rewards_and_keeps_reserved_units(catalog):
    demo.ensure(catalog)
    # 600,000 units reserved or fulfilled: below the restock line.
    set_available(catalog, "demo-coffee", demo.STOCK - 600_000)
    set_available(catalog, "demo-movie", demo.RESTOCK_BELOW)
    before = rows(catalog)

    result = demo.ensure(catalog)

    after = rows(catalog)
    assert result == {"created": [], "restocked": ["demo-coffee"]}
    coffee = after["demo-coffee"]
    assert coffee["available_inventory"] == demo.STOCK
    assert coffee["total_inventory"] - coffee["available_inventory"] == 600_000
    assert coffee["version"] == before["demo-coffee"]["version"] + 1
    assert after["demo-movie"] == before["demo-movie"]
    assert after[OTHER["reward_id"]] == before[OTHER["reward_id"]]


@pytest.mark.parametrize("environment", [None, "", "production", "Staging"])
def test_refuses_outside_staging_local_and_test(catalog, monkeypatch, environment):
    if environment is None:
        monkeypatch.delenv("LEDGERMESH_ENV", raising=False)
    else:
        monkeypatch.setenv("LEDGERMESH_ENV", environment)

    with pytest.raises(SystemExit, match="refusing"):
        demo.ensure(catalog)
    assert set(rows(catalog)) == {OTHER["reward_id"]}


def test_stack_creates_them_on_every_bring_up():
    text = (STAGING / "stack.sh").read_text()
    up = text[text.index("\n  up)") : text.index("\n  migrate)")]
    assert up.index("GATEWAY_TIER") < up.index("create_demo_rewards") < up.index("WORKERS")
    assert 'compose exec -T catalog python - <"$SCRIPT_DIR/demo_rewards.py"' in text


def test_lab_rewards_match_the_failure_lab_scenarios():
    # LM-058: services/lab/app/scenarios.py judges runs by these prices. A
    # 1,000-point lab wallet can afford one 600-point item, never two.
    from services.lab.app import registry, scenarios

    costs = {r.reward_id: r.point_cost for r in demo.REWARDS}
    assert costs[registry.STICKER] == scenarios.STICKER_POINTS
    assert costs[registry.HEADPHONES] == scenarios.HEADPHONES_POINTS
    assert scenarios.STARTING_POINTS // costs[registry.HEADPHONES] == 1
