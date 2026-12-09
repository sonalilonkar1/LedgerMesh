"""Failure scenario lab (LM-058).

Every upstream is a fake, so each scenario's procedure and how its result is
judged are tested without Kafka, etcd or the services. Time is a fake clock:
``sleep`` advances it, so timeouts are tested without waiting.
"""

from __future__ import annotations

import itertools
import uuid
from typing import Any

import pytest
from fastapi.testclient import TestClient

from services.lab.app import main
from services.lab.app.clients import InvariantProbe, UpstreamError, parse_metrics
from services.lab.app.kafka_replay import Captured, KafkaReplay, ReplayError
from services.lab.app.registry import (
    HEADPHONES,
    LAB_PREFIX,
    MAX_CONCURRENT_REQUESTS,
    MAX_RUN_SECONDS,
    SCENARIOS,
    STICKER,
)
from services.lab.app.runs import ERROR, FAILED, FINAL, PASSED, UNVERIFIED, Busy, RunStore
from services.lab.app.scenarios import Lab, execute

# ---- fakes -------------------------------------------------------------------------------


class Clock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class FakeCoordinators:
    """Two Coordinators sharing one set of redemptions."""

    def __init__(self, *, outcome=None, leadership: bool = True) -> None:
        self.redemptions: dict[str, dict[str, Any]] = {}
        self.created: list[tuple[str, dict]] = []
        # outcome(index, body) -> final status of the index-th redemption
        self.outcome = outcome or (lambda index, body: "COMPLETED")
        self.leader_name = "coordinator"
        self.tokens = {"coordinator": 22, "coordinator-b": None}
        self.enabled = leadership
        self.stepped_down: list[tuple[str, int]] = []
        self.counter = itertools.count()

    def create(self, body, *, trace=None, only=None):
        name = only or self.leader_name
        if name != self.leader_name:
            raise UpstreamError(f"{name}: not the leader")
        index = next(self.counter)
        transaction_id = str(uuid.uuid4())
        self.redemptions[transaction_id] = {
            "transaction_id": transaction_id,
            "correlation_id": str(uuid.uuid4()),
            "status": self.outcome(index, body),
            "coordination_mode": body["coordination_mode"],
        }
        self.created.append((name, body))
        return name, {**self.redemptions[transaction_id], "status": "REQUESTED"}

    def redemption(self, transaction_id):
        return dict(self.redemptions[transaction_id])

    def transitions(self, transaction_id):
        final = self.redemptions[transaction_id]["status"]
        return [{"to_status": s} for s in ("REQUESTED", final)]

    def leadership(self):
        return [
            {
                "name": name,
                "leader": name == self.leader_name,
                "fencing_token": self.tokens[name] if name == self.leader_name else None,
                "enabled": self.enabled,
            }
            for name in ("coordinator", "coordinator-b")
        ]

    def leader(self):
        return next(v for v in self.leadership() if v["leader"])

    def step_down(self, name, hold_seconds):
        self.stepped_down.append((name, hold_seconds))
        self.leader_name = "coordinator-b" if name == "coordinator" else "coordinator"
        self.tokens[self.leader_name] = 24
        return {"stepped_down": True}


class FakeWallet:
    def __init__(self, balance=lambda coordinators: 900) -> None:
        self.wallets: list[str] = []
        self.balance_of = balance
        self.coordinators: FakeCoordinators | None = None
        self.highest_token = 24
        self.probes: list[int] = []

    def create_lab_wallet(self, user_id):
        assert user_id.startswith("guest-")
        self.wallets.append(user_id)
        return {"user_id": user_id, "available_points": 1000}

    def balance(self, user_id):
        return self.balance_of(self.coordinators)

    def stale_token_probe(self, token):
        self.probes.append(token)
        if token < self.highest_token:
            return 409, "Stale Coordinator fencing token"
        return 404, "Transaction not found"


class FakeCatalog:
    def __init__(self) -> None:
        self.stock = 1_000_000
        self.coordinators: FakeCoordinators | None = None

    def available(self, reward_id):
        assert reward_id.startswith(LAB_PREFIX)
        successes = 0
        if self.coordinators:
            successes = sum(
                r["status"] in ("COMMITTED", "COMPLETED")
                for r in self.coordinators.redemptions.values()
            )
        return self.stock - successes


class FakeInvariants:
    def __init__(self, state="fresh", total=0) -> None:
        self.state = state
        self.total = total
        self.asked: list[float] = []

    def result_after(self, since_epoch, timeout_seconds, sleep=None):
        self.asked.append(since_epoch)
        if self.state == "unavailable":
            return {"state": "unavailable", "detail": "no exporter"}
        return {
            "state": self.state,
            "up": 1,
            "check_started_at": "2026-12-08T00:00:00Z",
            "checked_at": "2026-12-08T00:00:05Z",
            "violations": {"INV-01": self.total},
            "total": self.total,
        }


def message(offset: int, key: str = "k") -> Captured:
    return Captured(
        topic="wallet.commands",
        partition=0,
        offset=offset,
        key=key.encode(),
        value=b"{}",
        headers=(),
        event_id=str(uuid.uuid4()),
        event_type="wallet.deduct_points",
        transaction_id=str(uuid.uuid4()),
    )


class FakeReplay:
    def __init__(self, *, fail: str | None = None) -> None:
        self.fail = fail
        self.opened: list[tuple[str, str]] = []
        self.replayed: list[list[Captured]] = []
        self.closed = 0

    def __call__(self, topic, key):
        self.opened.append((topic, key))
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.closed += 1

    def wait_for(self, count, timeout_seconds):
        if self.fail == "capture":
            raise ReplayError("only 0 of 1 lab messages appeared")
        return [message(100 + i) for i in range(count)]

    def replay(self, messages):
        self.replayed.append(list(messages))
        return [
            {"partition": 0, "offset": 200 + i, "copy_of_offset": m.offset}
            for i, m in enumerate(messages)
        ]

    def wait_consumed(self, copies, timeout_seconds):
        return "wallet-saga"


def make_lab(
    *,
    coordinators=None,
    wallet=None,
    invariants=None,
    replay=None,
) -> tuple[Lab, Clock]:
    clock = Clock()
    coordinators = coordinators or FakeCoordinators()
    wallet = wallet or FakeWallet()
    catalog = FakeCatalog()
    wallet.coordinators = coordinators
    catalog.coordinators = coordinators
    lab = Lab(
        coordinators=coordinators,
        wallet=wallet,
        catalog=catalog,
        invariants=invariants or FakeInvariants(),
        replay=replay or FakeReplay(),
        sleep=clock.sleep,
        clock=clock,
        wall_clock=lambda: 1_700_000_000.0,
    )
    return lab, clock


def run_scenario(scenario_id: str, lab: Lab) -> dict[str, Any]:
    store = RunStore(cooldown_seconds=0)
    run = store.start(SCENARIOS[scenario_id])
    execute(run, lab)
    view = run.view()
    assert view["state"] in FINAL
    return view


# ---- registry and bounds --------------------------------------------------------------------


def test_registry_lists_the_five_scenarios_with_bounds() -> None:
    assert set(SCENARIOS) == {
        "saga-duplicate",
        "saga-reorder",
        "2pc-race",
        "saga-race",
        "coordinator-failover",
    }
    for scenario in SCENARIOS.values():
        assert scenario.timeout_seconds <= MAX_RUN_SECONDS
        assert scenario.concurrency <= MAX_CONCURRENT_REQUESTS
        assert scenario.requests <= MAX_CONCURRENT_REQUESTS
        assert scenario.coordination_mode in {"saga", "two_phase_commit"}


def test_lab_rewards_are_hidden_lab_ids() -> None:
    assert STICKER.startswith(LAB_PREFIX) and HEADPHONES.startswith(LAB_PREFIX)


def test_replay_refuses_any_other_topic() -> None:
    with pytest.raises(ReplayError):
        KafkaReplay("redemption.events", "x")


# ---- duplicate -------------------------------------------------------------------------------


def test_duplicate_replays_one_copy_and_passes_when_deducted_once() -> None:
    replay = FakeReplay()
    lab, _ = make_lab(replay=replay)
    view = run_scenario("saga-duplicate", lab)

    assert view["state"] == PASSED, view
    assert replay.opened[0][0] == "wallet.commands"
    assert replay.opened[0][1].startswith("guest-")  # only the lab wallet's messages
    assert len(replay.replayed) == 1 and len(replay.replayed[0]) == 1
    assert replay.closed == 1
    assert view["fault"]["kind"] == "duplicate"
    assert view["fault"]["copies"][0]["copy_of_offset"] == 100
    # The result shows when the run ended, so the check's start can be compared.
    assert view["invariants"]["run_ended_at"] == "2023-11-14T22:13:20Z"
    (transaction,) = view["transactions"]
    assert transaction["status"] == "COMPLETED"
    assert transaction["trace_id"] and len(transaction["trace_id"]) == 32
    assert view["invariants"]["state"] == "fresh"


def test_duplicate_fails_when_points_are_deducted_twice() -> None:
    lab, _ = make_lab(wallet=FakeWallet(balance=lambda _: 800))
    view = run_scenario("saga-duplicate", lab)
    assert view["state"] == FAILED
    failed = [c for c in view["checks"] if not c["passed"]]
    assert [c["name"] for c in failed] == ["Points deducted exactly once"]
    assert "800" in failed[0]["detail"]


def test_capture_failure_is_an_error_not_evidence() -> None:
    invariants = FakeInvariants()
    lab, _ = make_lab(replay=FakeReplay(fail="capture"), invariants=invariants)
    view = run_scenario("saga-duplicate", lab)
    assert view["state"] == ERROR
    assert "could not be carried out" in view["summary"]
    assert view["invariants"]["state"] == "skipped"
    assert invariants.asked == []


# ---- reorder --------------------------------------------------------------------------------


def test_reorder_replays_newest_first_on_the_lab_reward() -> None:
    replay = FakeReplay()
    lab, _ = make_lab(replay=replay, wallet=FakeWallet(balance=lambda _: 800))
    view = run_scenario("saga-reorder", lab)

    assert view["state"] == PASSED, view
    assert replay.opened == [("catalog.commands", STICKER)]
    older, newer = replay.wait_for(2, 1)
    assert [m.offset for m in replay.replayed[0]] == [101, 100]  # newer first
    assert len(view["transactions"]) == 2


# ---- races ----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("scenario_id", "success", "failure"),
    [("2pc-race", "COMMITTED", "ABORTED"), ("saga-race", "COMPLETED", "FAILED")],
)
def test_race_passes_with_exactly_one_success(scenario_id, success, failure) -> None:
    coordinators = FakeCoordinators(outcome=lambda i, _: success if i == 0 else failure)
    wallet = FakeWallet(balance=lambda _: 400)
    lab, _ = make_lab(coordinators=coordinators, wallet=wallet)
    view = run_scenario(scenario_id, lab)

    assert view["state"] == PASSED, view
    assert len(coordinators.created) == MAX_CONCURRENT_REQUESTS
    assert {body["reward_id"] for _, body in coordinators.created} == {HEADPHONES}
    assert len({body["user_id"] for _, body in coordinators.created}) == 1
    assert view["fault"]["outcomes"] == {success: 1, failure: 19}
    modes = {body["coordination_mode"] for _, body in coordinators.created}
    assert modes == {SCENARIOS[scenario_id].coordination_mode}


def test_race_fails_when_two_succeed_and_balance_goes_negative() -> None:
    coordinators = FakeCoordinators(outcome=lambda i, _: "COMMITTED" if i < 2 else "ABORTED")
    lab, _ = make_lab(coordinators=coordinators, wallet=FakeWallet(balance=lambda _: -200))
    view = run_scenario("2pc-race", lab)
    assert view["state"] == FAILED
    names = {c["name"] for c in view["checks"] if not c["passed"]}
    assert {"Exactly one COMMITTED", "Balance never negative"} <= names


def test_race_with_unfinished_redemptions_fails() -> None:
    coordinators = FakeCoordinators(outcome=lambda i, _: "COMMITTED" if i == 0 else "PREPARING")
    lab, _ = make_lab(coordinators=coordinators, wallet=FakeWallet(balance=lambda _: 400))
    view = run_scenario("2pc-race", lab)
    assert view["state"] == FAILED
    assert "Every other request failed cleanly" in view["summary"]


# ---- failover -------------------------------------------------------------------------------


def test_failover_moves_leadership_and_fences_the_old_token() -> None:
    coordinators = FakeCoordinators(outcome=lambda i, _: "COMMITTED")
    wallet = FakeWallet(balance=lambda _: 800)
    lab, _ = make_lab(coordinators=coordinators, wallet=wallet)
    view = run_scenario("coordinator-failover", lab)

    assert view["state"] == PASSED, view
    assert coordinators.stepped_down == [("coordinator", 30)]
    assert view["fault"]["old_token"] == 22 and view["fault"]["new_token"] == 24
    assert view["fault"]["new_leader"] == "coordinator-b"
    assert view["fault"]["stale_probe"]["status"] == 409
    assert wallet.probes == [22]
    labels = {t["label"]: t["accepted_by"] for t in view["transactions"]}
    assert labels == {
        "in flight at handover": "coordinator",
        "new work on the new leader": "coordinator-b",
    }


def test_failover_without_leadership_is_an_error() -> None:
    lab, _ = make_lab(coordinators=FakeCoordinators(leadership=False))
    view = run_scenario("coordinator-failover", lab)
    assert view["state"] == ERROR
    assert "two Coordinators" in view["summary"]


def test_failover_errors_when_no_new_leader_appears() -> None:
    coordinators = FakeCoordinators()
    coordinators.step_down = lambda name, hold: {"stepped_down": True}  # nobody takes over
    lab, clock = make_lab(coordinators=coordinators)
    view = run_scenario("coordinator-failover", lab)
    assert view["state"] == ERROR
    assert "no new leader was elected" in view["summary"]
    assert clock.now - 1_000.0 <= MAX_RUN_SECONDS


# ---- invariants and freshness ------------------------------------------------------------


def test_stale_invariants_make_a_good_run_unverified() -> None:
    lab, _ = make_lab(invariants=FakeInvariants(state="stale"))
    view = run_scenario("saga-duplicate", lab)
    assert view["state"] == UNVERIFIED
    assert view["invariants"]["state"] == "stale"
    assert "not complete evidence" in view["summary"]


def test_unavailable_invariants_make_a_good_run_unverified() -> None:
    lab, _ = make_lab(invariants=FakeInvariants(state="unavailable"))
    assert run_scenario("saga-duplicate", lab)["state"] == UNVERIFIED


def test_fresh_violations_fail_the_run() -> None:
    lab, _ = make_lab(invariants=FakeInvariants(total=2))
    view = run_scenario("saga-duplicate", lab)
    assert view["state"] == FAILED
    assert "Invariants hold (fresh check)" in view["summary"]


EXPORTER_TEXT = """\
# HELP ledgermesh_invariant_violations Invariant violations found by the last check
ledgermesh_invariant_violations{invariant="INV-01"} 0.0
ledgermesh_invariant_violations{invariant="INV-02"} 1.0
ledgermesh_invariant_check_up 1.0
ledgermesh_invariant_check_last_success_started_timestamp_seconds 1.69999999e+09
ledgermesh_invariant_check_last_success_timestamp_seconds 1.7e+09
"""


def test_parse_metrics_reads_violations_up_and_both_check_times() -> None:
    parsed = parse_metrics(EXPORTER_TEXT)
    assert parsed == {
        "violations": {"INV-01": 0, "INV-02": 1},
        "up": 1,
        "last_success": 1.7e9,
        "last_success_started": 1.69999999e9,
    }


class StubProbe(InvariantProbe):
    def __init__(self, samples) -> None:
        super().__init__(None)
        self.samples = list(samples)

    def read(self):
        return self.samples.pop(0) if len(self.samples) > 1 else self.samples[0]


def sample(started, finished=None, up=1, violations=None):
    """One exporter reading: the last successful check's start and finish times."""
    return {
        "violations": violations or {"INV-01": 0},
        "up": up,
        "last_success_started": started,
        "last_success": finished if finished is not None else started,
    }


def test_probe_waits_for_a_check_after_the_run() -> None:
    clock = Clock()
    probe = StubProbe([sample(90.0), sample(90.0), sample(120.0, 125.0)])
    result = probe.result_after(100.0, 30, sleep=clock.sleep)
    assert result["state"] == "fresh" and result["total"] == 0
    assert result["check_started_at"] == "1970-01-01T00:02:00Z"


def test_probe_never_calls_an_old_check_fresh() -> None:
    probe = StubProbe([sample(90.0)])
    result = probe.result_after(100.0, 0, sleep=lambda _: None)
    assert result["state"] == "stale"


def test_a_check_overlapping_the_run_end_is_not_fresh() -> None:
    # Started at 95, before the run ended at 100, and finished at 105: it may
    # have read the databases before the run's last writes.
    probe = StubProbe([sample(95.0, 105.0)])
    assert probe.result_after(100.0, 0, sleep=lambda _: None)["state"] == "stale"


def test_probe_waits_past_an_overlapping_check_for_the_next_one() -> None:
    clock = Clock()
    probe = StubProbe([sample(95.0, 105.0), sample(95.0, 105.0), sample(110.0, 118.0)])
    result = probe.result_after(100.0, 30, sleep=clock.sleep)
    assert result["state"] == "fresh"
    assert result["check_started_at"] == "1970-01-01T00:01:50Z"


def test_an_exporter_without_the_start_time_is_never_fresh() -> None:
    old_exporter = {"violations": {"INV-01": 0}, "up": 1, "last_success": 500.0}
    probe = StubProbe([old_exporter])
    assert probe.result_after(100.0, 0, sleep=lambda _: None)["state"] == "stale"


def test_probe_treats_a_failed_check_as_stale() -> None:
    probe = StubProbe([sample(120.0, 125.0, up=0)])
    assert probe.result_after(100.0, 0, sleep=lambda _: None)["state"] == "stale"


def test_probe_without_exporter_is_unavailable() -> None:
    probe = InvariantProbe(None)
    assert probe.result_after(100.0, 0, sleep=lambda _: None)["state"] == "unavailable"


# ---- run store ----------------------------------------------------------------------------


def test_only_one_run_at_a_time_and_a_cooldown_after() -> None:
    clock = Clock()
    store = RunStore(cooldown_seconds=30, clock=clock)
    first = store.start(SCENARIOS["saga-race"])
    with pytest.raises(Busy, match="still running"):
        store.start(SCENARIOS["2pc-race"])
    first.finish(PASSED, "ok")
    store.finished(first)
    with pytest.raises(Busy) as busy:
        store.start(SCENARIOS["2pc-race"])
    assert 1 <= busy.value.retry_after <= 31
    clock.now += 31
    assert store.start(SCENARIOS["2pc-race"]).scenario.id == "2pc-race"


def test_store_keeps_only_recent_runs() -> None:
    store = RunStore(cooldown_seconds=0, keep=2)
    runs = []
    for _ in range(3):
        run = store.start(SCENARIOS["saga-race"])
        run.finish(PASSED, "ok")
        store.finished(run)
        runs.append(run)
    assert store.get(runs[0].run_id) is None
    assert [r.run_id for r in store.recent()] == [runs[2].run_id, runs[1].run_id]


# ---- API ------------------------------------------------------------------------------------


@pytest.fixture
def api():
    store = RunStore(cooldown_seconds=30)
    lab, _ = make_lab()
    started = []
    main.app.dependency_overrides[main.get_store] = lambda: store
    main.app.dependency_overrides[main.get_lab] = lambda: lab
    main.app.dependency_overrides[main.get_starter] = lambda: (
        lambda target, *args: started.append((target, args))
    )
    yield TestClient(main.app), store, started
    main.app.dependency_overrides.clear()


def test_api_lists_scenarios(api) -> None:
    client, _, _ = api
    body = client.get("/v1/scenarios").json()
    assert [s["id"] for s in body["scenarios"]] == list(SCENARIOS)
    assert body["active_run_id"] is None


def test_api_rejects_unknown_scenarios_and_extra_fields(api) -> None:
    client, _, started = api
    assert client.post("/v1/runs", json={"scenario_id": "rm -rf"}).status_code == 404
    response = client.post("/v1/runs", json={"scenario_id": "saga-race", "users": 5000})
    assert response.status_code == 422
    assert started == []


def test_api_starts_one_run_and_refuses_a_second(api) -> None:
    client, _, started = api
    response = client.post("/v1/runs", json={"scenario_id": "saga-race"})
    assert response.status_code == 202
    run_id = response.json()["run_id"]
    assert response.json()["state"] == "running"
    assert len(started) == 1

    busy = client.post("/v1/runs", json={"scenario_id": "2pc-race"})
    assert busy.status_code == 429
    assert int(busy.headers["Retry-After"]) > 0

    target, args = started[0]
    target(*args)  # run it now, as the background thread would
    body = client.get(f"/v1/runs/{run_id}").json()
    assert body["state"] in FINAL
    assert client.get("/v1/runs").json()["runs"][0]["run_id"] == run_id


def test_api_unknown_run_is_404(api) -> None:
    client, _, _ = api
    assert client.get("/v1/runs/nope").status_code == 404
