"""Tests for run validity: invariants, preflight, reset safety, recovery (LM-035)."""

import json
import re
import subprocess
import time
from collections import Counter

import pytest

from tests.load import faults as fault_module
from tests.load import run as run_module
from tests.load.classify import think_time_range
from tests.load.faults import FaultRunner, FaultSpec

# --- the invariant checker decides validity (ADR-001 §11) -------------------------


@pytest.fixture
def settled(monkeypatch):
    """Settlement that resolved everything, with a controllable invariant result."""
    state = {
        "unresolved": Counter(),
        "violations": [],
        "creations": Counter({"accepted": 3}),
    }

    def fake_resolve(run_dir, timeout):
        return Counter({"COMMITTED": 3}), state["unresolved"], state["creations"]

    def fake_violations():
        if isinstance(state["violations"], Exception):
            raise state["violations"]
        return state["violations"]

    monkeypatch.setattr(run_module, "resolve_transactions", fake_resolve)
    monkeypatch.setattr(run_module, "invariant_violations", fake_violations)
    return state


def test_a_clean_settlement_with_no_violations_is_valid(tmp_path, settled):
    results, problems = run_module.settle_and_check(tmp_path, 5)
    assert problems == []
    assert results["invariant_violations"] == []
    assert results["final_outcomes"] == {"COMMITTED": 3}


def test_an_invariant_violation_makes_the_run_invalid(tmp_path, settled):
    settled["violations"] = ["INV-01: 1 wallet balances are negative"]
    results, problems = run_module.settle_and_check(tmp_path, 5)
    assert problems == ["invariant violated: INV-01: 1 wallet balances are negative"]
    assert results["invariant_violations"] == ["INV-01: 1 wallet balances are negative"]


def test_a_transaction_that_never_settled_makes_the_run_invalid(tmp_path, settled):
    settled["unresolved"] = Counter({"ABORT_DECIDED": 39})
    _results, problems = run_module.settle_and_check(tmp_path, 5)
    assert any("39 transactions never settled" in problem for problem in problems)


def test_a_checker_that_cannot_run_makes_the_run_invalid(tmp_path, settled):
    settled["violations"] = RuntimeError("wallet database is not on this machine")
    results, problems = run_module.settle_and_check(tmp_path, 5)
    assert results["invariant_violations"] is None
    assert any("invariant checker could not run" in problem for problem in problems)


def test_the_checker_refuses_a_database_that_is_not_local(monkeypatch):
    monkeypatch.setenv("CATALOG_DATABASE_URL", "postgresql+psycopg://u:p@db.example.com/c")
    with pytest.raises(RuntimeError, match="catalog"):
        run_module.invariant_violations()


# --- preflight checks every service ------------------------------------------------


def test_preflight_lists_every_service_that_is_down(monkeypatch):
    monkeypatch.setattr(run_module, "is_ready", lambda target: target != "wallet")
    assert run_module.not_ready("two_phase_commit") == ["wallet"]
    with pytest.raises(SystemExit, match="wallet"):
        run_module.require_stack("two_phase_commit")


def test_saga_preflight_also_needs_the_saga_workers(monkeypatch):
    monkeypatch.setattr(run_module, "is_ready", lambda target: True)
    monkeypatch.setattr(run_module, "worker_is_up", lambda port: port != 9101)
    assert run_module.not_ready("two_phase_commit") == []
    assert run_module.not_ready("saga") == ["wallet saga worker (:9101)"]
    with pytest.raises(SystemExit, match="run-wallet-saga"):
        run_module.require_stack("saga")


def test_saga_worker_ports_match_the_workers():
    """The preflight must probe the port each worker really serves /metrics on."""
    for service, port in run_module.SAGA_WORKERS.items():
        source = (run_module.REPO_ROOT / f"services/{service}/app/saga_worker.py").read_text()
        served = re.search(r"start_metrics_server\([^)]*?(\d{4,5})\)", source)
        assert served, f"no start_metrics_server call in the {service} saga worker"
        assert int(served.group(1)) == port, f"{service} saga worker serves {served.group(1)}"


def test_a_missing_coordinator_worker_fails_saga_preflight(monkeypatch):
    coordinator_port = run_module.SAGA_WORKERS["coordinator"]
    monkeypatch.setattr(run_module, "is_ready", lambda target: True)
    monkeypatch.setattr(run_module, "worker_is_up", lambda port: port != coordinator_port)
    assert run_module.not_ready("saga") == [f"coordinator saga worker (:{coordinator_port})"]
    with pytest.raises(SystemExit, match="coordinator saga worker"):
        run_module.require_stack("saga")


def test_worker_ports_follow_the_workers_own_override(monkeypatch):
    monkeypatch.setenv("COORDINATOR_METRICS_PORT", "9200")
    assert run_module.saga_worker_ports()["coordinator"] == 9200


# --- reset safety ------------------------------------------------------------------


def test_reset_is_refused_while_a_prepared_transaction_is_held(monkeypatch):
    monkeypatch.setattr(run_module, "PREPARED_DRAIN_SECONDS", 0)
    monkeypatch.setattr(run_module, "prepared_transactions", lambda: {"wallet": 1})
    with pytest.raises(SystemExit, match="db-prepared-clean"):
        run_module.require_no_prepared_transactions()


def test_reset_waits_for_recovery_to_drain_prepared_transactions(monkeypatch):
    held = iter([{"wallet": 1}, {}])
    monkeypatch.setattr(run_module, "prepared_transactions", lambda: next(held))
    monkeypatch.setattr(run_module.time, "sleep", lambda seconds: None)
    run_module.require_no_prepared_transactions()  # returns once nothing is held


def test_a_reset_that_hangs_is_stopped_with_a_message(monkeypatch):
    def hang(*args, **kwargs):
        assert kwargs["timeout"] == run_module.RESET_TIMEOUT_SECONDS
        raise subprocess.TimeoutExpired("seed", kwargs["timeout"])

    monkeypatch.setattr(run_module.subprocess, "run", hang)
    with pytest.raises(SystemExit, match="did not finish"):
        run_module.reset_data()


def test_a_failed_reset_shows_why(monkeypatch):
    def fail(*args, **kwargs):
        raise subprocess.CalledProcessError(1, "seed", stderr="LEDGERMESH_ENV must be local")

    monkeypatch.setattr(run_module.subprocess, "run", fail)
    with pytest.raises(SystemExit, match="LEDGERMESH_ENV must be local"):
        run_module.reset_data()


# --- recovery across services --------------------------------------------------------


def test_a_killed_service_is_restarted_without_waiting_for_its_dependencies(monkeypatch):
    commands = []
    monkeypatch.setattr(
        fault_module.subprocess, "run", lambda command, **kwargs: commands.append(command)
    )
    fault_module.cleanup("kill", "wallet")
    fault_module.cleanup("stop", "wallet")
    assert all(
        command[-5:] == ["up", "-d", "--no-deps", "--no-build", "wallet"] for command in commands
    )


def test_a_cleanup_blocked_by_another_fault_is_retried_until_it_works(tmp_path, monkeypatch):
    """kill:wallet cleans up while Kafka is still stopped by another fault."""
    attempts = []

    def cleanup(kind, target):
        attempts.append(target)
        if len(attempts) < 3:
            raise subprocess.CalledProcessError(
                1, "docker", stderr="dependency failed to start: container kafka exited (143)"
            )

    monkeypatch.setattr(fault_module, "inject", lambda kind, target: None)
    monkeypatch.setattr(fault_module, "cleanup", cleanup)
    monkeypatch.setattr(fault_module, "CLEANUP_RETRY_SECONDS", 0.01)
    monkeypatch.setattr(fault_module, "seconds_until_healthy", lambda target: 0.1)

    runner = FaultRunner([FaultSpec.parse("kill:wallet@0s+0s")], tmp_path / "f.jsonl", time.time())
    runner.start()
    for thread in runner._threads:
        thread.join(timeout=5)

    assert runner.problems == []
    log = [json.loads(line) for line in (tmp_path / "f.jsonl").read_text().splitlines()]
    assert log[-1]["event"] == "cleanup" and log[-1]["ok"] and log[-1]["attempts"] == 3


def test_a_cleanup_that_never_works_makes_the_run_invalid(tmp_path, monkeypatch):
    def cleanup(kind, target):
        raise subprocess.CalledProcessError(1, "docker", stderr="still failing")

    monkeypatch.setattr(fault_module, "inject", lambda kind, target: None)
    monkeypatch.setattr(fault_module, "cleanup", cleanup)
    monkeypatch.setattr(fault_module, "CLEANUP_RETRY_SECONDS", 0.01)
    monkeypatch.setattr(fault_module, "RECOVERY_TIMEOUT_SECONDS", 0.05)

    runner = FaultRunner([FaultSpec.parse("kill:wallet@0s+0s")], tmp_path / "f.jsonl", time.time())
    runner.start()
    for thread in runner._threads:
        thread.join(timeout=5)

    assert any("could not be cleaned up" in problem for problem in runner.problems)


def test_every_fault_line_carries_a_stable_fault_id(tmp_path, monkeypatch):
    monkeypatch.setattr(fault_module, "inject", lambda kind, target: None)
    monkeypatch.setattr(fault_module, "cleanup", lambda kind, target: None)
    monkeypatch.setattr(fault_module, "seconds_until_healthy", lambda target: 0.1)
    specs = [FaultSpec.parse("pause:wallet@0s+0s"), FaultSpec.parse("kill:catalog@0s+0s")]

    runner = FaultRunner(specs, tmp_path / "f.jsonl", time.time(), run_id="r1")
    runner.start()
    for thread in runner._threads:
        thread.join(timeout=5)

    lines = [json.loads(line) for line in (tmp_path / "f.jsonl").read_text().splitlines()]
    assert {line["fault_id"] for line in lines} == {"r1-0-pause-wallet", "r1-1-kill-catalog"}


# --- the workload must still be committing when a fault fires ------------------------


def write_submissions(run_dir, t0: float, times_and_statuses) -> None:
    (run_dir / "load_started.txt").write_text(str(t0))
    rows = [
        {"submitted_at": t0 + offset, "final_status": status}
        for offset, status in times_and_statuses
    ]
    (run_dir / "submissions.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))


def test_a_sell_out_before_the_first_fault_is_warned_about(tmp_path):
    write_submissions(tmp_path, 1000.0, [(1, "COMMITTED"), (2, "COMMITTED"), (12, "ABORTED")])
    warning = run_module.sold_out_before_first_fault(
        tmp_path, [FaultSpec.parse("pause:wallet@10s+5s")], {"max_successful_redemptions": 2}
    )
    assert warning and "before the first fault" in warning


def test_no_warning_when_successes_continue_past_the_first_fault(tmp_path):
    write_submissions(tmp_path, 1000.0, [(1, "COMMITTED"), (12, "COMMITTED")])
    assert (
        run_module.sold_out_before_first_fault(
            tmp_path, [FaultSpec.parse("pause:wallet@10s+5s")], {"max_successful_redemptions": 2}
        )
        is None
    )


@pytest.mark.parametrize(("text", "expected"), [("0.2-0.6", (0.2, 0.6)), ("1", (1.0, 1.0))])
def test_think_time_parses_a_range_or_a_fixed_wait(text, expected):
    assert think_time_range(text) == expected


@pytest.mark.parametrize("text", ["2-1", "-1", "fast"])
def test_think_time_rejects_bad_ranges(text):
    with pytest.raises(ValueError):
        think_time_range(text)


# --- every supported fault category, end to end through the harness ---------------
# Docker is replaced at the `compose` call, so the real kind -> command mapping,
# the runner's bookkeeping and the run's validity check are all exercised.

COMPOSE_COMMANDS = {
    "kill": (["kill", "{t}"], ["up", "-d", "--no-deps", "--no-build", "{t}"]),
    "pause": (["pause", "{t}"], ["unpause", "{t}"]),
    "stop": (["stop", "{t}"], ["up", "-d", "--no-deps", "--no-build", "{t}"]),
}


@pytest.mark.parametrize("target", [*fault_module.TARGETS])
@pytest.mark.parametrize("kind", ["kill", "pause", "stop"])
def test_each_supported_fault_is_triggered_cleaned_up_recorded_and_checked(
    kind, target, tmp_path, monkeypatch, settled
):
    issued: list[list[str]] = []
    monkeypatch.setattr(
        fault_module,
        "compose",
        lambda command, name: issued.append([*command, name]),
    )
    monkeypatch.setattr(fault_module, "seconds_until_healthy", lambda name: 0.2)
    checked: list[bool] = []
    monkeypatch.setattr(run_module, "invariant_violations", lambda: checked.append(True) or [])

    runner = FaultRunner(
        [FaultSpec.parse(f"{kind}:{target}@0s+0s")],
        tmp_path / "faults.jsonl",
        time.time(),
        run_id="20261204T000000-test",
    )
    runner.start()
    for thread in runner._threads:
        thread.join(timeout=5)
    runner.finish()
    _results, problems = run_module.settle_and_check(tmp_path, 5)

    trigger, cleanup = (
        [part.format(t=target) for part in command] for command in COMPOSE_COMMANDS[kind]
    )
    assert issued == [trigger, cleanup]  # triggered, then undone
    lines = [json.loads(line) for line in (tmp_path / "faults.jsonl").read_text().splitlines()]
    assert [line["event"] for line in lines] == ["inject", "cleanup"]
    assert {line["fault_id"] for line in lines} == {f"20261204T000000-test-0-{kind}-{target}"}
    assert lines[-1]["recovered"] is True
    assert checked == [True]  # the invariant checker ran after the fault
    assert runner.problems == [] and problems == []


def test_a_timed_out_injection_is_cleaned_up_with_retries_and_still_invalidates_the_run(
    tmp_path, monkeypatch
):
    """Docker applied the pause, then the command timed out; the first cleanup also fails."""
    attempts = []

    def cleanup(kind, target):
        attempts.append(target)
        if len(attempts) == 1:
            raise subprocess.CalledProcessError(1, "docker", stderr="container is busy")

    def inject(kind, target):
        raise subprocess.TimeoutExpired("docker", 120)

    monkeypatch.setattr(fault_module, "inject", inject)
    monkeypatch.setattr(fault_module, "cleanup", cleanup)
    monkeypatch.setattr(fault_module, "CLEANUP_RETRY_SECONDS", 0.01)
    monkeypatch.setattr(fault_module, "seconds_until_healthy", lambda target: 0.3)

    runner = FaultRunner([FaultSpec.parse("pause:wallet@0s+0s")], tmp_path / "f.jsonl", time.time())
    runner.start()
    for thread in runner._threads:
        thread.join(timeout=5)

    log = [json.loads(line) for line in (tmp_path / "f.jsonl").read_text().splitlines()]
    assert attempts == ["wallet", "wallet"]  # retried after the first cleanup failed
    assert log[0]["event"] == "inject" and log[0]["ok"] is False
    assert log[1]["event"] == "cleanup" and log[1]["ok"] and log[1]["attempts"] == 2
    assert log[1]["recovered"] is True  # health was checked and restored
    assert any("could not be injected" in problem for problem in runner.problems)  # run invalid


def test_a_failed_injection_whose_cleanup_never_works_makes_the_run_invalid(tmp_path, monkeypatch):
    def inject(kind, target):
        raise subprocess.TimeoutExpired("docker", 120)

    def cleanup(kind, target):
        raise subprocess.CalledProcessError(1, "docker", stderr="still failing")

    monkeypatch.setattr(fault_module, "inject", inject)
    monkeypatch.setattr(fault_module, "cleanup", cleanup)
    monkeypatch.setattr(fault_module, "CLEANUP_RETRY_SECONDS", 0.01)
    monkeypatch.setattr(fault_module, "RECOVERY_TIMEOUT_SECONDS", 0.05)

    runner = FaultRunner([FaultSpec.parse("pause:wallet@0s+0s")], tmp_path / "f.jsonl", time.time())
    runner.start()
    for thread in runner._threads:
        thread.join(timeout=5)

    assert any("could not be cleaned up" in problem for problem in runner.problems)


@pytest.mark.parametrize("target", [*fault_module.TARGETS])
def test_the_fault_is_cleaned_up_when_the_load_ends_while_it_is_active(
    target, tmp_path, monkeypatch
):
    calls = []
    monkeypatch.setattr(fault_module, "inject", lambda kind, name: calls.append(f"inject {name}"))
    monkeypatch.setattr(fault_module, "cleanup", lambda kind, name: calls.append(f"cleanup {name}"))
    monkeypatch.setattr(fault_module, "seconds_until_healthy", lambda name: 0.1)

    runner = FaultRunner(
        [FaultSpec.parse(f"stop:{target}@0s+600s")], tmp_path / "f.jsonl", time.time()
    )
    runner.start()
    deadline = time.time() + 5
    while "inject " + target not in calls and time.time() < deadline:
        time.sleep(0.01)
    runner.finish()  # the load ends long before the 600 s fault would

    assert calls == [f"inject {target}", f"cleanup {target}"]
    assert any("cut short" in problem for problem in runner.problems)


@pytest.mark.parametrize("target", [*fault_module.TARGETS])
def test_a_service_that_does_not_recover_invalidates_the_run(target, tmp_path, monkeypatch):
    monkeypatch.setattr(fault_module, "inject", lambda kind, name: None)
    monkeypatch.setattr(fault_module, "cleanup", lambda kind, name: None)
    monkeypatch.setattr(fault_module, "seconds_until_healthy", lambda name: None)

    runner = FaultRunner(
        [FaultSpec.parse(f"kill:{target}@0s+0s")], tmp_path / "f.jsonl", time.time()
    )
    runner.start()
    for thread in runner._threads:
        thread.join(timeout=5)

    assert any("not healthy again" in problem for problem in runner.problems)


# --- contention scenarios ---------------------------------------------------------


def parsed(*argv):
    import argparse

    namespace = argparse.Namespace(
        scenario=None, users=None, lm_user=None, lm_reward=None, think_time=None
    )
    for name, value in zip(argv[::2], argv[1::2], strict=True):
        setattr(namespace, name, value)
    run_module.apply_scenario(namespace)
    return namespace


def test_without_a_scenario_the_usual_defaults_apply():
    args = parsed()
    assert (args.users, args.lm_user, args.lm_reward, args.think_time) == (
        10,
        "user-alice",
        "reward-coffee",
        "0.2-0.6",
    )


def test_the_balance_race_targets_the_wallet_that_can_afford_one_redemption():
    args = parsed("scenario", "balance-race")
    assert (args.lm_user, args.lm_reward) == ("user-carol", "reward-coffee")
    assert args.users == 20 and args.think_time == "0-0.05"


def test_the_last_unit_race_targets_the_reward_with_one_unit_left():
    args = parsed("scenario", "last-unit-race")
    assert (args.lm_user, args.lm_reward) == ("user-alice", "reward-last-unit")


def test_an_explicit_option_beats_the_scenario():
    args = parsed("scenario", "balance-race", "users", 5)
    assert args.users == 5 and args.lm_user == "user-carol"


def test_the_scenarios_use_seeded_resources():
    from infra.scripts import seed

    wallets = {wallet.user_id: wallet.available_points for wallet in seed.WALLETS}
    rewards = {reward.reward_id: reward.total_inventory for reward in seed.REWARDS}
    for preset in run_module.SCENARIOS.values():
        assert preset["lm_user"] in wallets and preset["lm_reward"] in rewards
    assert wallets["user-carol"] == 150 and rewards["reward-last-unit"] == 1
