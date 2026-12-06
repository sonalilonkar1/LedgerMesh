"""Run one repeatable load experiment and save everything under a run ID (LM-035).

From the repository root, with the stack running (``make infra-up``). The reset
step wipes the databases, so you must state that this is a local or test setup:

    LEDGERMESH_ENV=local uv run python -m tests.load.run \
        --mode two_phase_commit --users 20 --run-time 30s

Add faults with ``--fault kind:target@start+length`` (repeat the option for
several). This pauses the Wallet from second 10 to second 15 of the load:

    LEDGERMESH_ENV=local uv run python -m tests.load.run \
        --mode two_phase_commit --users 20 --run-time 30s --fault pause:wallet@10s+5s

Saga mode also needs the three Saga workers running on this machine
(``make run-coordinator-saga``, ``make run-wallet-saga``, ``make run-catalog-saga``).

Each run:

1. checks that every service (and, for Saga, every Saga worker) is up, that every
   database is local, and that no participant still holds a PREPARED transaction,
2. resets every database to the seed data, so runs start from the same state,
3. runs the Locust workload and any scheduled faults,
4. waits for the accepted transactions to settle and records how each one ended,
5. runs the LM-031 invariant checker over all four databases (ADR-001 §11),
6. saves the settings, statistics, per-transaction results, invariant results and
   fault timing to ``artifacts/load/<run-id>/`` (the artifacts folder is not committed).

The exit status is 0 for a valid run. It is 2 when the experiment itself went
wrong (for example a fault could not be injected or a service never recovered),
when a transaction never settled, or when any invariant is violated. Request
failures caused by a fault that did run are expected and are not errors.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

from sqlalchemy import create_engine, text

from infra.scripts.db import SAFE_ENVIRONMENTS, SERVICES, database_url
from tests.integration.invariants import check_project_invariants
from tests.load.events import EVENT_KINDS, EVENT_TOPICS
from tests.load.faults import (
    TARGETS,
    FaultError,
    FaultRunner,
    FaultSpec,
    is_ready,
    parse_seconds,
    validate_schedule,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
LOCUSTFILE = Path(__file__).with_name("locustfile.py")
MODES = ("two_phase_commit", "saga")
COORDINATOR_URL = "http://localhost:8000"
WALLET_URL = "http://localhost:8001"
CATALOG_URL = "http://localhost:8002"
LOAD_START_TIMEOUT_SECONDS = 60.0
POLL_WORKERS = 8
LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}
# Must match the final states the LM-031 checker (tests/integration/invariants.py) uses.
TERMINAL_STATUSES = {"COMMITTED", "ABORTED", "COMPLETED", "FAILED", "COMPENSATED"}
# Saga workers run on the host and serve /metrics (LM-029). These are the workers'
# default ports; each worker reads <SERVICE>_METRICS_PORT, and so does this check.
# test_saga_worker_ports_match_the_workers fails if a worker's default changes.
SAGA_WORKERS = {"coordinator": 9103, "wallet": 9101, "catalog": 9102}


def saga_worker_ports() -> dict[str, int]:
    return {
        service: int(os.environ.get(f"{service.upper()}_METRICS_PORT", default))
        for service, default in SAGA_WORKERS.items()
    }


RESET_TIMEOUT_SECONDS = 120.0
PREPARED_DRAIN_SECONDS = 30.0
WORKLOADS = {"two_phase_commit": "full_2pc_execution", "saga": "saga_via_workers"}


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


# Contention scenarios (LM-035). Each aims every virtual user at one scarce resource from
# the seed data, with almost no think time, so the redemptions really overlap. The harness
# reports them like any run: outcomes, unresolved transactions and invariant violations.
SCENARIOS = {
    # user-carol can pay for exactly one coffee: many redemptions compete for one balance.
    "balance-race": {
        "users": 20,
        "lm_user": "user-carol",
        "lm_reward": "reward-coffee",
        "think_time": "0-0.05",
    },
    # reward-last-unit has one unit left: many redemptions compete for the last unit.
    "last-unit-race": {
        "users": 20,
        "lm_user": "user-alice",
        "lm_reward": "reward-last-unit",
        "think_time": "0-0.05",
    },
}
DEFAULTS = {
    "users": 10,
    "lm_user": "user-alice",
    "lm_reward": "reward-coffee",
    "think_time": "0.2-0.6",
}


def apply_scenario(args: argparse.Namespace) -> None:
    """Fill every option the user left out from the scenario, then from the defaults."""
    preset = SCENARIOS.get(args.scenario, {})
    for name, default in DEFAULTS.items():
        if getattr(args, name) is None:
            setattr(args, name, preset.get(name, default))


def make_run_id(mode: str, users: int) -> str:
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    # The random suffix keeps two runs started in the same second apart.
    return f"{stamp}-{mode}-u{users}-{uuid.uuid4().hex[:6]}"


def git_commit() -> str | None:
    result = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, capture_output=True, text=True
    )
    return result.stdout.strip() if result.returncode == 0 else None


def fetch_json(url: str, timeout: float = 3.0) -> dict | None:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return json.load(response)
    except (urllib.error.URLError, TimeoutError, ConnectionError, ValueError):
        return None


def worker_is_up(port: int) -> bool:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=2):
            return True
    except (urllib.error.URLError, TimeoutError, ConnectionError):
        return False


def not_ready(mode: str) -> list[str]:
    """Every service (and Saga worker) the run needs that is not up right now."""
    missing = [target for target in TARGETS if not is_ready(target)]
    if mode == "saga":
        missing += [
            f"{service} saga worker (:{port})"
            for service, port in saga_worker_ports().items()
            if not worker_is_up(port)
        ]
    return missing


def require_stack(mode: str) -> None:
    missing = not_ready(mode)
    if missing:
        hint = "make infra-up"
        if mode == "saga":
            hint += ", then make run-coordinator-saga, run-wallet-saga and run-catalog-saga"
        sys.exit(f"Not ready: {', '.join(missing)}. Start them first ({hint}).")


def require_safe_reset() -> None:
    """Refuse to reset anything that is not a local or test database.

    The reset wipes every service database. The caller must say the setup is
    local or test, and every database URL (including any *_DATABASE_URL
    override) must point at this machine.
    """
    environment = os.environ.get("LEDGERMESH_ENV", "")
    if environment not in SAFE_ENVIRONMENTS:
        sys.exit(
            "Refusing to reset the databases: set LEDGERMESH_ENV=local or LEDGERMESH_ENV=test "
            f"(currently {environment!r}), or pass --no-reset."
        )
    for service in SERVICES:
        host = urlsplit(database_url(service)).hostname
        if host not in LOCAL_HOSTS:
            sys.exit(
                f"Refusing to reset the databases: {service} points at {host!r}, "
                "which is not this machine."
            )


def prepared_transactions() -> dict[str, int]:
    """PREPARED transactions still held in each service database."""
    counts = {}
    for service in SERVICES:
        engine = create_engine(database_url(service))
        try:
            with engine.connect() as connection:
                counts[service] = connection.scalar(
                    text(
                        "select count(*) from pg_prepared_xacts where database = current_database()"
                    )
                )
        finally:
            engine.dispose()
    return {service: count for service, count in counts.items() if count}


def require_no_prepared_transactions() -> None:
    """Refuse to reset while a 2PC participant still holds a PREPARED transaction.

    A fault run can leave one behind. It holds row locks, so the reset would block
    on it forever, and wiping the Coordinator would erase what recovery needs to
    finish it. Recovery normally drains them within seconds, so wait a little first.
    """
    deadline = time.monotonic() + PREPARED_DRAIN_SECONDS
    while (held := prepared_transactions()) and time.monotonic() < deadline:
        time.sleep(1.0)
    if held:
        listed = ", ".join(f"{service}={count}" for service, count in held.items())
        sys.exit(
            f"Refusing to reset: PREPARED transactions are still held ({listed}) after "
            f"{PREPARED_DRAIN_SECONDS:g}s. Let Coordinator recovery finish them, or inspect "
            "with `make db-prepared-list` and clear with `make db-prepared-clean`."
        )


def reset_data() -> None:
    # The seed script repeats the LEDGERMESH_ENV check; the environment is passed
    # through unchanged so that check stays in force.
    try:
        subprocess.run(
            [sys.executable, "-m", "infra.scripts.seed", "baseline"],
            cwd=REPO_ROOT,
            check=True,
            capture_output=True,
            text=True,
            timeout=RESET_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        sys.exit(
            f"The database reset did not finish within {RESET_TIMEOUT_SECONDS:g}s; something "
            "is holding a lock. Check `make db-prepared-list` and open connections."
        )
    except subprocess.CalledProcessError as error:
        sys.exit(f"The database reset failed:\n{(error.stderr or error.stdout).strip()[-2000:]}")


def starting_state(user_id: str, reward_id: str) -> dict | None:
    """Balances at the start, so a run that exhausts them can be told apart."""
    wallet = fetch_json(f"{WALLET_URL}/v1/wallets/{user_id}")
    reward = fetch_json(f"{CATALOG_URL}/v1/rewards/{reward_id}")
    if not wallet or not reward:
        return None
    affordable = wallet["available_points"] // reward["point_cost"]
    return {
        "available_points": wallet["available_points"],
        "reward_point_cost": reward["point_cost"],
        "available_inventory": reward["available_inventory"],
        "max_successful_redemptions": min(affordable, reward["available_inventory"]),
    }


def wait_for_load_start(run_dir: Path, locust: subprocess.Popen) -> float | None:
    """Epoch time at which Locust began the load, or None if it never did."""
    marker = run_dir / "load_started.txt"
    deadline = time.monotonic() + LOAD_START_TIMEOUT_SECONDS
    while time.monotonic() < deadline and locust.poll() is None:
        if marker.exists():
            try:
                return float(marker.read_text())
            except ValueError:  # still being written
                pass
        time.sleep(0.1)
    return None


def lookup_by_keys(keys: list[str]) -> dict[str, tuple[str, str]] | None:
    """Read-only lookup of redemptions by Idempotency-Key in the Coordinator database.

    Returns {key: (transaction_id, status)} for the keys that exist, or None if the
    database cannot be read or is not on this machine. Nothing is written and no
    request is sent to the Coordinator, so looking cannot create a transaction.
    """
    url = database_url("coordinator")
    if urlsplit(url).hostname not in LOCAL_HOSTS:
        return None
    try:
        engine = create_engine(url)
        with engine.connect() as connection:
            rows = connection.execute(
                text(
                    "select idempotency_key, transaction_id, status "
                    "from redemptions where idempotency_key = any(:keys)"
                ),
                {"keys": keys},
            ).all()
        engine.dispose()
    except Exception:  # the database is down or unreachable: the keys stay unknown
        return None
    return {row[0]: (str(row[1]), row[2]) for row in rows}


def resolve_unknown(rows: list[dict]) -> None:
    """Decide what became of requests whose response was lost, without sending any.

    A request that is found by its key was created and is tracked from now on; one
    that is not found was never created. If the lookup is impossible the rows stay
    unknown and the run is marked invalid.
    """
    unknown = [row for row in rows if row["creation"] == "unknown"]
    if not unknown:
        return
    found = lookup_by_keys([row["idempotency_key"] for row in unknown])
    if found is None:
        return
    for row in unknown:
        match = found.get(row["idempotency_key"])
        if match:
            row["transaction_id"] = match[0]
            row["creation"] = "recovered_existing"
        else:
            row["creation"] = "never_created"


def poll_status(transaction_id: str, deadline: float) -> str | None:
    """Current status of one redemption, never spending past the overall deadline."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return None
    body = fetch_json(f"{COORDINATOR_URL}/v1/redemptions/{transaction_id}", min(3.0, remaining))
    return body["status"] if body else None


def resolve_transactions(run_dir: Path, timeout: float) -> tuple[Counter, Counter, Counter]:
    """Find out how every redemption the load sent really ended.

    ``timeout`` is one overall budget for everything below.

    1. A request whose response was lost is looked up by its Idempotency-Key in the
       Coordinator database (read-only), to learn whether it was created. Nothing
       is ever sent to the Coordinator to find out.
    2. Every transaction that exists is polled until it reaches a final state.

    ``submissions.jsonl`` is rewritten with the result. A transaction still not
    final, or a request whose fate is still unknown, is reported as unresolved,
    separately from business failures.
    """
    path = run_dir / "submissions.jsonl"
    if not path.exists():
        return Counter(), Counter(), Counter()
    rows = [json.loads(line) for line in path.read_text().splitlines() if line]
    deadline = time.monotonic() + timeout

    resolve_unknown(rows)

    pending = [row for row in rows if row["creation"] in ("accepted", "recovered_existing")]
    with ThreadPoolExecutor(max_workers=POLL_WORKERS) as pool:
        while pending and time.monotonic() < deadline:
            ids = [row["transaction_id"] for row in pending]
            statuses = pool.map(lambda tid: poll_status(tid, deadline), ids)
            still_pending = []
            for row, status in zip(pending, statuses, strict=True):
                if status:
                    row["last_status"] = status
                if status in TERMINAL_STATUSES:
                    row["final_status"] = status
                else:
                    still_pending.append(row)
            pending = still_pending
            if pending:
                time.sleep(max(0.0, min(0.5, deadline - time.monotonic())))

    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    outcomes = Counter(row["final_status"] for row in rows if "final_status" in row)
    unresolved = Counter(
        row.get("last_status", "UNKNOWN")
        for row in rows
        if row["creation"] in ("accepted", "recovered_existing") and "final_status" not in row
    )
    creations = Counter(row["creation"] for row in rows)
    return outcomes, unresolved, creations


def service_engines() -> dict:
    """Engines for the four service databases; only local databases are allowed."""
    engines = {}
    for service in SERVICES:
        url = database_url(service)
        if urlsplit(url).hostname not in LOCAL_HOSTS:
            for engine in engines.values():
                engine.dispose()
            raise RuntimeError(f"{service} database is not on this machine")
        engines[service] = create_engine(url)
    return engines


def invariant_violations() -> list[str]:
    """Run the LM-031 checker over all four databases (ADR-001 §11)."""
    engines = service_engines()
    try:
        return list(check_project_invariants(engines).violations)
    finally:
        for engine in engines.values():
            engine.dispose()


def settle_and_check(run_dir: Path, timeout: float) -> tuple[dict, list[str]]:
    """Settle every transaction, then check invariants. Returns results and problems."""
    final, stuck, creations = resolve_transactions(run_dir, timeout)
    problems = []
    if creations["unknown"]:
        problems.append(
            f"{creations['unknown']} requests got no response and could not be resolved"
        )
    if stuck:
        problems.append(f"{sum(stuck.values())} transactions never settled: {dict(stuck)}")
    try:
        violations = invariant_violations()
    except Exception as error:  # an unreachable database means nothing was verified
        violations = None
        problems.append(f"the invariant checker could not run: {error}")
    for violation in violations or []:
        problems.append(f"invariant violated: {violation}")
    results = {
        "submissions": dict(creations),
        "final_outcomes": dict(final),
        "unresolved": dict(stuck),
        "invariant_violations": violations,
    }
    return results, problems


def load_started_at(run_dir: Path) -> float | None:
    try:
        return float((run_dir / "load_started.txt").read_text())
    except (OSError, ValueError):
        return None


def sold_out_before_first_fault(
    run_dir: Path, faults: list[FaultSpec], initial_state: dict | None
) -> str | None:
    """Warn when every possible success was submitted before any fault began.

    Then the faults only hit requests that were going to be rejected anyway, so the
    run says nothing about how a fault affects a redemption that could succeed.
    """
    path = run_dir / "submissions.jsonl"
    t0 = load_started_at(run_dir)
    if not faults or not initial_state or t0 is None or not path.exists():
        return None
    first_fault = t0 + min(fault.start for fault in faults)
    rows = [json.loads(line) for line in path.read_text().splitlines() if line]
    early_successes = sum(
        1
        for row in rows
        if row.get("final_status") in ("COMMITTED", "COMPLETED")
        and row["submitted_at"] < first_fault
    )
    limit = initial_state["max_successful_redemptions"]
    if early_successes >= limit:
        return (
            f"all {limit} possible successful redemptions were submitted before the first "
            "fault, so no fault hit a redemption that could succeed; use fewer users, a "
            "longer --think-time, or start the faults earlier"
        )
    return None


def parse_faults(texts: list[str]) -> list[FaultSpec]:
    try:
        faults = [FaultSpec.parse(text) for text in texts]
        validate_schedule(faults)
    except FaultError as error:
        sys.exit(f"Invalid --fault: {error}")
    return faults


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--mode", choices=MODES, required=True)
    parser.add_argument(
        "--scenario",
        choices=SCENARIOS,
        help="a contention preset: " + "; ".join(f"{name}" for name in SCENARIOS),
    )
    parser.add_argument("--users", type=int, help="concurrent virtual users (default 10)")
    parser.add_argument("--spawn-rate", type=int, help="users started per second (default: all)")
    parser.add_argument("--run-time", default="30s", help="for example 30s or 2m")
    parser.add_argument("--settle-timeout", default="30s", help="how long to wait for results")
    parser.add_argument("--lm-user", help="who redeems (default user-alice)")
    parser.add_argument("--lm-reward", help="what is redeemed (default reward-coffee)")
    parser.add_argument("--think-time", help="seconds each user waits, min-max (default 0.2-0.6)")
    parser.add_argument(
        "--fault",
        action="append",
        default=[],
        metavar="KIND:TARGET@START+LENGTH",
        help=(
            f"kind is kill, pause or stop with a target of {', '.join(TARGETS)}; or duplicate or "
            f"reorder (Saga only) with a topic of {', '.join(EVENT_TOPICS)}"
        ),
    )
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "artifacts" / "load")
    parser.add_argument("--no-reset", action="store_true", help="skip the database reset")
    args = parser.parse_args()
    apply_scenario(args)

    faults = parse_faults(args.fault)
    if any(fault.kind in EVENT_KINDS for fault in faults) and args.mode != "saga":
        sys.exit("Invalid --fault: duplicate and reorder act on Saga messages; use --mode saga")
    settle_timeout = parse_seconds(args.settle_timeout)
    require_stack(args.mode)
    if not args.no_reset:
        require_safe_reset()
        require_no_prepared_transactions()

    run_id = make_run_id(args.mode, args.users)
    run_dir = args.out / run_id
    run_dir.mkdir(parents=True)
    print(f"Run {run_id}\nResults: {run_dir}")

    if not args.no_reset:
        print("Resetting databases to the seed data...")
        reset_data()
    initial_state = starting_state(args.lm_user, args.lm_reward)

    started_at = utc_now()
    command = [
        sys.executable,
        "-m",
        "locust",
        "-f",
        str(LOCUSTFILE),
        "--headless",
        "--mode",
        args.mode,
        "--users",
        str(args.users),
        "--spawn-rate",
        str(args.spawn_rate or args.users),
        "--run-time",
        args.run_time,
        "--lm-user",
        args.lm_user,
        "--lm-reward",
        args.lm_reward,
        "--think-time",
        args.think_time,
        "--csv",
        str(run_dir / "locust"),
        # Failed requests are expected while a fault is active; they are reported
        # in the results, not through the exit status.
        "--exit-code-on-error",
        "0",
    ]
    locust = subprocess.Popen(
        command, cwd=REPO_ROOT, env={**os.environ, "LM_RUN_DIR": str(run_dir)}
    )

    problems: list[str] = []
    if initial_state is None:
        problems.append("the starting balance and stock could not be read")
    runner: FaultRunner | None = None
    try:
        if faults:
            started = wait_for_load_start(run_dir, locust)
            if started is None:
                problems.append("faults were requested but the load never started")
            else:
                runner = FaultRunner(faults, run_dir / "faults.jsonl", started, run_id)
                runner.start()
        locust_exit_code = locust.wait()
    except KeyboardInterrupt:
        problems.append("the run was interrupted")
        locust.terminate()
        locust_exit_code = locust.wait()
    finally:
        # Always undo any fault that is still active, even if the run failed.
        if runner is not None:
            runner.finish()
            problems.extend(runner.problems)
    finished_at = utc_now()

    if locust_exit_code != 0:
        problems.append(f"Locust exited with status {locust_exit_code}")

    print(f"Waiting up to {args.settle_timeout} for transactions to settle...")
    results, settle_problems = settle_and_check(run_dir, settle_timeout)
    settled_at = utc_now()
    problems.extend(settle_problems)
    warnings = [
        warning
        for warning in [sold_out_before_first_fault(run_dir, faults, initial_state)]
        if warning
    ]
    workload = WORKLOADS[args.mode]

    summary = {
        "run_id": run_id,
        "valid": not problems,
        "problems": problems,
        "warnings": warnings,
        "mode": args.mode,
        "scenario": args.scenario,
        "workload": workload,
        "users": args.users,
        "spawn_rate": args.spawn_rate or args.users,
        "think_time": args.think_time,
        "run_time": args.run_time,
        "user_id": args.lm_user,
        "reward_id": args.lm_reward,
        "starting_state": initial_state,
        "faults": [str(fault) for fault in faults],
        "database_reset": not args.no_reset,
        "git_commit": git_commit(),
        "started_at": started_at,
        "finished_at": finished_at,
        # finished_at is when the load stopped; settled_at is when every accepted
        # transaction had settled and the invariants were checked.
        "settled_at": settled_at,
        "locust_exit_code": locust_exit_code,
        **results,
    }
    (run_dir / "run.json").write_text(json.dumps(summary, indent=2))

    print(f"\nWorkload: {workload}")
    print(f"Requests sent, by how creation ended: {results['submissions']}")
    print(f"Final outcomes: {results['final_outcomes']}")
    print(f"Unresolved after {args.settle_timeout}: {results['unresolved']}")
    violations = results["invariant_violations"]
    print(f"Invariant violations: {'not checked' if violations is None else len(violations)}")
    for warning in warnings:
        print(f"WARNING: {warning}")
    if problems:
        print("RUN INVALID:\n  - " + "\n  - ".join(problems))
    print(f"Saved run {run_id} to {run_dir}")
    sys.exit(0 if not problems else 2)


if __name__ == "__main__":
    main()
