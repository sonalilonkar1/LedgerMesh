"""Run the approved LM-036 2PC/Saga experiment matrix.

This wrapper deliberately delegates one trial to the LM-035 harness.  The
harness resets local databases, injects and cleans up faults, settles every
redemption, and runs the LM-031 invariant checker after each trial.  This file
only provides repetition, Prometheus snapshots, and comparable aggregates.

Run from the repository root after LM-035 is merged or checked out:

    LEDGERMESH_ENV=local uv run python -m tests.experiments.run_matrix
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import statistics
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tests.experiments import prometheus
from tests.load.faults import EVENT_KINDS, FaultSpec, parse_seconds
from tests.load.run import SCENARIOS, saga_worker_ports

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = Path(__file__).with_name("matrix.json")
DEFAULT_OUTPUT = ROOT / "artifacts" / "experiments"

SERVICE_PORTS = {
    "coordinator": 8000,
    "wallet": 8001,
    "catalog": 8002,
    "audit-ledger": 8003,
}


MODES = {"two_phase_commit", "saga"}
EXPECTABLE = {"compensations", "retries"}


@dataclass(frozen=True)
class Configuration:
    """One row of the matrix.

    ``scenario`` is a contention preset from ``tests.load.run`` (it sets its own
    user, reward, user count and think time). ``users`` and ``think_time`` override
    the preset or the matrix default. ``expect_nonzero`` lists counters that must
    read above zero in the modes where they apply; it is how a scenario known to
    compensate proves that compensations are really being measured.
    ``settle_timeout`` overrides the matrix default for a configuration whose
    backlog takes longer to drain (a contention scenario that offers thousands of
    requests); a trial that is still unsettled at the limit stays invalid.
    """

    name: str
    faults: tuple[str, ...]
    modes: tuple[str, ...]
    scenario: str | None = None
    users: int | None = None
    think_time: str | None = None
    expect_nonzero: tuple[str, ...] = ()
    settle_timeout: str | None = None


def load_config(path: Path) -> dict[str, Any]:
    with path.open() as stream:
        config = json.load(stream)
    trials = config.get("trials")
    if not isinstance(trials, int) or trials < 3:
        raise ValueError("trials must be an integer >= 3")
    names = [item.get("name") for item in config.get("configurations", [])]
    if len(set(names)) != len(names):
        raise ValueError("configuration names must be unique")
    for item in config.get("configurations", []):
        if not item.get("name") or not item.get("modes"):
            raise ValueError("every configuration needs a name and at least one mode")
        unknown = set(item["modes"]) - MODES
        if unknown:
            raise ValueError(f"unknown modes: {sorted(unknown)}")
        if item.get("scenario") is not None and item["scenario"] not in SCENARIOS:
            raise ValueError(f"{item['name']}: unknown scenario {item['scenario']!r}")
        if item.get("settle_timeout") is not None:
            # The harness parser is the authority on durations, as for faults.
            parse_seconds(item["settle_timeout"])
        unexpected = set(item.get("expect_nonzero", [])) - EXPECTABLE
        if unexpected:
            raise ValueError(f"{item['name']}: cannot expect {sorted(unexpected)}")
        for text in item.get("faults", []):
            # The harness parser is the authority on fault syntax.
            spec = FaultSpec.parse(text)
            if spec.kind in EVENT_KINDS and "saga" not in item["modes"]:
                raise ValueError(f"{item['name']}: {spec.kind} faults need the saga mode")
            if spec.kind in EVENT_KINDS and "two_phase_commit" in item["modes"]:
                raise ValueError(f"{item['name']}: {spec.kind} faults run in saga mode only")
    return config


def configurations(config: dict[str, Any]) -> list[Configuration]:
    return [
        Configuration(
            name=item["name"],
            faults=tuple(item.get("faults", [])),
            modes=tuple(item["modes"]),
            scenario=item.get("scenario"),
            users=item.get("users"),
            think_time=item.get("think_time"),
            expect_nonzero=tuple(item.get("expect_nonzero", [])),
            settle_timeout=item.get("settle_timeout"),
        )
        for item in config["configurations"]
    ]


def check_expectations(result: dict[str, Any], item: Configuration, mode: str) -> None:
    """Fail a trial whose required counter reads zero or could not be measured."""
    for name in item.expect_nonzero:
        status = result[f"{name}_status"]
        if status == NOT_APPLICABLE:
            continue  # the counter does not exist in this mode
        value = result[name]
        if not value:
            result["problems"].append(
                f"{item.name} expects {name} > 0 but measured {value!r} ({status}); "
                "either the scenario did not exercise it or the metric was not collected"
            )
            result["valid"] = False


def trial_command(
    mode: str, item: Configuration, config: dict[str, Any], trial_root: Path
) -> list[str]:
    """The ``tests.load.run`` command for one trial.

    A scenario supplies its own user count and think time, so the matrix defaults
    are passed only for configurations without one; an explicit ``users`` or
    ``think_time`` on the configuration always wins.
    """
    users = item.users or (None if item.scenario else config.get("users", 5))
    think_time = item.think_time or (None if item.scenario else config.get("think_time", "1-2"))
    command = [sys.executable, "-m", "tests.load.run", "--mode", mode]
    if item.scenario:
        command.extend(("--scenario", item.scenario))
    if users is not None:
        command.extend(("--users", str(users)))
    if think_time is not None:
        command.extend(("--think-time", think_time))
    command.extend(
        (
            "--run-time",
            config.get("run_time", "30s"),
            "--settle-timeout",
            item.settle_timeout or config.get("settle_timeout", "60s"),
            "--out",
            str(trial_root),
        )
    )
    for fault in item.faults:
        command.extend(("--fault", fault))
    return command


def metric_endpoints(mode: str) -> dict[str, str]:
    """The /metrics endpoints a run in ``mode`` is measured from.

    The Saga workers record the redemption outcomes, durations, retries and
    compensations, so Saga runs also read them. Their ports come from the
    harness (``tests.load.run``), which honours ``<SERVICE>_METRICS_PORT``.
    """
    endpoints = {
        f"{service}-api": f"http://127.0.0.1:{port}/metrics"
        for service, port in SERVICE_PORTS.items()
    }
    if mode == "saga":
        for service, port in saga_worker_ports().items():
            endpoints[f"{service}-worker"] = f"http://127.0.0.1:{port}/metrics"
    return endpoints


def take_snapshot(mode: str) -> prometheus.Snapshot:
    return prometheus.scrape(metric_endpoints(mode))


def seconds_between(summary: dict[str, Any], start: str, end: str) -> float | None:
    try:
        began = datetime.fromisoformat(summary[start])
        ended = datetime.fromisoformat(summary[end])
    except (KeyError, TypeError, ValueError):
        return None
    return max(0.0, (ended - began).total_seconds())


def windows(summary: dict[str, Any]) -> dict[str, float | None]:
    """The measurement windows, all from the harness's own timestamps.

    * ``load``: from the harness starting Locust to the load stopping.
    * ``settle``: from the load stopping until every accepted transaction had a
      terminal outcome and the invariants were checked.
    * ``window``: load + settle, the interval in which the successes happened.
    """
    load = seconds_between(summary, "started_at", "finished_at")
    window = seconds_between(summary, "started_at", "settled_at")
    settle = seconds_between(summary, "finished_at", "settled_at")
    return {"load": load, "settle": settle, "window": window}


def rate(numerator: float, denominator: float | None) -> float | None:
    """``numerator / denominator``, or None when there is nothing to divide by."""
    if not denominator:
        return None
    return round(numerator / denominator, 6)


def mean(values: list[float]) -> float | None:
    return round(sum(values) / len(values), 6) if values else None


def fault_timing(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Outage and recovery time from the harness's fault log (``faults.jsonl``).

    Two intervals per restart-type fault, both from the harness's own clock:

    * ``outage_seconds``: the inject command was issued until the service answered
      ``/health`` (or Docker reported Kafka healthy) again. This is what a client
      experiences: the injected outage, the cleanup command and the restart.
    * ``time_to_healthy_seconds``: the cleanup command returned until the service
      was ready. This is the restart cost alone; it excludes the injected outage.

    Faults that do not restart anything (duplicate or reorder events) have neither.
    """
    injected: dict[str, float] = {}
    outages: list[float] = []
    healthy: list[float] = []
    failed = 0
    restarts = 0
    for record in records:
        fault_id = record.get("fault_id")
        if record.get("event") == "inject" and record.get("ok"):
            injected[fault_id] = record["issued_offset_seconds"]
        elif record.get("event") == "cleanup":
            if record.get("healthy_after_seconds") is None and record.get("recovered") is not False:
                continue  # nothing was restarted
            restarts += 1
            if not record.get("recovered") or fault_id not in injected:
                failed += 1
                continue
            healthy.append(record["healthy_after_seconds"])
            outages.append(record["offset_seconds"] - injected[fault_id])
    if restarts == 0:
        status = NOT_APPLICABLE
    elif failed:
        status = f"unmeasured({failed} of {restarts} faults did not recover or lack a record)"
    else:
        status = "ok"
    use = not failed
    return {
        "outage_seconds_avg": mean(outages) if use else None,
        "time_to_healthy_seconds_avg": mean(healthy) if use else None,
        "recovery_status": status,
    }


NOT_APPLICABLE = "not_applicable"


def measure_counter(
    mode: str, applies_to: str, before: prometheus.Snapshot, after: prometheus.Snapshot, name: str
) -> tuple[float | None, str]:
    """A counter's increase and its status; ``not_applicable`` outside ``applies_to``."""
    if mode != applies_to:
        return None, NOT_APPLICABLE
    result = prometheus.increase(before, after, name)
    return result.value, prometheus.describe(result)


def summarize(
    summary: dict[str, Any],
    before: prometheus.Snapshot,
    after: prometheus.Snapshot,
    mode: str,
    fault_records: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    span = windows(summary)
    submissions = summary.get("submissions", {})
    outcomes = summary.get("final_outcomes", {})
    attempted = sum(submissions.values())
    accepted = submissions.get("accepted", 0) + submissions.get("recovered_existing", 0)
    terminal = sum(outcomes.values())
    problems = list(summary.get("problems", []))
    if attempted and accepted == 0:
        problems.append("no redemption was accepted; Coordinator may not be leader")
    if accepted and terminal == 0:
        problems.append("accepted redemptions produced no terminal outcome")
    successful = outcomes.get("COMMITTED", 0) + outcomes.get("COMPLETED", 0)
    stock_limit = (summary.get("starting_state") or {}).get("max_successful_redemptions")
    # Without settled_at (an older run.json) only the load window is known, so the
    # throughput is an upper bound: successes that finished while settling are
    # counted against the shorter load window.
    window = span["window"] if span["window"] is not None else span["load"]
    window_basis = "load+settle" if span["window"] is not None else "load_only"

    latency = prometheus.average(before, after, "ledgermesh_redemption_duration_seconds")
    if mode == "two_phase_commit":
        blocking = prometheus.average(before, after, "ledgermesh_2pc_prepared_hold_seconds")
        blocking_value, blocking_status = blocking.value, blocking.status
    else:
        blocking_value, blocking_status = None, NOT_APPLICABLE
    retries, retries_status = measure_counter(
        mode, "saga", before, after, "ledgermesh_retries_total"
    )
    compensations, compensations_status = measure_counter(
        mode, "saga", before, after, "ledgermesh_compensations_total"
    )
    return {
        "valid": bool(summary.get("valid")) and not problems,
        "problems": problems,
        "attempted": attempted,
        "accepted": accepted,
        "terminal": terminal,
        "successful": successful,
        "outcomes": dict(outcomes),
        "offered_per_second": rate(attempted, span["load"]),
        "throughput_success_per_second": rate(successful, window),
        "acceptance_rate": rate(accepted, attempted),
        "business_success_rate": rate(successful, accepted),
        "window_basis": window_basis,
        "stock_limit": stock_limit,
        "stock_limit_reached": bool(stock_limit is not None and successful >= stock_limit),
        "warnings": list(summary.get("warnings", [])),
        "latency_seconds_avg": latency.value,
        "latency_status": latency.status,
        **fault_timing(fault_records or []),
        "blocking_seconds_avg": blocking_value,
        "blocking_status": blocking_status,
        "retries": retries,
        "retries_status": retries_status,
        "compensations": compensations,
        "compensations_status": compensations_status,
        "scrape_failures": {**before.failed, **{f"after:{k}": v for k, v in after.failed.items()}},
        "faults": summary.get("faults", []),
        "invariant_violations": summary.get("invariant_violations"),
        "unresolved": summary.get("unresolved", {}),
        "load_seconds": span["load"],
        "settle_seconds": span["settle"],
        "window_seconds": window,
        "_fault_records": fault_records or [],
    }


def read_fault_records(run_dir: Path) -> list[dict[str, Any]]:
    path = run_dir / "faults.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def run_trial(
    mode: str, item: Configuration, trial: int, config: dict[str, Any], output: Path
) -> dict[str, Any]:
    trial_root = output / item.name / mode / f"trial-{trial:02d}"
    trial_root.mkdir(parents=True, exist_ok=True)
    before = take_snapshot(mode)
    command = trial_command(mode, item, config, trial_root)
    completed = subprocess.run(
        command,
        cwd=ROOT,
        env=dict(os.environ),
        check=False,
    )
    identity = {
        "configuration": item.name,
        "mode": mode,
        "trial": trial,
        "exit_code": completed.returncode,
        # The effective command, with the output path made relative to the run.
        "command": [
            arg.replace(str(output), "<out>") if isinstance(arg, str) else arg for arg in command
        ],
    }
    run_files = sorted(trial_root.glob("*/run.json"))
    if not run_files:
        # A harness crash is one invalid trial, not the end of the whole matrix.
        return {
            **identity,
            "valid": False,
            "problems": [f"the harness produced no run.json (exit {completed.returncode})"],
            "run_id": None,
            "git_commit": None,
            "run_dir": None,
            "_fault_records": [],
        }
    run_dir = run_files[-1].parent
    summary = json.loads(run_files[-1].read_text())
    after = take_snapshot(mode)
    result = summarize(summary, before, after, mode, read_fault_records(run_dir))
    check_expectations(result, item, mode)
    result.update(
        {
            **identity,
            "run_id": summary.get("run_id"),
            "git_commit": summary.get("git_commit"),
            "run_dir": str(run_dir.relative_to(output)),
        }
    )
    return result


def csv_row(result: dict[str, Any], fields: list[str]) -> dict[str, Any]:
    row = {field: result.get(field) for field in fields}
    row["warning_count"] = len(result.get("warnings", []))
    row["outcomes"] = json.dumps(result.get("outcomes", {}), sort_keys=True)
    return row


AGGREGATED = (
    "throughput_success_per_second",
    "acceptance_rate",
    "business_success_rate",
    "latency_seconds_avg",
    "outage_seconds_avg",
    "time_to_healthy_seconds_avg",
    "blocking_seconds_avg",
    "retries",
    "compensations",
)


def spread(values: list[float]) -> dict[str, float | int | None]:
    """Mean, min, max and sample standard deviation of the measured trials."""
    if not values:
        return {"n": 0, "mean": None, "min": None, "max": None, "stdev": None}
    return {
        "n": len(values),
        "mean": round(statistics.fmean(values), 6),
        "min": round(min(values), 6),
        "max": round(max(values), 6),
        "stdev": round(statistics.stdev(values), 6) if len(values) > 1 else None,
    }


def aggregate(results: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Variation across the trials of each (configuration, mode) cell.

    Unmeasured trials (None) are left out of a metric's statistics, and ``n``
    says how many trials contributed, so a cell is never silently averaged over
    fewer trials than it reports.
    """
    cells: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for result in results:
        cells.setdefault((result["configuration"], result["mode"]), []).append(result)
    rows = []
    for (configuration, mode), trials in cells.items():
        rows.append(
            {
                "configuration": configuration,
                "mode": mode,
                "trials": len(trials),
                "valid_trials": sum(1 for t in trials if t["valid"] and t["exit_code"] == 0),
                **{
                    name: spread([t[name] for t in trials if t.get(name) is not None])
                    for name in AGGREGATED
                },
            }
        )
    return rows


def git_state() -> dict[str, Any]:
    def git(*args: str) -> str | None:
        done = subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)
        return done.stdout.strip() if done.returncode == 0 else None

    status = git("status", "--porcelain")
    return {
        "commit": git("rev-parse", "HEAD"),
        "branch": git("rev-parse", "--abbrev-ref", "HEAD"),
        "uncommitted_changes": bool(status) if status is not None else None,
    }


def label(config: dict[str, Any]) -> str:
    return (
        f"Preliminary: {config.get('users', 5)} users, {config.get('run_time', '30s')} runs, "
        f"{config['trials']} trials per cell, one machine. Not a capacity or latency benchmark."
    )


def build_manifest(
    results: list[dict[str, Any]],
    config: dict[str, Any],
    config_path: Path,
    artifacts_url: str | None,
) -> dict[str, Any]:
    """Tie every result row to its run, source revision, settings and raw artifacts."""
    config_bytes = config_path.read_bytes()
    return {
        "label": label(config),
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "source": git_state(),
        "matrix": {
            "file": config_path.name,
            "sha256": hashlib.sha256(config_bytes).hexdigest(),
            "settings": {k: v for k, v in config.items() if k != "configurations"},
            # A run limited with --only covers part of the matrix; say which part.
            "configurations_run": sorted({r["configuration"] for r in results}),
            "partial": {r["configuration"] for r in results}
            != {item["name"] for item in config["configurations"]},
        },
        # Raw run directories are large and not committed. Upload them (for
        # example as a release asset or workflow artifact) and pass the link with
        # --artifacts-url so this manifest points at them.
        "artifacts_url": artifacts_url,
        "trials": [
            {
                "configuration": r["configuration"],
                "mode": r["mode"],
                "trial": r["trial"],
                "run_id": r.get("run_id"),
                "git_commit": r.get("git_commit"),
                "run_dir": r.get("run_dir"),
                "command": r["command"],
                "exit_code": r["exit_code"],
                "valid": r["valid"],
            }
            for r in results
        ],
    }


CSV_FIELDS = [
    "configuration",
    "mode",
    "trial",
    "run_id",
    "valid",
    "attempted",
    "accepted",
    "terminal",
    "successful",
    "offered_per_second",
    "throughput_success_per_second",
    "acceptance_rate",
    "business_success_rate",
    "window_basis",
    "stock_limit",
    "stock_limit_reached",
    "latency_seconds_avg",
    "latency_status",
    "outage_seconds_avg",
    "time_to_healthy_seconds_avg",
    "recovery_status",
    "blocking_seconds_avg",
    "blocking_status",
    "retries",
    "retries_status",
    "compensations",
    "compensations_status",
    "load_seconds",
    "settle_seconds",
    "window_seconds",
    "outcomes",
    "warning_count",
    "exit_code",
    "run_dir",
]


def write_outputs(
    root: Path,
    results: list[dict[str, Any]],
    config: dict[str, Any],
    config_path: Path,
    artifacts_url: str | None = None,
) -> None:
    clean = [
        {key: value for key, value in result.items() if key != "_fault_records"}
        for result in results
    ]
    (root / "results.json").write_text(json.dumps(clean, indent=2))
    with (root / "results.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=CSV_FIELDS)
        writer.writeheader()
        writer.writerows(csv_row(result, CSV_FIELDS) for result in results)
    invalid = [result for result in results if not result["valid"] or result["exit_code"] != 0]
    (root / "summary.json").write_text(
        json.dumps(
            {
                "label": label(config),
                "trials": len(results),
                "valid": not invalid,
                "invalid_trials": [
                    {key: r.get(key) for key in ("configuration", "mode", "trial", "problems")}
                    for r in invalid
                ],
                "cells": aggregate(results),
            },
            indent=2,
        )
    )
    manifest = build_manifest(results, config, config_path, artifacts_url)
    (root / "manifest.json").write_text(json.dumps(manifest, indent=2))


SAFE_ENVIRONMENTS = {"local", "test"}


def require_safe_environment() -> None:
    """Every trial resets the databases, so refuse to start outside local or test."""
    environment = os.environ.get("LEDGERMESH_ENV", "")
    if environment not in SAFE_ENVIRONMENTS:
        raise SystemExit(
            "each trial resets the databases: set LEDGERMESH_ENV=local (or test) to confirm "
            f"this is a throwaway environment (currently {environment!r})"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument(
        "--artifacts-url",
        help="durable link to the uploaded raw run directories, recorded in manifest.json",
    )
    parser.add_argument(
        "--only",
        action="append",
        default=[],
        metavar="CONFIGURATION",
        help="run only this configuration (repeatable), for example to re-run one cell",
    )
    args = parser.parse_args()
    require_safe_environment()
    config = load_config(args.config)
    known = {item["name"] for item in config["configurations"]}
    if unknown := sorted(set(args.only) - known):
        parser.error(f"unknown configuration(s): {', '.join(unknown)}")
    root = args.out / datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    root.mkdir(parents=True, exist_ok=False)
    results: list[dict[str, Any]] = []
    for item in configurations(config):
        if args.only and item.name not in args.only:
            continue
        for mode in item.modes:
            for trial in range(1, config["trials"] + 1):
                print(f"\n=== {item.name} / {mode} / trial {trial} ===", flush=True)
                results.append(run_trial(mode, item, trial, config, root))
    write_outputs(root, results, config, args.config, args.artifacts_url)
    print(f"\nSaved LM-036 results to {root}")
    return 0 if all(result["valid"] and result["exit_code"] == 0 for result in results) else 2


if __name__ == "__main__":
    raise SystemExit(main())
