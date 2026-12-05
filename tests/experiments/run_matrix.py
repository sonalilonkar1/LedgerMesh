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
import json
import os
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tests.experiments import prometheus
from tests.load.run import saga_worker_ports

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = Path(__file__).with_name("matrix.json")
DEFAULT_OUTPUT = ROOT / "artifacts" / "experiments"

SERVICE_PORTS = {
    "coordinator": 8000,
    "wallet": 8001,
    "catalog": 8002,
    "audit-ledger": 8003,
}


@dataclass(frozen=True)
class Configuration:
    name: str
    faults: tuple[str, ...]
    modes: tuple[str, ...]


def load_config(path: Path) -> dict[str, Any]:
    with path.open() as stream:
        config = json.load(stream)
    trials = config.get("trials")
    if not isinstance(trials, int) or trials < 3:
        raise ValueError("trials must be an integer >= 3")
    for item in config.get("configurations", []):
        if not item.get("name") or not item.get("modes"):
            raise ValueError("every configuration needs a name and at least one mode")
        unknown = set(item["modes"]) - {"two_phase_commit", "saga"}
        if unknown:
            raise ValueError(f"unknown modes: {sorted(unknown)}")
    return config


def configurations(config: dict[str, Any]) -> list[Configuration]:
    return [
        Configuration(
            name=item["name"],
            faults=tuple(item.get("faults", [])),
            modes=tuple(item["modes"]),
        )
        for item in config["configurations"]
    ]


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


def parse_duration(summary: dict[str, Any]) -> float:
    try:
        started = datetime.fromisoformat(summary["started_at"])
        finished = datetime.fromisoformat(summary["finished_at"])
        return max(0.001, (finished - started).total_seconds())
    except (KeyError, TypeError, ValueError):
        return 0.001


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
) -> dict[str, Any]:
    duration = parse_duration(summary)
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
        "throughput_success_per_second": round(successful / duration, 6),
        "availability": round(accepted / attempted, 6) if attempted else 0.0,
        "latency_seconds_avg": latency.value,
        "latency_status": latency.status,
        "recovery_seconds_avg": None,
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
        "duration_seconds": round(duration, 6),
        "_fault_records": [],
    }


def read_fault_records(run_dir: Path, result: dict[str, Any]) -> None:
    path = run_dir / "faults.jsonl"
    if not path.exists():
        return
    records = [json.loads(line) for line in path.read_text().splitlines() if line]
    result["_fault_records"] = records
    recoveries = [
        record["healthy_after_seconds"]
        for record in records
        if record.get("healthy_after_seconds") is not None
    ]
    if recoveries:
        result["recovery_seconds_avg"] = round(sum(recoveries) / len(recoveries), 6)


def run_trial(
    mode: str, item: Configuration, trial: int, config: dict[str, Any], output: Path
) -> dict[str, Any]:
    trial_root = output / item.name / mode / f"trial-{trial:02d}"
    trial_root.mkdir(parents=True, exist_ok=True)
    before = take_snapshot(mode)
    command = [
        sys.executable,
        "-m",
        "tests.load.run",
        "--mode",
        mode,
        "--users",
        str(config.get("users", 5)),
        "--run-time",
        config.get("run_time", "30s"),
        "--settle-timeout",
        config.get("settle_timeout", "60s"),
        "--think-time",
        config.get("think_time", "1-2"),
        "--out",
        str(trial_root),
    ]
    for fault in item.faults:
        command.extend(("--fault", fault))
    completed = subprocess.run(
        command,
        cwd=ROOT,
        env={**os.environ, "LEDGERMESH_ENV": "local"},
        check=False,
    )
    run_files = sorted(trial_root.glob("*/run.json"))
    if not run_files:
        raise RuntimeError(f"LM-035 did not produce run.json for {item.name}/{mode}/trial-{trial}")
    run_dir = run_files[-1].parent
    summary = json.loads(run_files[-1].read_text())
    after = take_snapshot(mode)
    result = summarize(summary, before, after, mode)
    read_fault_records(run_dir, result)
    result.update(
        {
            "configuration": item.name,
            "mode": mode,
            "trial": trial,
            "run_dir": str(run_dir),
            "exit_code": completed.returncode,
        }
    )
    return result


def write_outputs(root: Path, results: list[dict[str, Any]]) -> None:
    clean = [
        {key: value for key, value in result.items() if key != "_fault_records"}
        for result in results
    ]
    (root / "results.json").write_text(json.dumps(clean, indent=2))
    fields = [
        "configuration",
        "mode",
        "trial",
        "valid",
        "attempted",
        "accepted",
        "terminal",
        "successful",
        "throughput_success_per_second",
        "availability",
        "latency_seconds_avg",
        "latency_status",
        "recovery_seconds_avg",
        "blocking_seconds_avg",
        "blocking_status",
        "retries",
        "retries_status",
        "compensations",
        "compensations_status",
        "duration_seconds",
        "exit_code",
        "run_dir",
    ]
    with (root / "results.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows({field: result.get(field) for field in fields} for result in results)
    invalid = [result for result in results if not result["valid"] or result["exit_code"] != 0]
    (root / "summary.json").write_text(
        json.dumps(
            {"trials": len(results), "valid": not invalid, "invalid_trials": invalid},
            indent=2,
        )
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    config = load_config(args.config)
    root = args.out / datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    root.mkdir(parents=True, exist_ok=False)
    results: list[dict[str, Any]] = []
    for item in configurations(config):
        for mode in item.modes:
            for trial in range(1, config["trials"] + 1):
                print(f"\n=== {item.name} / {mode} / trial {trial} ===", flush=True)
                results.append(run_trial(mode, item, trial, config, root))
    write_outputs(root, results)
    print(f"\nSaved LM-036 results to {root}")
    return 0 if all(result["valid"] and result["exit_code"] == 0 for result in results) else 2


if __name__ == "__main__":
    raise SystemExit(main())
