"""Generate the LM-037 evidence report from committed LM-036 results."""

from __future__ import annotations

import argparse
import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

METRICS = (
    "acceptance_rate",
    "business_success_rate",
    "throughput_success_per_second",
    "latency_seconds_avg",
    "outage_seconds_avg",
    "time_to_healthy_seconds_avg",
    "blocking_seconds_avg",
    "retries",
    "compensations",
)


def load_results(path: Path) -> list[dict[str, Any]]:
    rows = json.loads(path.read_text())
    if not isinstance(rows, list) or not rows:
        raise ValueError("results.json must contain a non-empty list")
    return rows


def _numbers(rows: list[dict[str, Any]], metric: str) -> list[float]:
    return [float(row[metric]) for row in rows if isinstance(row.get(metric), (int, float))]


def summarize(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[(row["configuration"], row["mode"])].append(row)

    output: list[dict[str, Any]] = []
    for (configuration, mode), cell_rows in grouped.items():
        item: dict[str, Any] = {
            "configuration": configuration,
            "mode": mode,
            "trials": len(cell_rows),
            "valid_trials": sum(bool(row.get("valid")) for row in cell_rows),
        }
        for metric in METRICS:
            values = _numbers(cell_rows, metric)
            item[f"{metric}_n"] = len(values)
            item[f"{metric}_mean"] = round(statistics.fmean(values), 6) if values else None
            item[f"{metric}_min"] = round(min(values), 6) if values else None
            item[f"{metric}_max"] = round(max(values), 6) if values else None
            item[f"{metric}_stdev"] = (
                round(statistics.stdev(values), 6) if len(values) > 1 else 0.0 if values else None
            )
        output.append(item)
    return output


def _fmt(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:.3f}"
    return str(value)


def render_markdown(
    rows: list[dict[str, Any]], summary: dict[str, Any], manifest: dict[str, Any]
) -> str:
    cells = summarize(rows)
    lines = [
        "# LM-037: 2PC versus Saga trade-off analysis",
        "",
        f"> {summary.get('label', 'Preliminary LM-036 results.')}",
        "",
        "## Evidence and scope",
        "",
        (
            f"- Trials analyzed: **{len(rows)}**; "
            f"valid trials: **{sum(bool(r.get('valid')) for r in rows)}**."
        ),
        (
            "- Correctness and availability are reported separately: acceptance rate is "
            "request acceptance; business success rate is terminal business success among "
            "accepted requests."
        ),
        (
            "- Results are grouped only by identical configuration and protocol, with "
            "mean/min/max and sample spread across trials."
        ),
        (
            "- These are controlled, preliminary single-host experiments, not capacity or "
            "production latency benchmarks."
        ),
        f"- Raw artifacts: {manifest.get('artifacts_url', 'not supplied')}",
        "",
        "## Comparison table",
        "",
        (
            "| Configuration | Mode | Acceptance | Business success | Throughput/s | Latency s | "
            "Outage s | Healthy s | Blocking s | Retries | Compensations |"
        ),
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for cell in cells:
        lines.append(
            (
                "| {configuration} | {mode} | {acceptance_rate_mean} | "
                "{business_success_rate_mean} | {throughput_success_per_second_mean} | "
                "{latency_seconds_avg_mean} | {outage_seconds_avg_mean} | "
                "{time_to_healthy_seconds_avg_mean} | {blocking_seconds_avg_mean} | "
                "{retries_mean} | {compensations_mean} |"
            ).format(
                configuration=cell["configuration"],
                mode=cell["mode"],
                acceptance_rate_mean=_fmt(cell["acceptance_rate_mean"]),
                business_success_rate_mean=_fmt(cell["business_success_rate_mean"]),
                throughput_success_per_second_mean=_fmt(cell["throughput_success_per_second_mean"]),
                latency_seconds_avg_mean=_fmt(cell["latency_seconds_avg_mean"]),
                outage_seconds_avg_mean=_fmt(cell["outage_seconds_avg_mean"]),
                time_to_healthy_seconds_avg_mean=_fmt(cell["time_to_healthy_seconds_avg_mean"]),
                blocking_seconds_avg_mean=_fmt(cell["blocking_seconds_avg_mean"]),
                retries_mean=_fmt(cell["retries_mean"]),
                compensations_mean=_fmt(cell["compensations_mean"]),
            )
        )

    lines += [
        "",
        "## Findings",
        "",
        (
            "1. **Baseline:** both protocols accepted and completed the baseline workload. "
            "The measured baseline throughput and latency should be read together; Saga "
            "includes asynchronous worker completion, while 2PC exposes prepared-lock blocking."
        ),
        (
            "2. **Participant outages:** compare acceptance and business success separately. "
            "A high acceptance rate does not imply that every accepted redemption completed "
            "successfully during a dependency outage."
        ),
        (
            "3. **Coordinator/Kafka faults:** use outage and time-to-healthy columns for "
            "recovery discussion. The latter excludes the injected outage and restart command, "
            "so it is not a complete recovery duration."
        ),
        (
            "4. **Contention:** balance-race and last-unit-race deliberately exhaust shared "
            "resources. Very low business-success rates are expected and should not be "
            "interpreted as protocol failure when invariants remain zero and all accepted "
            "work reaches a terminal state."
        ),
        (
            "5. **Saga compensation:** last-unit-race is the clearest compensation case. "
            "Compensation counts are evidence of rollback work, not successful business outcomes."
        ),
        "",
        "## Recommendations",
        "",
        (
            "- Prefer **2PC** when a durable all-or-nothing decision and explicit participant "
            "blocking are more important than asynchronous completion latency."
        ),
        (
            "- Prefer **Saga** when participants may be unavailable and eventual "
            "completion/compensation is acceptable; budget for worker lag and compensation backlog."
        ),
        (
            "- For either protocol, use the measured acceptance rate, business success rate, "
            "invariant result, and recovery columns together. No single throughput number is "
            "sufficient to choose a protocol."
        ),
        "",
        "## Limitations and unexpected results",
        "",
        (
            "- Five virtual users, 30-second load windows, one Docker host, seeded data, and "
            "three trials per cell do not establish production capacity."
        ),
        (
            "- A dash means the metric was not applicable or had no observations; it is not a "
            "zero. See the LM-036 README for status semantics."
        ),
        (
            "- Counter resets, missing endpoints, and fault-induced collection gaps limit direct "
            "comparisons for some retry/recovery metrics."
        ),
        (
            "- The seeded reward stock caps successful redemptions; contention results therefore "
            "measure resource exhaustion and correctness under competition, not unlimited "
            "throughput."
        ),
        "",
        "## Reproduction",
        "",
        "```bash",
        "LEDGERMESH_ENV=local uv run python -m tests.experiments.analyze_results \\",
        "  --results docs/experiments/lm036/results.json \\",
        "  --summary docs/experiments/lm036/summary.json \\",
        "  --manifest docs/experiments/lm036/manifest.json \\",
        "  --out docs/experiments/lm037",
        "```",
        "",
    ]
    return "\n".join(lines)


def write_outputs(results: Path, summary: Path, manifest: Path, out: Path) -> None:
    rows = load_results(results)
    summary_data = json.loads(summary.read_text())
    manifest_data = json.loads(manifest.read_text())
    out.mkdir(parents=True, exist_ok=True)
    cells = summarize(rows)
    (out / "analysis.json").write_text(json.dumps(cells, indent=2) + "\n")
    with (out / "analysis.csv").open("w", newline="") as stream:
        fields = list(cells[0]) if cells else []
        writer = csv.DictWriter(stream, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(cells)
    (out / "analysis.md").write_text(render_markdown(rows, summary_data, manifest_data))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--results", type=Path, required=True)
    parser.add_argument("--summary", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    write_outputs(args.results, args.summary, args.manifest, args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
