"""Generate LM-037 analysis, comparability metadata, and charts."""

from __future__ import annotations

import argparse
import csv
import html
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
REQUIRED_TRIALS = 3


def load_results(path: Path) -> list[dict[str, Any]]:
    rows = json.loads(path.read_text())
    if not isinstance(rows, list) or not rows:
        raise ValueError("results.json must contain a non-empty list")
    return rows


def _numbers(rows: list[dict[str, Any]], metric: str) -> list[float]:
    return [float(row[metric]) for row in rows if isinstance(row.get(metric), (int, float))]


def _option(command: list[str], name: str, default: str = "") -> str:
    try:
        return str(command[command.index(name) + 1])
    except (ValueError, IndexError):
        return default


def workload_metadata(row: dict[str, Any]) -> dict[str, Any]:
    command = [str(value) for value in row.get("command", [])]
    return {
        "users": _option(command, "--users"),
        "run_time": _option(command, "--run-time"),
        "think_time": _option(command, "--think-time"),
        "settle_timeout": _option(command, "--settle-timeout"),
        "faults": sorted(str(value) for value in row.get("faults", [])),
        "seed_reset": "--no-reset" not in command,
        "application_commit": row.get("git_commit", ""),
    }


def _signature(metadata: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(
        tuple(metadata["faults"]) if key == "faults" else metadata[key]
        for key in (
            "users",
            "run_time",
            "think_time",
            "settle_timeout",
            "faults",
            "seed_reset",
            "application_commit",
        )
    )


def _valid_rows(
    rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    valid = [row for row in rows if bool(row.get("valid"))]
    excluded = [
        {
            "configuration": row.get("configuration"),
            "mode": row.get("mode"),
            "trial": row.get("trial"),
            "run_id": row.get("run_id"),
            "problems": row.get("problems", []),
        }
        for row in rows
        if not bool(row.get("valid"))
    ]
    return valid, excluded


def _correctness(row: dict[str, Any]) -> tuple[bool, int, int, int]:
    violations = row.get("invariant_violations") or []
    unresolved = row.get("unresolved") or {}
    problems = row.get("problems") or []
    conflicts = sum("conflict" in str(problem).lower() for problem in problems)
    non_terminal = len(unresolved) if isinstance(unresolved, dict) else int(bool(unresolved))
    passed = not violations and not conflicts and not non_terminal
    return passed, len(violations), conflicts, non_terminal


def summarize(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    valid_rows, excluded = _valid_rows(rows)
    valid_ids = {id(row) for row in valid_rows}
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    all_grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        key = (row["configuration"], row["mode"])
        all_grouped[key].append(row)
        if id(row) in valid_ids:
            grouped[key].append(row)

    output: list[dict[str, Any]] = []
    for configuration, mode in sorted(all_grouped):
        cell_rows = grouped[(configuration, mode)]
        metadata = [workload_metadata(row) for row in cell_rows]
        signatures = {_signature(item) for item in metadata}
        item: dict[str, Any] = {
            "configuration": configuration,
            "mode": mode,
            "trials": len(all_grouped[(configuration, mode)]),
            "valid_trials": len(cell_rows),
            "excluded_trials": [
                value
                for value in excluded
                if value["configuration"] == configuration and value["mode"] == mode
            ],
            "workload": metadata[0] if metadata else None,
            "workload_consistent": len(signatures) <= 1,
            "comparable": bool(cell_rows)
            and len(cell_rows) >= REQUIRED_TRIALS
            and len(signatures) <= 1,
        }
        correctness = [_correctness(row) for row in all_grouped[(configuration, mode)]]
        item["attempted_trials"] = len(all_grouped[(configuration, mode)])
        item["correctness_trials"] = len(correctness)
        item["correctness_pass_rate"] = (
            round(sum(value[0] for value in correctness) / len(correctness), 6)
            if correctness
            else None
        )
        item["invalid_correctness_trials"] = sum(not value[0] for value in correctness)
        item["invariant_violations"] = sum(value[1] for value in correctness)
        item["conflicting_terminal_outcomes"] = sum(value[2] for value in correctness)
        item["non_terminal_transactions"] = sum(value[3] for value in correctness)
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
    by_configuration: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    for item in output:
        by_configuration[item["configuration"]][item["mode"]] = item
    for item in output:
        peers = by_configuration[item["configuration"]]
        two_pc = peers.get("two_phase_commit")
        saga = peers.get("saga")
        if not two_pc or not saga:
            item["protocol_comparison"] = "not_available"
        elif item["configuration"] in {"balance-race", "last-unit-race"}:
            item["protocol_comparison"] = "not_comparable_offered_load"
        else:
            item["protocol_comparison"] = (
                "comparable"
                if two_pc.get("comparable")
                and saga.get("comparable")
                and _signature(two_pc["workload"]) == _signature(saga["workload"])
                else "not_comparable_workload"
            )
    return output


def _fmt(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:.3f}"
    return str(value)


def _bar_chart(
    title: str,
    ylabel: str,
    series: list[tuple[str, float | None, float | None, float | None]],
) -> str:
    width, height, left, bottom = 900, 440, 90, 330
    values = [value for _, value, _, _ in series if value is not None]
    maximum = max(values, default=1.0) or 1.0
    plot_height = 250
    step = max(1, (width - left - 30) // max(1, len(series)))
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" '
        f'height="{height}" viewBox="0 0 {width} {height}">',
        "<style>text{font-family:sans-serif;font-size:12px}.axis{stroke:#333}"
        ".bar{fill:#4472c4}.missing{fill:#bbb}</style>",
        f'<text x="{width // 2}" y="25" text-anchor="middle" '
        f'font-size="18">{html.escape(title)}</text>',
        f'<text x="18" y="{bottom - plot_height // 2}" transform="rotate(-90 18 '
        f'{bottom - plot_height // 2})" text-anchor="middle">{html.escape(ylabel)}</text>',
        f'<line class="axis" x1="{left}" y1="{bottom}" x2="{width - 20}" y2="{bottom}"/>',
        f'<line class="axis" x1="{left}" y1="{bottom - plot_height}" x2="{left}" y2="{bottom}"/>',
    ]
    for index, (label, value, low, high) in enumerate(series):
        x = left + index * step + step // 4
        bar_width = max(20, step // 2)
        if value is None:
            parts.append(
                f'<rect class="missing" x="{x}" y="{bottom - 4}" width="{bar_width}" height="4"/>'
            )
            shown = "N/A"
        else:
            bar_height = value / maximum * plot_height
            y = bottom - bar_height
            parts.append(
                f'<rect class="bar" x="{x}" y="{y:.1f}" width="{bar_width}" '
                f'height="{bar_height:.1f}"/>'
            )
            shown = f"{value:.3g}"
            if low is not None and high is not None:
                low_y = bottom - (low / maximum * plot_height)
                high_y = bottom - (high / maximum * plot_height)
                center = x + bar_width // 2
                parts.extend(
                    [
                        f'<line x1="{center}" y1="{high_y:.1f}" x2="{center}" '
                        f'y2="{low_y:.1f}" stroke="#111"/>',
                        f'<line x1="{x + 8}" y1="{high_y:.1f}" '
                        f'x2="{x + bar_width - 8}" y2="{high_y:.1f}" stroke="#111"/>',
                        f'<line x1="{x + 8}" y1="{low_y:.1f}" '
                        f'x2="{x + bar_width - 8}" y2="{low_y:.1f}" stroke="#111"/>',
                    ]
                )
        parts.extend(
            [
                f'<text x="{x + bar_width // 2}" y="{bottom + 18}" '
                f'text-anchor="middle">{html.escape(label)}</text>',
                f'<text x="{x + bar_width // 2}" y="{bottom - 8}" '
                f'text-anchor="middle">{shown}</text>',
            ]
        )
    parts.append(
        '<text x="90" y="410">Means for valid trials; whiskers show min/max; '
        "gray means unavailable, not zero.</text>"
    )
    parts.append("</svg>")
    return "\n".join(parts)


def write_charts(cells: list[dict[str, Any]], out: Path) -> list[str]:
    lookup = {(cell["configuration"], cell["mode"]): cell for cell in cells}

    def value(
        configuration: str, mode: str, metric: str
    ) -> tuple[float | None, float | None, float | None]:
        cell = lookup.get((configuration, mode), {})
        return (
            cell.get(f"{metric}_mean"),
            cell.get(f"{metric}_min"),
            cell.get(f"{metric}_max"),
        )

    charts: dict[str, str] = {}
    charts["baseline-throughput-latency.svg"] = _bar_chart(
        "Baseline throughput (successes/s)",
        "successes/s",
        [
            (label, *value("baseline", mode, "throughput_success_per_second"))
            for label, mode in (("2PC", "two_phase_commit"), ("Saga", "saga"))
        ],
    )
    charts["baseline-latency.svg"] = _bar_chart(
        "Baseline latency",
        "seconds",
        [
            (label, *value("baseline", mode, "latency_seconds_avg"))
            for label, mode in (("2PC", "two_phase_commit"), ("Saga", "saga"))
        ],
    )
    charts["availability-by-fault.svg"] = _bar_chart(
        "Availability: acceptance rate",
        "rate",
        [
            (
                f"{configuration}/{mode}",
                *value(configuration, mode, "acceptance_rate"),
            )
            for configuration in (
                "coordinator-kill",
                "wallet-pause",
                "catalog-stop",
                "kafka-kill",
            )
            for mode in (
                ("two_phase_commit", "saga")
                if (configuration, "two_phase_commit") in lookup
                else ("saga",)
            )
        ],
    )
    charts["recovery.svg"] = _bar_chart(
        "Recovery: outage duration",
        "seconds",
        [
            (
                f"{configuration}/{mode}",
                *value(configuration, mode, "outage_seconds_avg"),
            )
            for configuration in (
                "coordinator-kill",
                "wallet-pause",
                "catalog-stop",
                "kafka-kill",
            )
            for mode in (
                ("two_phase_commit", "saga")
                if (configuration, "two_phase_commit") in lookup
                else ("saga",)
            )
        ],
    )
    charts["recovery-time-to-healthy.svg"] = _bar_chart(
        "Recovery: time to healthy",
        "seconds",
        [
            (
                f"{configuration}/{mode}",
                *value(configuration, mode, "time_to_healthy_seconds_avg"),
            )
            for configuration in (
                "coordinator-kill",
                "wallet-pause",
                "catalog-stop",
                "kafka-kill",
            )
            for mode in (
                ("two_phase_commit", "saga")
                if (configuration, "two_phase_commit") in lookup
                else ("saga",)
            )
        ],
    )
    charts["contention.svg"] = _bar_chart(
        "Contention: successful throughput",
        "successes/s",
        [
            (
                f"{configuration}/{mode}",
                *value(configuration, mode, "throughput_success_per_second"),
            )
            for configuration in ("balance-race", "last-unit-race")
            for mode in ("two_phase_commit", "saga")
        ],
    )
    charts["blocking-seconds.svg"] = _bar_chart(
        "2PC prepared-lock blocking",
        "seconds",
        [
            ("2PC", *value("last-unit-race", "two_phase_commit", "blocking_seconds_avg")),
            ("baseline", *value("baseline", "two_phase_commit", "blocking_seconds_avg")),
        ],
    )
    charts["compensation-actions.svg"] = _bar_chart(
        "Saga compensation actions",
        "actions",
        [
            ("last-unit", *value("last-unit-race", "saga", "compensations")),
            ("baseline", *value("baseline", "saga", "compensations")),
        ],
    )
    charts["correctness.svg"] = _bar_chart(
        "Correctness pass rate",
        "rate",
        [
            (
                f"{configuration}/{mode}",
                cell.get("correctness_pass_rate"),
                cell.get("correctness_pass_rate"),
                cell.get("correctness_pass_rate"),
            )
            for (configuration, mode), cell in lookup.items()
        ],
    )
    (out / "blocking-compensation.svg").unlink(missing_ok=True)
    for name, content in charts.items():
        (out / name).write_text(content + "\n")
    return list(charts)


def _conclusion(
    cells: dict[tuple[str, str], dict[str, Any]], configuration: str, metric: str
) -> str:
    left = cells.get((configuration, "two_phase_commit"), {}).get(f"{metric}_mean")
    right = cells.get((configuration, "saga"), {}).get(f"{metric}_mean")
    return f"{configuration} {metric}: 2PC={_fmt(left)}, Saga={_fmt(right)}."


def render_markdown(
    rows: list[dict[str, Any]],
    summary: dict[str, Any],
    manifest: dict[str, Any],
    cells: list[dict[str, Any]],
    charts: list[str],
) -> str:
    valid_rows, excluded = _valid_rows(rows)
    lookup = {(cell["configuration"], cell["mode"]): cell for cell in cells}
    lines = [
        "# LM-037: 2PC versus Saga trade-off analysis",
        "",
        f"> {summary.get('label', 'Preliminary LM-036 results.')}",
        "",
        "## Evidence, terminology, and comparability",
        "",
        (
            f"- Trials analyzed: **{len(rows)}**; valid trials used: **{len(valid_rows)}**; "
            f"excluded: **{len(excluded)}**."
        ),
        (
            "- Acceptance rate = API requests accepted. Business-success rate = successful "
            "terminal outcomes among accepted requests."
        ),
        (
            "- Correctness = invariant checks plus no conflicting terminal outcomes. "
            "Availability = acceptance/reachability and recovery behavior."
        ),
        (
            "- Correctness uses every attempted trial as its denominator, including invalid "
            "trials; performance metrics use valid trials only."
        ),
        (
            "- Each cell records users, duration, think time, settle timeout, fault, reset "
            "setting, and application commit in analysis.json."
        ),
        (
            "- A cell is comparable only with at least three valid trials and a consistent "
            "workload signature."
        ),
        (
            "- Saga API-fault cells do not establish resilience to Saga-worker failure; "
            "workers were not the fault target."
        ),
        f"- Raw artifacts: {manifest.get('artifacts_url', 'not supplied')}",
        "",
        "## Charts",
        "",
    ]
    for chart in charts:
        title = chart.removesuffix(".svg").replace("-", " ").title()
        lines.extend([f"### {title}", "", f"![{chart}]({chart})", ""])
    lines += [
        "## Comparison table",
        "",
        (
            "| Configuration | Mode | Attempted | Valid performance n | "
            "Protocol comparison | Correctness n | Invalid correctness | Correctness | "
            "Invariants | Conflicts | Non-terminal | Acceptance | "
            "Business success | Throughput/s | Latency s | Outage s | Healthy s | "
            "Blocking s | Retries | Compensations |"
        ),
        (
            "|---|---|---:|---:|:---|---:|---:|---:|---:|---:|---:|---:|"
            "---:|---:|---:|---:|---:|---:|---:|"
        ),
    ]
    for cell in cells:
        lines.append(
            "| {configuration} | {mode} | {attempted_trials} | {valid_trials} | "
            "{protocol_comparison} | "
            "{correctness_trials} | {invalid_correctness_trials} | "
            "{correctness_pass_rate} | {invariant_violations} | "
            "{conflicting_terminal_outcomes} | {non_terminal_transactions} | "
            "{acceptance_rate_mean} | {business_success_rate_mean} | "
            "{throughput_success_per_second_mean} | {latency_seconds_avg_mean} | "
            "{outage_seconds_avg_mean} | {time_to_healthy_seconds_avg_mean} | "
            "{blocking_seconds_avg_mean} | {retries_mean} | {compensations_mean} |".format(
                configuration=cell["configuration"],
                mode=cell["mode"],
                attempted_trials=cell["attempted_trials"],
                valid_trials=cell["valid_trials"],
                protocol_comparison=cell["protocol_comparison"],
                correctness_trials=cell["correctness_trials"],
                invalid_correctness_trials=cell["invalid_correctness_trials"],
                correctness_pass_rate=_fmt(cell["correctness_pass_rate"]),
                invariant_violations=cell["invariant_violations"],
                conflicting_terminal_outcomes=cell["conflicting_terminal_outcomes"],
                non_terminal_transactions=cell["non_terminal_transactions"],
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
        "## Measured conclusions",
        "",
        (
            f"- {_conclusion(lookup, 'baseline', 'latency_seconds_avg')} 2PC has explicit "
            "blocking; Saga latency includes asynchronous workers."
        ),
        (
            f"- {_conclusion(lookup, 'kafka-kill', 'latency_seconds_avg')} The Kafka "
            "interruption increased Saga latency relative to baseline; recovery columns "
            "must also be considered."
        ),
        (
            f"- {_conclusion(lookup, 'catalog-stop', 'business_success_rate')} Saga was "
            "exposed to an API fault, not a worker fault, so this does not prove worker resilience."
        ),
        (
            f"- {_conclusion(lookup, 'last-unit-race', 'compensations')} Compensation is "
            "rollback work; low contention success is expected because balance/stock is "
            "intentionally exhausted."
        ),
        (
            "- Balance-race and last-unit-race are not apples-to-apples latency comparisons "
            "because Saga's asynchronous 202 path generated a different offered load."
        ),
        "",
        "## Recommendations",
        "",
        (
            "- Prefer 2PC when durable all-or-nothing decisions and explicit participant "
            "blocking matter more than asynchronous completion latency."
        ),
        (
            "- Prefer Saga for eventual completion/compensation only in the API-outage "
            "conditions measured here; this evidence does not prove Saga-worker failure resilience."
        ),
        (
            "- For contention, choose based on correctness and rejection/compensation "
            "semantics, not direct throughput or latency."
        ),
        "",
        "## Exclusions and limitations",
        "",
        (
            "- Invalid trials are excluded from all means, spreads, charts, and recommendations. "
            "Their IDs and reasons are preserved in analysis.json."
        ),
        f"- Cells with fewer than {REQUIRED_TRIALS} valid trials are marked comparable=false.",
        "- A dash means unavailable/not applicable/no observation, not zero.",
        (
            "- Five users, 30-second windows, one Docker host, seeded data, and three trials "
            "per cell do not establish production capacity."
        ),
        (
            "- Retry observations are zero or unavailable for several fault cells even when "
            "faults were injected; this is a telemetry limitation, not evidence that no "
            "retries occurred."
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
    charts = write_charts(cells, out)
    (out / "analysis.md").write_text(
        render_markdown(rows, summary_data, manifest_data, cells, charts)
    )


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
