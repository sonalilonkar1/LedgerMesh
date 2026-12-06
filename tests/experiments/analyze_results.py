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

from tests.load.run import SCENARIOS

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
    "offered_per_second",
    "settle_seconds",
)
REQUIRED_TRIALS = 3
MODES = (("2PC", "two_phase_commit"), ("Saga", "saga"))
CONTENTION = tuple(SCENARIOS)
# Faults on these services take a participant away in 2PC, but only the HTTP API in
# Saga, whose workers run on the host and are never faulted.
API_SERVICES = {"coordinator", "wallet", "catalog"}
FAULT_CONFIGURATIONS = ("coordinator-kill", "wallet-pause", "catalog-stop", "kafka-kill")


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
    scenario = _option(command, "--scenario")
    preset = SCENARIOS.get(scenario, {})
    return {
        "scenario": scenario,
        "users": _option(command, "--users", str(preset.get("users", ""))),
        "run_time": _option(command, "--run-time"),
        "think_time": _option(command, "--think-time", preset.get("think_time", "")),
        "settle_timeout": _option(command, "--settle-timeout"),
        "faults": sorted(str(value) for value in row.get("faults", [])),
        "seed_reset": "--no-reset" not in command,
        "application_commit": row.get("git_commit", ""),
    }


def _signature(metadata: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(
        tuple(metadata["faults"]) if key == "faults" else metadata[key]
        for key in (
            "scenario",
            "users",
            "run_time",
            "think_time",
            "settle_timeout",
            "faults",
            "seed_reset",
            "application_commit",
        )
    )


def _is_valid(row: dict[str, Any]) -> bool:
    return bool(row.get("valid")) and row.get("exit_code", 0) == 0


def _valid_rows(
    rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    valid = [row for row in rows if _is_valid(row)]
    excluded = [
        {
            "configuration": row.get("configuration"),
            "mode": row.get("mode"),
            "trial": row.get("trial"),
            "run_id": row.get("run_id"),
            "problems": row.get("problems", []),
        }
        for row in rows
        if not _is_valid(row)
    ]
    return valid, excluded


def _correctness(row: dict[str, Any]) -> tuple[str, int, int]:
    """Return ``(verdict, invariant violations, non-terminal transactions)``.

    The verdict is ``passed``, ``failed`` or ``unverified``. A trial whose invariant
    checker did not run (``invariant_violations`` is null or absent), or that has
    requests of unknown fate, was not verified and never counts as passed.
    """
    violations = row.get("invariant_violations")
    # ``unresolved`` is {state: number of transactions}.
    non_terminal = sum((row.get("unresolved") or {}).values())
    unknown = any("could not be resolved" in str(p) for p in row.get("problems") or [])
    if violations or non_terminal:
        verdict = "failed"
    elif violations is None or unknown:
        verdict = "unverified"
    else:
        verdict = "passed"
    return verdict, len(violations or []), non_terminal


def _protocol_comparison(
    configuration: str, two_pc: dict[str, Any] | None, saga: dict[str, Any] | None
) -> str:
    if not two_pc or not saga:
        return "not_available"
    if configuration in CONTENTION:
        return "not_comparable_offered_load"
    if not (
        two_pc["comparable"]
        and saga["comparable"]
        and _signature(two_pc["workload"]) == _signature(saga["workload"])
    ):
        return "not_comparable_workload"
    targets = {fault.split(":")[1].split("@")[0] for fault in saga["workload"]["faults"]}
    if targets & API_SERVICES:
        return "not_comparable_fault_target"
    return "comparable"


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
        item["correctness_pass_rate"] = round(
            sum(value[0] == "passed" for value in correctness) / len(correctness), 6
        )
        item["failed_correctness_trials"] = sum(value[0] == "failed" for value in correctness)
        item["unverified_correctness_trials"] = sum(
            value[0] == "unverified" for value in correctness
        )
        item["invariant_violations"] = sum(value[1] for value in correctness)
        item["non_terminal_transactions"] = sum(value[2] for value in correctness)
        item["stock_cap_trials"] = sum(bool(row.get("stock_limit_reached")) for row in cell_rows)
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
        item["protocol_comparison"] = _protocol_comparison(
            item["configuration"], peers.get("two_phase_commit"), peers.get("saga")
        )
    return output


def _fmt(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:.3f}"
    return str(value)


def _grouped_chart(
    title: str,
    unit: str,
    cells: dict[tuple[str, str], dict[str, Any]],
    configurations: tuple[str, ...],
    metric: str,
    modes: tuple[tuple[str, str], ...] = MODES,
) -> str:
    """Horizontal bars: one group per configuration, one bar per protocol.

    ``metric`` is a metric name (mean with min/max whiskers) or the name of a single
    value stored on the cell, such as ``correctness_pass_rate``.
    """
    width, left, right, top, bar, gap = 900, 170, 110, 70, 18, 14
    plot = width - left - right
    group = bar * len(modes) + gap
    height = top + group * len(configurations) + 40

    def read(configuration: str, mode: str) -> tuple[float | None, float | None, float | None]:
        cell = cells.get((configuration, mode), {})
        if metric in cell:
            return cell[metric], None, None
        return tuple(cell.get(f"{metric}_{part}") for part in ("mean", "min", "max"))

    data = {(c, mode): read(c, mode) for c in configurations for _, mode in modes}
    maximum = max((v for item in data.values() for v in item if v is not None), default=0) or 1.0
    colors = {"two_phase_commit": "#4472c4", "saga": "#ed7d31"}
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">',
        f'<rect width="{width}" height="{height}" fill="#fff"/>',
        "<style>text{font-family:sans-serif;font-size:12px;fill:#111}</style>",
        f'<text x="{width // 2}" y="24" text-anchor="middle" '
        f'style="font-size:17px">{html.escape(title)} ({html.escape(unit)})</text>',
    ]
    for index, (label, mode) in enumerate(modes):
        x = left + index * 90
        parts.append(f'<rect x="{x}" y="40" width="12" height="12" fill="{colors[mode]}"/>')
        parts.append(f'<text x="{x + 18}" y="50">{label}</text>')
    for row, configuration in enumerate(configurations):
        y0 = top + row * group
        parts.append(
            f'<text x="{left - 10}" y="{y0 + bar * len(modes) // 2 + 4}" '
            f'text-anchor="end">{html.escape(configuration)}</text>'
        )
        for index, (_, mode) in enumerate(modes):
            y = y0 + index * bar
            value, low, high = data[(configuration, mode)]
            if value is None:
                parts.append(f'<text x="{left + 6}" y="{y + 13}" style="fill:#888">n/a</text>')
                continue
            length = value / maximum * plot
            parts.append(
                f'<rect x="{left}" y="{y + 1}" width="{length:.1f}" height="{bar - 2}" '
                f'fill="{colors[mode]}"/>'
            )
            end = length
            if low is not None and high is not None:
                low_x, high_x = (left + v / maximum * plot for v in (low, high))
                middle = y + bar / 2
                parts.append(
                    f'<path d="M{low_x:.1f} {middle}H{high_x:.1f}M{low_x:.1f} {middle - 4}v8'
                    f'M{high_x:.1f} {middle - 4}v8" stroke="#111" fill="none"/>'
                )
                end = max(length, high / maximum * plot)
            parts.append(f'<text x="{left + end + 6:.1f}" y="{y + 13}">{value:.3g}</text>')
    parts.append(f'<line x1="{left}" y1="{top - 4}" x2="{left}" y2="{height - 34}" stroke="#333"/>')
    parts.append(
        f'<text x="{left}" y="{height - 12}">Means of valid trials; whiskers show min/max; '
        "n/a is unavailable, not zero.</text>"
    )
    parts.append("</svg>")
    return "\n".join(parts)


def write_charts(cells: list[dict[str, Any]], out: Path) -> list[str]:
    lookup = {(cell["configuration"], cell["mode"]): cell for cell in cells}
    every = tuple(dict.fromkeys(cell["configuration"] for cell in cells))
    two_pc, saga = (MODES[0],), (MODES[1],)
    specs = {
        "baseline-throughput.svg": (
            "Baseline throughput",
            "successes/s",
            ("baseline",),
            "throughput_success_per_second",
            MODES,
        ),
        "baseline-latency.svg": (
            "Baseline latency",
            "seconds",
            ("baseline",),
            "latency_seconds_avg",
            MODES,
        ),
        "availability-by-fault.svg": (
            "Availability: acceptance rate",
            "rate",
            FAULT_CONFIGURATIONS,
            "acceptance_rate",
            MODES,
        ),
        "recovery.svg": (
            "Recovery: outage duration",
            "seconds",
            FAULT_CONFIGURATIONS,
            "outage_seconds_avg",
            MODES,
        ),
        "recovery-time-to-healthy.svg": (
            "Recovery: time to healthy",
            "seconds",
            FAULT_CONFIGURATIONS,
            "time_to_healthy_seconds_avg",
            MODES,
        ),
        "contention-offered-load.svg": (
            "Contention: offered load",
            "requests/s",
            CONTENTION,
            "offered_per_second",
            MODES,
        ),
        "contention-drain.svg": (
            "Contention: time to settle after load stops",
            "seconds",
            CONTENTION,
            "settle_seconds",
            MODES,
        ),
        "blocking-seconds.svg": (
            "2PC prepared-lock blocking",
            "seconds",
            tuple(c for c in every if (c, "two_phase_commit") in lookup),
            "blocking_seconds_avg",
            two_pc,
        ),
        "compensation-actions.svg": (
            "Saga compensation actions",
            "actions per trial",
            tuple(c for c in every if (c, "saga") in lookup),
            "compensations",
            saga,
        ),
        "correctness.svg": (
            "Correctness pass rate",
            "rate",
            every,
            "correctness_pass_rate",
            MODES,
        ),
    }
    for name, (title, unit, configurations, metric, modes) in specs.items():
        chart = _grouped_chart(title, unit, lookup, configurations, metric, modes)
        (out / name).write_text(chart + "\n")
    return list(specs)


COLUMNS = (
    ("Configuration", "configuration"),
    ("Mode", "mode"),
    ("Protocol comparison", "protocol_comparison"),
    ("Attempted", "attempted_trials"),
    ("Valid", "valid_trials"),
    ("Correctness", "correctness_pass_rate"),
    ("Unverified", "unverified_correctness_trials"),
    ("Invariants", "invariant_violations"),
    ("Non-terminal", "non_terminal_transactions"),
    ("Offered/s", "offered_per_second_mean"),
    ("Acceptance", "acceptance_rate_mean"),
    ("Business success", "business_success_rate_mean"),
    ("Successes/s", "throughput_success_per_second_mean"),
    ("Latency s", "latency_seconds_avg_mean"),
    ("Settle s", "settle_seconds_mean"),
    ("Outage s", "outage_seconds_avg_mean"),
    ("Healthy s", "time_to_healthy_seconds_avg_mean"),
    ("Blocking s", "blocking_seconds_avg_mean"),
    ("Retries", "retries_mean"),
    ("Compensations", "compensations_mean"),
    ("Stock cap hit", "stock_cap_trials"),
)


def render_table(cells: list[dict[str, Any]]) -> list[str]:
    lines = [
        "| " + " | ".join(title for title, _ in COLUMNS) + " |",
        "|" + "---|" * len(COLUMNS),
    ]
    lines += ["| " + " | ".join(_fmt(cell[key]) for _, key in COLUMNS) + " |" for cell in cells]
    return lines


def render_findings(cells: list[dict[str, Any]]) -> list[str]:
    """The narrative for the LM-036 result set. Every number comes from ``cells``."""
    lookup = {(cell["configuration"], cell["mode"]): cell for cell in cells}

    def n(configuration: str, mode: str, key: str, digits: int = 2) -> str:
        value = lookup.get((configuration, mode), {}).get(key)
        return "—" if value is None else f"{value:.{digits}f}"

    def pair(configuration: str, metric: str, digits: int = 2) -> str:
        return " vs ".join(n(configuration, mode, f"{metric}_mean", digits) for _, mode in MODES)

    def span(configuration: str, mode: str, metric: str, digits: int = 0) -> str:
        low = n(configuration, mode, f"{metric}_min", digits)
        high = n(configuration, mode, f"{metric}_max", digits)
        return f"{low}–{high}"

    pc, sg = "two_phase_commit", "saga"
    return [
        "## Measured conclusions",
        "",
        "All pairs are 2PC vs Saga.",
        "",
        f"- **Baseline:** latency {pair('baseline', 'latency_seconds_avg')} s; successful "
        f"throughput {pair('baseline', 'throughput_success_per_second')} per second. Same "
        "throughput at this load, but a Saga redemption takes longer to reach its outcome.",
        f"- **Kafka outage:** latency {pair('kafka-kill', 'latency_seconds_avg')} s. 2PC does "
        "not use Kafka on its critical path; Saga waits for it to return.",
        f"- **Contention for the last unit:** Saga ran "
        f"{n('last-unit-race', sg, 'compensations_mean', 0)} compensations per trial "
        f"({span('last-unit-race', sg, 'compensations')}) and needed "
        f"{span('last-unit-race', sg, 'settle_seconds')} s to settle after the load stopped, "
        f"against {span('last-unit-race', pc, 'settle_seconds')} s for 2PC.",
        f"- **2PC lock holding** averaged {n('baseline', pc, 'blocking_seconds_avg_mean', 3)} s "
        f"at baseline and {n('last-unit-race', pc, 'blocking_seconds_avg_mean', 3)} s in the "
        "last-unit race.",
        "",
        "## Unexpected results",
        "",
        f"- **The same users offer very different load.** Saga answers with a fast `202`, so "
        f"in the contention scenarios it received {pair('balance-race', 'offered_per_second', 0)} "
        f"(balance) and {pair('last-unit-race', 'offered_per_second', 0)} (last unit) requests "
        "per second. Their latencies are not like for like.",
        "- **Only Saga reached the seeded stock limit outside contention** (`Stock cap hit` "
        "column). Past that point requests are rejected, so throughput there measures the "
        "cap, and business success can read just under 1.00.",
        f"- **Balance race needed no compensation** "
        f"({n('balance-race', sg, 'compensations_mean', 0)}), the last-unit race many. The "
        "wallet debit is the first Saga step, so losing on balance leaves nothing to undo.",
        f"- **2PC latency in the last-unit race varied widely** between trials "
        f"({span('last-unit-race', pc, 'latency_seconds_avg', 2)} s). Three trials are too few "
        "to explain it.",
        "",
        "## Recommendations",
        "",
        "Which is better depends on what the caller needs. These conditions come from this "
        "system at this scale (5 to 20 users, one Docker host).",
        "",
        f"- **Prefer 2PC when the caller needs the outcome quickly:** baseline "
        f"{pair('baseline', 'latency_seconds_avg')} s, and "
        f"{pair('kafka-kill', 'latency_seconds_avg')} s through a Kafka outage.",
        f"- **Prefer 2PC when undoing a step is costly,** for example with scarce inventory: "
        f"it rejects losers at prepare, while Saga debits first and refunds "
        f"({n('last-unit-race', sg, 'compensations_mean', 0)} compensations per trial).",
        f"- **Saga fits when the caller can accept a `202` and a later outcome** and "
        f"compensation is acceptable: it matched 2PC's baseline throughput "
        f"({pair('baseline', 'throughput_success_per_second')} successes/s) and holds no "
        "locks across services. These runs never made lock holding the bottleneck, so they "
        "do not show how much that is worth.",
        "- **No recommendation for participant outages.** In `coordinator-kill`, "
        "`wallet-pause` and `catalog-stop`, 2PC lost the participant and Saga lost only its "
        "HTTP API.",
        "",
    ]


def render_markdown(
    rows: list[dict[str, Any]],
    summary: dict[str, Any],
    manifest: dict[str, Any],
    cells: list[dict[str, Any]],
    charts: list[str],
) -> str:
    valid_rows, excluded = _valid_rows(rows)
    lines = [
        "# LM-037: 2PC versus Saga trade-off analysis",
        "",
        f"> {summary.get('label', 'Preliminary LM-036 results.')}",
        "",
        "## Evidence, terminology, and comparability",
        "",
        f"- Trials analyzed: **{len(rows)}**; valid trials used: **{len(valid_rows)}**; "
        f"excluded: **{len(excluded)}**.",
        "- **Correctness:** the invariant checker ran and found nothing, and every "
        "transaction reached a terminal state. A trial that could not be checked is "
        "`unverified`, never a pass. It is counted over all attempted trials.",
        "- **Availability:** acceptance rate (accepted / attempted requests) and recovery "
        "times. **Business success** is successful / accepted, and is not correctness.",
        "- Performance metrics use valid trials only.",
        f"- `comparable` needs at least {REQUIRED_TRIALS} valid trials per protocol, the same "
        "workload, and a fault that hits both protocols the same way.",
        "- `not_comparable_fault_target`: the fault removed a 2PC participant but only a Saga "
        "HTTP API; the Saga workers kept running.",
        "- `not_comparable_offered_load`: contention scenarios, where the protocols received "
        "different request rates.",
        "- `not_available`: the scenario exists for one protocol only.",
        f"- Raw artifacts: {manifest.get('artifacts_url') or 'not supplied'}",
        "",
        "## Comparison table",
        "",
        *render_table(cells),
        "",
        "## Charts",
        "",
    ]
    for chart in charts:
        title = chart.removesuffix(".svg").replace("-", " ").capitalize()
        lines.extend([f"### {title}", "", f"![{title}]({chart})", ""])
    lines += render_findings(cells)
    lines += [
        "## Exclusions and limitations",
        "",
        "- Invalid trials are excluded from performance means, spreads and charts. Their IDs "
        "and reasons are preserved in analysis.json.",
        "- A dash means not applicable or no observation, not zero.",
        "- Five users (20 in contention), 30-second windows, one Docker host and three trials "
        "per cell do not establish production capacity.",
        "- `retries` counts handler failures sent to the Saga retry topics. A Saga 0 is a "
        "measured value (no handler failed, even during faults); 2PC has no such path.",
        "- Saga participant failures were not tested.",
        "",
        "## Reproduction",
        "",
        "```bash",
        "uv run python -m tests.experiments.analyze_results \\",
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
        writer.writerows(
            {k: json.dumps(v) if isinstance(v, (dict, list)) else v for k, v in cell.items()}
            for cell in cells
        )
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
