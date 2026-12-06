"""Combine experiment runs into one final result set (LM-036).

    uv run python -m tests.experiments.consolidate \\
        --base artifacts/experiments/<full run> \\
        --replace artifacts/experiments/<re-run of some cells> [--replace ...] \\
        --out docs/experiments/lm036 [--artifacts-url <link>]

A cell is one (configuration, mode). Each ``--replace`` run takes over the cells
it contains from ``--base``: the base's trials for those cells are dropped from
the results and listed under ``superseded`` in the manifest, with their run IDs
and why they were invalid. Nothing is edited: every row is exactly as the
runner wrote it, plus ``source_run`` (the run it came from) and a ``run_dir``
that starts with that run's directory name.

The manifest records every source run's revision, matrix file hash and cells, so
the combined set can be traced to the commits that produced it.
"""

from __future__ import annotations

import argparse
import csv
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tests.experiments.run_matrix import CSV_FIELDS, aggregate, csv_row

Cell = tuple[str, str]


@dataclass(frozen=True)
class Run:
    name: str
    results: list[dict[str, Any]]
    manifest: dict[str, Any]

    @property
    def cells(self) -> set[Cell]:
        return {(row["configuration"], row["mode"]) for row in self.results}


def load_run(path: Path) -> Run:
    results = json.loads((path / "results.json").read_text())
    manifest = json.loads((path / "manifest.json").read_text())
    return Run(path.name, results, manifest)


def _trials_per_cell(run: Run) -> dict[Cell, int]:
    counts: dict[Cell, int] = {}
    for row in run.results:
        cell = (row["configuration"], row["mode"])
        counts[cell] = counts.get(cell, 0) + 1
    return counts


def consolidate(
    base: Run, replacements: list[Run]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[Cell, str]]:
    """Return ``(results, superseded, source of each cell)``.

    Raises ``ValueError`` if a replacement covers a cell the base lacks, two
    replacements cover the same cell, or a replacement has a different number of
    trials than the cell it replaces (the comparison would no longer be like for
    like).
    """
    source: dict[Cell, str] = dict.fromkeys(base.cells, base.name)
    taken: dict[Cell, Run] = {}
    base_counts = _trials_per_cell(base)
    for run in replacements:
        for cell, count in _trials_per_cell(run).items():
            if cell not in base.cells:
                raise ValueError(f"{run.name} replaces {cell}, which {base.name} does not have")
            if cell in taken:
                raise ValueError(f"{cell} is replaced by both {taken[cell].name} and {run.name}")
            if count != base_counts[cell]:
                raise ValueError(
                    f"{run.name} has {count} trials for {cell}, the base has {base_counts[cell]}"
                )
            taken[cell] = run
            source[cell] = run.name

    results: list[dict[str, Any]] = []
    superseded: list[dict[str, Any]] = []
    for row in base.results:
        cell = (row["configuration"], row["mode"])
        if cell in taken:
            superseded.append(
                {
                    "configuration": row["configuration"],
                    "mode": row["mode"],
                    "trial": row["trial"],
                    "run_id": row.get("run_id"),
                    "source_run": base.name,
                    "valid": row["valid"],
                    "problems": row.get("problems", []),
                    "replaced_by": taken[cell].name,
                }
            )
        else:
            results.append(_tag(row, base.name))
    for run in replacements:
        results.extend(_tag(row, run.name) for row in run.results)
    order = {cell: index for index, cell in enumerate(_cell_order(base))}
    results.sort(key=lambda row: (order[(row["configuration"], row["mode"])], row["trial"]))
    return results, superseded, source


def _cell_order(base: Run) -> list[Cell]:
    seen: list[Cell] = []
    for row in base.results:
        cell = (row["configuration"], row["mode"])
        if cell not in seen:
            seen.append(cell)
    return seen


def _tag(row: dict[str, Any], run_name: str) -> dict[str, Any]:
    tagged = dict(row)
    tagged["source_run"] = run_name
    if tagged.get("run_dir"):
        tagged["run_dir"] = f"{run_name}/{tagged['run_dir']}"
    return tagged


def build_manifest(
    results: list[dict[str, Any]],
    superseded: list[dict[str, Any]],
    runs: list[tuple[str, Run]],
    source: dict[Cell, str],
    artifacts_url: str | None,
) -> dict[str, Any]:
    return {
        "label": runs[0][1].manifest["label"],
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "consolidated": True,
        "artifacts_url": artifacts_url,
        "sources": [
            {
                "run": run.name,
                "role": role,
                "source": run.manifest["source"],
                "matrix_sha256": run.manifest["matrix"]["sha256"],
                "matrix_settings": run.manifest["matrix"]["settings"],
                "cells": sorted(
                    f"{configuration}/{mode}"
                    for (configuration, mode), name in source.items()
                    if name == run.name
                ),
            }
            for role, run in runs
        ],
        "superseded": superseded,
        "trials": [
            {
                "configuration": r["configuration"],
                "mode": r["mode"],
                "trial": r["trial"],
                "source_run": r["source_run"],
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


def write(
    out: Path,
    results: list[dict[str, Any]],
    superseded: list[dict[str, Any]],
    runs: list[tuple[str, Run]],
    source: dict[Cell, str],
    artifacts_url: str | None,
) -> None:
    out.mkdir(parents=True, exist_ok=True)
    clean = [{k: v for k, v in row.items() if k != "_fault_records"} for row in results]
    (out / "results.json").write_text(json.dumps(clean, indent=2))
    fields = [*CSV_FIELDS, "source_run"]
    with (out / "results.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(csv_row(row, fields) for row in results)
    invalid = [row for row in results if not row["valid"] or row["exit_code"] != 0]
    label = runs[0][1].manifest["label"]
    (out / "summary.json").write_text(
        json.dumps(
            {
                "label": label,
                "consolidated": True,
                "trials": len(results),
                "valid": not invalid,
                "invalid_trials": [
                    {k: row.get(k) for k in ("configuration", "mode", "trial", "problems")}
                    for row in invalid
                ],
                "superseded_trials": len(superseded),
                "cells": aggregate(results),
            },
            indent=2,
        )
    )
    manifest = build_manifest(results, superseded, runs, source, artifacts_url)
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", type=Path, required=True)
    parser.add_argument("--replace", type=Path, action="append", default=[])
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--artifacts-url")
    args = parser.parse_args()
    base = load_run(args.base)
    replacements = [load_run(path) for path in args.replace]
    results, superseded, source = consolidate(base, replacements)
    runs = [("base", base), *(("replacement", run) for run in replacements)]
    write(args.out, results, superseded, runs, source, args.artifacts_url)
    invalid = sum(1 for row in results if not row["valid"] or row["exit_code"] != 0)
    print(
        f"Consolidated {len(results)} trials from {len(runs)} runs into {args.out} "
        f"({len(superseded)} superseded, {invalid} invalid)"
    )
    return 0 if not invalid else 2


if __name__ == "__main__":
    raise SystemExit(main())
