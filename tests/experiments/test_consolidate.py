from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from tests.experiments import consolidate
from tests.experiments.consolidate import Run, load_run
from tests.experiments.run_matrix import load_config, write_outputs

CONFIG_PATH = Path(__file__).with_name("matrix.json")


def trial(configuration: str, mode: str, number: int, *, valid: bool = True, run: str = "a"):
    return {
        "configuration": configuration,
        "mode": mode,
        "trial": number,
        "valid": valid,
        "exit_code": 0,
        "command": ["python", "-m", "tests.load.run", "--out", "<out>/x"],
        "run_id": f"{run}-{configuration}-{mode}-{number}",
        "git_commit": f"commit-{run}",
        "run_dir": f"{configuration}/{mode}/trial-0{number}/{run}-{number}",
        "problems": [] if valid else ["1 transactions never settled: {'COMPENSATING': 1}"],
        "warnings": [],
        "outcomes": {"COMPLETED": 10},
        "_fault_records": [],
    }


def saved_run(tmp_path: Path, name: str, rows: list[dict]) -> Run:
    root = tmp_path / name
    root.mkdir()
    write_outputs(root, rows, load_config(CONFIG_PATH), CONFIG_PATH)
    return load_run(root)


def three(configuration: str, mode: str, *, valid=(True, True, True), run="a"):
    return [trial(configuration, mode, i + 1, valid=ok, run=run) for i, ok in enumerate(valid)]


def test_a_replacement_takes_over_its_cell_and_the_old_trials_are_recorded_not_erased(tmp_path):
    base = saved_run(
        tmp_path,
        "full",
        [
            *three("baseline", "saga"),
            *three("coordinator-kill", "saga", valid=(False, False, True)),
        ],
    )
    rerun = saved_run(tmp_path, "rerun", three("coordinator-kill", "saga", run="b"))

    results, superseded, source = consolidate.consolidate(base, [rerun])

    assert len(results) == 6
    assert all(row["valid"] for row in results)
    by_cell = {(r["configuration"], r["mode"]): r["source_run"] for r in results}
    assert by_cell == {("baseline", "saga"): "full", ("coordinator-kill", "saga"): "rerun"}
    assert source[("coordinator-kill", "saga")] == "rerun"
    # The three replaced trials stay on record with their problems.
    assert [s["trial"] for s in superseded] == [1, 2, 3]
    assert [s["valid"] for s in superseded] == [False, False, True]
    assert all(s["replaced_by"] == "rerun" for s in superseded)
    assert "never settled" in superseded[0]["problems"][0]


def test_rows_keep_their_values_and_point_at_their_own_run_directory(tmp_path):
    base = saved_run(tmp_path, "full", three("baseline", "saga"))
    results, _, _ = consolidate.consolidate(base, [])

    assert results[0]["run_dir"] == "full/baseline/saga/trial-01/a-1"
    assert results[0]["git_commit"] == "commit-a"
    assert results[0]["run_id"] == "a-baseline-saga-1"


def test_results_follow_the_base_order_of_cells_and_trials(tmp_path):
    base = saved_run(
        tmp_path,
        "full",
        [*three("baseline", "saga"), *three("balance-race", "saga", valid=(True, False, True))],
    )
    rerun = saved_run(tmp_path, "rerun", three("balance-race", "saga", run="b"))

    results, _, _ = consolidate.consolidate(base, [rerun])

    assert [(r["configuration"], r["trial"]) for r in results] == [
        ("baseline", 1),
        ("baseline", 2),
        ("baseline", 3),
        ("balance-race", 1),
        ("balance-race", 2),
        ("balance-race", 3),
    ]


@pytest.mark.parametrize(
    ("replacement_rows", "message"),
    [
        (three("balance-race", "saga", run="b"), "does not have"),
        (
            [trial("baseline", "saga", 1, run="b"), trial("baseline", "saga", 2, run="b")],
            "has 2 trials",
        ),
    ],
)
def test_a_replacement_that_does_not_fit_the_base_is_refused(tmp_path, replacement_rows, message):
    base = saved_run(tmp_path, "full", three("baseline", "saga"))
    rerun = saved_run(tmp_path, "rerun", replacement_rows)

    with pytest.raises(ValueError, match=message):
        consolidate.consolidate(base, [rerun])


def test_two_replacements_cannot_both_claim_a_cell(tmp_path):
    base = saved_run(tmp_path, "full", three("baseline", "saga"))
    first = saved_run(tmp_path, "one", three("baseline", "saga", run="b"))
    second = saved_run(tmp_path, "two", three("baseline", "saga", run="c"))

    with pytest.raises(ValueError, match="both"):
        consolidate.consolidate(base, [first, second])


def test_the_output_is_valid_traces_every_source_and_lists_what_was_replaced(tmp_path):
    base = saved_run(
        tmp_path,
        "full",
        [*three("baseline", "saga"), *three("coordinator-kill", "saga", valid=(False, True, True))],
    )
    rerun = saved_run(tmp_path, "rerun", three("coordinator-kill", "saga", run="b"))
    out = tmp_path / "final"

    results, superseded, source = consolidate.consolidate(base, [rerun])
    runs = [("base", base), ("replacement", rerun)]
    consolidate.write(out, results, superseded, runs, source, "https://example.org/raw")

    summary = json.loads((out / "summary.json").read_text())
    manifest = json.loads((out / "manifest.json").read_text())
    assert summary["valid"] is True and summary["consolidated"] is True
    assert summary["trials"] == 6 and summary["superseded_trials"] == 3
    assert manifest["artifacts_url"] == "https://example.org/raw"
    assert [(s["run"], s["role"]) for s in manifest["sources"]] == [
        ("full", "base"),
        ("rerun", "replacement"),
    ]
    assert manifest["sources"][1]["cells"] == ["coordinator-kill/saga"]
    assert manifest["sources"][0]["cells"] == ["baseline/saga"]
    assert len(manifest["sources"][0]["matrix_sha256"]) == 64
    assert {t["source_run"] for t in manifest["trials"]} == {"full", "rerun"}
    assert len(manifest["superseded"]) == 3
    with (out / "results.csv").open() as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == 6 and {row["source_run"] for row in rows} == {"full", "rerun"}


def test_a_trial_that_is_still_invalid_keeps_the_consolidated_set_invalid(tmp_path):
    base = saved_run(tmp_path, "full", three("baseline", "saga", valid=(True, False, True)))
    out = tmp_path / "final"

    results, superseded, source = consolidate.consolidate(base, [])
    consolidate.write(out, results, superseded, [("base", base)], source, None)

    summary = json.loads((out / "summary.json").read_text())
    assert summary["valid"] is False
    assert [i["trial"] for i in summary["invalid_trials"]] == [2]
