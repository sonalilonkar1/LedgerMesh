from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from tests.experiments import run_matrix
from tests.experiments.run_matrix import (
    Configuration,
    check_expectations,
    configurations,
    load_config,
    trial_command,
)


def test_matrix_has_at_least_three_trials_and_both_modes():
    config = load_config(Path(__file__).with_name("matrix.json"))
    assert config["trials"] >= 3
    modes = {mode for item in configurations(config) for mode in item.modes}
    assert modes == {"two_phase_commit", "saga"}


def test_every_configuration_has_a_name_and_applicable_mode():
    config = load_config(Path(__file__).with_name("matrix.json"))
    assert all(item.name and item.modes for item in configurations(config))


# --- scenario settings and expectations -----------------------------------------------


CONFIG = {"users": 5, "run_time": "30s", "settle_timeout": "60s", "think_time": "1-2"}


def option(command: list[str], flag: str) -> str | None:
    return command[command.index(flag) + 1] if flag in command else None


def test_a_scenario_is_forwarded_and_keeps_its_own_users_and_think_time():
    item = Configuration("last-unit-race", (), ("saga",), scenario="last-unit-race")

    command = trial_command("saga", item, CONFIG, Path("/out"))

    assert option(command, "--scenario") == "last-unit-race"
    assert "--users" not in command and "--think-time" not in command


def test_an_explicit_override_beats_the_scenario_and_the_matrix_default():
    item = Configuration("x", (), ("saga",), scenario="balance-race", users=8, think_time="0-0.1")

    command = trial_command("saga", item, CONFIG, Path("/out"))

    assert option(command, "--users") == "8" and option(command, "--think-time") == "0-0.1"


def test_without_a_scenario_the_matrix_defaults_and_faults_are_passed():
    item = Configuration("kill", ("kill:coordinator@10s+5s",), ("saga",))

    command = trial_command("saga", item, CONFIG, Path("/out"))

    assert option(command, "--users") == "5" and option(command, "--scenario") is None
    assert option(command, "--fault") == "kill:coordinator@10s+5s"


def write_config(tmp_path, **item):
    path = tmp_path / "matrix.json"
    path.write_text(json.dumps({"trials": 3, "configurations": [item]}))
    return path


@pytest.mark.parametrize(
    ("item", "message"),
    [
        ({"name": "a", "modes": ["saga"], "scenario": "nope"}, "unknown scenario"),
        ({"name": "a", "modes": ["saga"], "faults": ["explode:wallet@1s+1s"]}, "unknown fault"),
        (
            {
                "name": "a",
                "modes": ["two_phase_commit"],
                "faults": ["duplicate:wallet.results@1s+1s"],
            },
            "saga",
        ),
        (
            {
                "name": "a",
                "modes": ["saga", "two_phase_commit"],
                "faults": ["reorder:wallet.commands@1s+1s"],
            },
            "saga mode only",
        ),
        ({"name": "a", "modes": ["saga"], "expect_nonzero": ["latency"]}, "cannot expect"),
        ({"name": "a", "modes": ["saga"], "settle_timeout": "soon"}, "soon"),
    ],
)
def test_a_bad_configuration_is_rejected_before_any_trial_runs(tmp_path, item, message):
    with pytest.raises(ValueError, match=message):
        load_config(write_config(tmp_path, **item))


def test_the_committed_matrix_covers_contention_and_event_faults():
    config = load_config(Path(__file__).with_name("matrix.json"))
    by_name = {item.name: item for item in configurations(config)}

    assert {"balance-race", "last-unit-race", "duplicate-results", "reorder-commands"} <= set(
        by_name
    )
    assert by_name["last-unit-race"].expect_nonzero == ("compensations",)
    assert by_name["duplicate-results"].modes == ("saga",)


def test_a_configuration_can_wait_longer_for_its_backlog_to_settle():
    config = load_config(Path(__file__).with_name("matrix.json"))
    by_name = {item.name: item for item in configurations(config)}

    long_wait = trial_command("saga", by_name["last-unit-race"], config, Path("/out"))
    default = trial_command("saga", by_name["baseline"], config, Path("/out"))

    assert option(long_wait, "--settle-timeout") == "180s"
    assert option(default, "--settle-timeout") == config["settle_timeout"]


def outcome(**fields):
    return {
        "problems": [],
        "valid": True,
        "compensations": 0,
        "compensations_status": "ok",
        **fields,
    }


def test_a_scenario_that_must_compensate_fails_when_the_counter_reads_zero():
    item = Configuration("last-unit-race", (), ("saga",), expect_nonzero=("compensations",))
    result = outcome()

    check_expectations(result, item, "saga")

    assert result["valid"] is False and "expects compensations > 0" in result["problems"][0]


def test_the_expectation_passes_when_compensations_were_counted_and_skips_two_phase_commit():
    item = Configuration("last-unit-race", (), ("saga",), expect_nonzero=("compensations",))
    counted, two_pc = outcome(compensations=19), outcome(compensations_status="not_applicable")

    check_expectations(counted, item, "saga")
    check_expectations(two_pc, item, "two_phase_commit")

    assert counted["valid"] and two_pc["valid"] and not counted["problems"]


# --- variation, manifest and outputs --------------------------------------------------


def trial_result(trial: int, **fields):
    base = {
        "configuration": "baseline",
        "mode": "saga",
        "trial": trial,
        "valid": True,
        "exit_code": 0,
        "command": ["python", "-m", "tests.load.run", "--out", "<out>/baseline/saga"],
        "run_id": f"run-{trial}",
        "git_commit": "abc123",
        "run_dir": f"baseline/saga/trial-0{trial}/run-{trial}",
        "problems": [],
        "warnings": [],
        "outcomes": {"COMPLETED": 10},
        "_fault_records": [],
    }
    return {**base, **fields}


def test_aggregate_reports_mean_min_max_and_how_many_trials_contributed():
    results = [
        trial_result(1, throughput_success_per_second=1.0, latency_seconds_avg=2.0),
        trial_result(2, throughput_success_per_second=3.0, latency_seconds_avg=None),
        trial_result(3, throughput_success_per_second=2.0, latency_seconds_avg=4.0),
    ]

    (cell,) = run_matrix.aggregate(results)

    throughput = cell["throughput_success_per_second"]
    assert (throughput["n"], throughput["mean"], throughput["min"], throughput["max"]) == (
        3,
        2.0,
        1.0,
        3.0,
    )
    assert throughput["stdev"] == 1.0
    # The unmeasured trial is excluded, and n says so rather than hiding it.
    assert cell["latency_seconds_avg"]["n"] == 2 and cell["latency_seconds_avg"]["mean"] == 3.0
    assert cell["valid_trials"] == 3 and cell["trials"] == 3


def test_aggregate_does_not_invent_a_mean_for_a_metric_nobody_measured():
    (cell,) = run_matrix.aggregate([trial_result(1), trial_result(2), trial_result(3)])

    assert cell["retries"] == {"n": 0, "mean": None, "min": None, "max": None, "stdev": None}


def test_the_manifest_ties_every_row_to_its_run_revision_settings_and_artifacts(tmp_path):
    config_path = Path(__file__).with_name("matrix.json")
    config = load_config(config_path)

    manifest = run_matrix.build_manifest(
        [trial_result(1)], config, config_path, "https://example.org/artifacts/lm036.tgz"
    )

    (trial,) = manifest["trials"]
    assert trial["run_id"] == "run-1" and trial["git_commit"] == "abc123"
    assert trial["command"][-1].startswith("<out>")  # no absolute local path
    assert manifest["artifacts_url"] == "https://example.org/artifacts/lm036.tgz"
    assert len(manifest["matrix"]["sha256"]) == 64
    assert manifest["matrix"]["settings"]["trials"] == config["trials"]
    assert manifest["label"].startswith("Preliminary:")
    assert "source" in manifest and "commit" in manifest["source"]
    # One configuration out of the whole matrix is a partial run, and says so.
    assert manifest["matrix"]["partial"] is True
    assert manifest["matrix"]["configurations_run"] == [trial["configuration"]]


def test_write_outputs_saves_results_summary_manifest_and_a_csv_without_local_paths(tmp_path):
    config_path = Path(__file__).with_name("matrix.json")
    results = [trial_result(n, throughput_success_per_second=float(n)) for n in (1, 2, 3)]

    run_matrix.write_outputs(tmp_path, results, load_config(config_path), config_path)

    assert {p.name for p in tmp_path.iterdir()} == {
        "results.json",
        "results.csv",
        "summary.json",
        "manifest.json",
    }
    rows = list(csv.DictReader((tmp_path / "results.csv").open()))
    assert [r["run_id"] for r in rows] == ["run-1", "run-2", "run-3"]
    assert all(not r["run_dir"].startswith("/") for r in rows)
    summary = json.loads((tmp_path / "summary.json").read_text())
    assert summary["valid"] is True and summary["cells"][0]["trials"] == 3
    assert "Preliminary" in summary["label"]


def test_a_harness_crash_is_one_invalid_trial_not_the_end_of_the_matrix(tmp_path, monkeypatch):
    monkeypatch.setattr(run_matrix, "take_snapshot", lambda mode: run_matrix.prometheus.Snapshot())
    monkeypatch.setattr(
        run_matrix.subprocess, "run", lambda *a, **k: type("Done", (), {"returncode": 3})()
    )
    item = Configuration("baseline", (), ("saga",))

    result = run_matrix.run_trial("saga", item, 1, CONFIG, tmp_path)

    assert result["valid"] is False and result["exit_code"] == 3
    assert "no run.json" in result["problems"][0]


@pytest.mark.parametrize("environment", ["", "staging", "production"])
def test_the_runner_refuses_to_reset_databases_outside_local_or_test(monkeypatch, environment):
    monkeypatch.setenv("LEDGERMESH_ENV", environment)

    with pytest.raises(SystemExit, match="resets the databases"):
        run_matrix.require_safe_environment()


@pytest.mark.parametrize("environment", ["local", "test"])
def test_the_runner_starts_in_local_or_test(monkeypatch, environment):
    monkeypatch.setenv("LEDGERMESH_ENV", environment)

    run_matrix.require_safe_environment()
