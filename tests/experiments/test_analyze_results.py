import json
from pathlib import Path

from tests.experiments.analyze_results import load_results, summarize, write_outputs


def test_summarize_groups_cells_and_preserves_missing_metrics():
    rows = [
        {
            "configuration": "baseline",
            "mode": "two_phase_commit",
            "valid": True,
            "acceptance_rate": 1.0,
            "business_success_rate": 1.0,
            "throughput_success_per_second": 2.0,
            "latency_seconds_avg": 0.1,
            "outage_seconds_avg": None,
            "time_to_healthy_seconds_avg": None,
            "blocking_seconds_avg": 0.03,
            "retries": None,
            "compensations": None,
        },
        {
            "configuration": "baseline",
            "mode": "two_phase_commit",
            "valid": True,
            "acceptance_rate": 1.0,
            "business_success_rate": 0.8,
            "throughput_success_per_second": 3.0,
            "latency_seconds_avg": 0.2,
            "outage_seconds_avg": None,
            "time_to_healthy_seconds_avg": None,
            "blocking_seconds_avg": 0.05,
            "retries": None,
            "compensations": None,
        },
    ]
    result = summarize(rows)
    assert len(result) == 1
    assert result[0]["trials"] == 2
    assert result[0]["business_success_rate_mean"] == 0.9
    assert result[0]["retries_n"] == 0
    assert result[0]["retries_mean"] is None


def test_write_outputs_contains_traceable_report(tmp_path: Path):
    rows = [
        {
            "configuration": "baseline",
            "mode": "saga",
            "valid": True,
            "acceptance_rate": 1.0,
            "business_success_rate": 1.0,
            "throughput_success_per_second": 3.0,
            "latency_seconds_avg": 0.7,
            "outage_seconds_avg": None,
            "time_to_healthy_seconds_avg": None,
            "blocking_seconds_avg": None,
            "retries": 0.0,
            "compensations": 0.0,
        }
    ]
    results = tmp_path / "results.json"
    summary = tmp_path / "summary.json"
    manifest = tmp_path / "manifest.json"
    results.write_text(json.dumps(rows))
    summary.write_text(json.dumps({"label": "preliminary"}))
    manifest.write_text(json.dumps({"artifacts_url": "https://example.test/raw"}))
    out = tmp_path / "out"
    write_outputs(results, summary, manifest, out)
    assert "raw" in (out / "analysis.md").read_text()
    assert (out / "analysis.csv").exists()
    assert json.loads((out / "analysis.json").read_text())[0]["trials"] == 1


def test_real_lm036_results_are_complete():
    path = Path("docs/experiments/lm036/results.json")
    if not path.exists():
        return
    rows = load_results(path)
    assert len(rows) == 48
    assert all(row["valid"] for row in rows)
