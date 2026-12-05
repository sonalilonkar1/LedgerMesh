"""Metric collection for LM-036 reports what it measured, and what it could not."""

from __future__ import annotations

import pytest

from tests.experiments import prometheus
from tests.experiments.run_matrix import metric_endpoints, summarize

# What a real service exposes: a counter has _total and a _created timestamp,
# a histogram has buckets, _sum and _count.
WORKER_BEFORE = """\
# HELP ledgermesh_retries_total In-process retries and retry-topic trips
# TYPE ledgermesh_retries_total counter
ledgermesh_retries_total{consumer="wallet-saga",tier="in_process"} 4.0
ledgermesh_retries_created{consumer="wallet-saga",tier="in_process"} 1.7648e+09
# TYPE ledgermesh_redemption_duration_seconds histogram
ledgermesh_redemption_duration_seconds_bucket{le="1.0",mode="saga",outcome="COMPLETED"} 3.0
ledgermesh_redemption_duration_seconds_bucket{le="+Inf",mode="saga",outcome="COMPLETED"} 5.0
ledgermesh_redemption_duration_seconds_sum{mode="saga",outcome="COMPLETED"} 10.0
ledgermesh_redemption_duration_seconds_count{mode="saga",outcome="COMPLETED"} 5.0
"""
WORKER_AFTER = """\
ledgermesh_retries_total{consumer="wallet-saga",tier="in_process"} 9.0
ledgermesh_retries_total{consumer="catalog-saga",tier="retry_topic"} 2.0
ledgermesh_retries_created{consumer="wallet-saga",tier="in_process"} 1.7648e+09
ledgermesh_retries_created{consumer="catalog-saga",tier="retry_topic"} 1.7649e+09
ledgermesh_redemption_duration_seconds_sum{mode="saga",outcome="COMPLETED"} 40.0
ledgermesh_redemption_duration_seconds_count{mode="saga",outcome="COMPLETED"} 15.0
ledgermesh_redemption_duration_seconds_sum{mode="saga",outcome="COMPENSATED"} 6.0
ledgermesh_redemption_duration_seconds_count{mode="saga",outcome="COMPENSATED"} 3.0
"""


def histogram(family: str, total: float, count: float) -> str:
    return f"{family}_sum {total}\n{family}_count {count}\n"


def snapshot(**endpoints: str | None) -> prometheus.Snapshot:
    """A snapshot from exposition text; ``None`` marks an endpoint that failed."""
    result = prometheus.Snapshot()
    for name, text in endpoints.items():
        if text is None:
            result.failed[name] = "ConnectionRefusedError"
        else:
            result.samples[name] = prometheus.parse_exposition(text)
    return result


# --- parsing -----------------------------------------------------------------------


def test_parser_keeps_names_labels_and_values_and_skips_comments():
    parsed = prometheus.parse_exposition(WORKER_BEFORE)

    key = ("ledgermesh_retries_total", (("consumer", "wallet-saga"), ("tier", "in_process")))
    assert parsed[key] == 4.0
    assert (
        "ledgermesh_redemption_duration_seconds_sum",
        (("mode", "saga"), ("outcome", "COMPLETED")),
    ) in parsed
    assert all(not name.startswith("#") for name, _ in parsed)


def test_parser_reads_special_values_escaped_labels_and_timestamps():
    parsed = prometheus.parse_exposition(
        'a{le="+Inf"} +Inf\nb{p="say \\"hi\\""} 2 1700000000000\nc NaN\n'
    )

    assert parsed[("a", (("le", "+Inf"),))] == float("inf")
    assert parsed[("b", (("p", 'say "hi"'),))] == 2.0
    assert parsed[("c", ())] != parsed[("c", ())]  # NaN


def test_parser_rejects_a_line_that_is_not_a_sample():
    with pytest.raises(ValueError, match="line 2"):
        prometheus.parse_exposition("ok 1\nthis is not metrics\n")


# --- exact names -------------------------------------------------------------------


def test_only_the_exact_counter_is_read_not_the_created_timestamp():
    before = snapshot(worker=WORKER_BEFORE)
    after = snapshot(worker=WORKER_AFTER)

    result = prometheus.increase(before, after, "ledgermesh_retries_total")

    # wallet 4 -> 9 is +5; the new catalog series counts from zero: +2.
    assert (result.value, result.status) == (7.0, "ok")


def test_a_label_filter_selects_one_series():
    before, after = snapshot(worker=WORKER_BEFORE), snapshot(worker=WORKER_AFTER)

    result = prometheus.increase(
        before, after, "ledgermesh_retries_total", where={"tier": "retry_topic"}
    )

    assert result.value == 2.0


# --- restarts ----------------------------------------------------------------------


def test_a_restarted_process_is_a_reset_not_zero_observations():
    before = snapshot(coordinator='ledgermesh_redemption_duration_seconds_count{mode="saga"} 50\n')
    after = snapshot(coordinator='ledgermesh_redemption_duration_seconds_count{mode="saga"} 7\n')

    result = prometheus.increase(before, after, "ledgermesh_redemption_duration_seconds_count")

    # The 7 since the restart are real; the earlier ones are unknowable.
    assert result.value == 7.0
    assert result.status == "lower_bound" and result.resets == 1


def test_a_series_that_vanished_after_a_restart_is_a_lower_bound():
    before = snapshot(worker='ledgermesh_retries_total{consumer="a"} 3\n')
    after = snapshot(worker="# no samples yet\n")

    result = prometheus.increase(before, after, "ledgermesh_retries_total")

    assert result.value == 0.0 and result.status == "lower_bound"


def test_a_restart_leaves_the_other_endpoints_exact():
    before = snapshot(a="ledgermesh_retries_total 10\n", b="ledgermesh_retries_total 5\n")
    after = snapshot(a="ledgermesh_retries_total 14\n", b="ledgermesh_retries_total 1\n")

    result = prometheus.increase(before, after, "ledgermesh_retries_total")

    assert result.value == 5.0  # 4 from a, 1 since b restarted
    assert prometheus.describe(result) == "lower_bound(resets=1)"


# --- missing endpoints -------------------------------------------------------------


def test_an_endpoint_that_failed_is_reported_missing_not_summed_as_zero():
    before = snapshot(a="ledgermesh_retries_total 1\n", worker=None)
    after = snapshot(a="ledgermesh_retries_total 4\n", worker=None)

    result = prometheus.increase(before, after, "ledgermesh_retries_total")

    assert result.value == 3.0
    assert result.status == "partial" and result.missing == ("worker",)
    assert prometheus.describe(result) == "partial(missing=worker)"


def test_when_every_endpoint_failed_the_value_is_unmeasured_not_zero():
    result = prometheus.increase(snapshot(a=None), snapshot(a=None), "ledgermesh_retries_total")

    assert result.value is None and result.status == "unmeasured"


def test_scrape_records_a_failed_endpoint_and_a_malformed_body():
    bodies = {"http://up/metrics": "x 1\n", "http://garbled/metrics": "not metrics\n"}

    def fetch(url: str) -> str:
        if url not in bodies:
            raise ConnectionRefusedError("refused")
        return bodies[url]

    result = prometheus.scrape(
        {
            "up": "http://up/metrics",
            "garbled": "http://garbled/metrics",
            "down": "http://down/metrics",
        },
        fetch=fetch,
    )

    assert set(result.samples) == {"up"}
    assert set(result.failed) == {"garbled", "down"}


# --- averages ----------------------------------------------------------------------


def test_the_average_is_sum_over_count_across_outcomes():
    result = prometheus.average(
        snapshot(worker=WORKER_BEFORE),
        snapshot(worker=WORKER_AFTER),
        "ledgermesh_redemption_duration_seconds",
    )

    # sum +30 and +6, count +10 and +3 -> 36/13
    assert result.status == "ok"
    assert result.value == pytest.approx(36 / 13, abs=1e-5)
    assert result.observations == 13


def test_no_observations_is_distinct_from_a_failed_scrape():
    quiet = snapshot(worker=histogram("ledgermesh_redemption_duration_seconds", total=9, count=5))
    failed = snapshot(worker=None)

    none = prometheus.average(quiet, quiet, "ledgermesh_redemption_duration_seconds")
    unknown = prometheus.average(failed, failed, "ledgermesh_redemption_duration_seconds")

    assert (none.value, none.status) == (None, "no_observations")
    assert (unknown.value, unknown.status) == (None, "unmeasured")


def test_zero_new_observations_after_a_restart_is_unmeasured_not_a_zero_latency():
    before = snapshot(c="x_count 40\nx_sum 80\n")
    after = snapshot(c="x_count 0\nx_sum 0\n")

    result = prometheus.average(before, after, "x")

    assert result.value is None and result.status == "unmeasured"


# --- the summary -------------------------------------------------------------------


RUN = {
    "valid": True,
    "started_at": "2026-12-05T10:00:00+00:00",
    "finished_at": "2026-12-05T10:00:30+00:00",
    "submissions": {"accepted": 20, "rejected": 5},
    "final_outcomes": {"COMPLETED": 15, "COMPENSATED": 5},
}


def test_saga_summary_reports_retries_and_compensations_with_statuses():
    result = summarize(RUN, snapshot(worker=WORKER_BEFORE), snapshot(worker=WORKER_AFTER), "saga")

    assert result["retries"] == 7.0 and result["retries_status"] == "ok"
    assert result["latency_seconds_avg"] == pytest.approx(36 / 13, abs=1e-5)
    assert result["blocking_status"] == "not_applicable" and result["blocking_seconds_avg"] is None


def test_two_phase_commit_summary_marks_saga_only_metrics_not_applicable():
    hold = histogram("ledgermesh_2pc_prepared_hold_seconds", total=6, count=12)
    result = summarize(RUN, snapshot(api="x 1\n"), snapshot(api=f"x 2\n{hold}"), "two_phase_commit")

    assert result["retries_status"] == "not_applicable" and result["retries"] is None
    assert result["compensations_status"] == "not_applicable"
    assert result["blocking_seconds_avg"] == 0.5 and result["blocking_status"] == "ok"


def test_a_coordinator_restart_does_not_turn_latency_into_zero():
    before = snapshot(
        worker=histogram("ledgermesh_redemption_duration_seconds", total=60, count=30)
    )
    after = snapshot(worker=histogram("ledgermesh_redemption_duration_seconds", total=8, count=4))

    result = summarize(RUN, before, after, "saga")

    assert result["latency_seconds_avg"] == 2.0  # only what the restarted process saw
    assert result["latency_status"] == "lower_bound"


def test_a_scrape_failure_is_visible_in_the_summary():
    result = summarize(RUN, snapshot(worker=None), snapshot(worker=None), "saga")

    assert result["latency_status"] == "unmeasured"
    assert result["retries"] is None
    assert result["retries_status"] == "unmeasured(missing=worker)"
    assert "worker" in result["scrape_failures"]


def test_saga_runs_read_the_worker_ports_and_two_phase_commit_does_not(monkeypatch):
    monkeypatch.setenv("WALLET_METRICS_PORT", "19101")

    saga = metric_endpoints("saga")
    two_pc = metric_endpoints("two_phase_commit")

    assert saga["wallet-worker"] == "http://127.0.0.1:19101/metrics"
    assert not any(name.endswith("-worker") for name in two_pc)
    assert {"coordinator-api", "wallet-api", "catalog-api", "audit-ledger-api"} <= set(two_pc)
