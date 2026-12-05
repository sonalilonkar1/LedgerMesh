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


# --- windows, rates and recovery ---------------------------------------------------

TIMED_RUN = {
    **RUN,
    "started_at": "2026-12-05T10:00:00+00:00",
    "finished_at": "2026-12-05T10:00:30+00:00",
    "settled_at": "2026-12-05T10:00:40+00:00",
    "submissions": {"accepted": 16, "recovered_existing": 4, "rejected": 20},
    "final_outcomes": {"COMPLETED": 15, "COMPENSATED": 5},
    "starting_state": {"max_successful_redemptions": 100},
    "warnings": ["every possible success was submitted before the first fault"],
}


def test_throughput_uses_the_load_plus_settle_window_and_offered_load_the_load_window():
    result = summarize(TIMED_RUN, snapshot(a="x 1\n"), snapshot(a="x 2\n"), "saga")

    assert result["load_seconds"] == 30 and result["settle_seconds"] == 10
    assert result["window_seconds"] == 40 and result["window_basis"] == "load+settle"
    assert result["throughput_success_per_second"] == 0.375  # 15 successes / 40 s
    assert result["offered_per_second"] == pytest.approx(40 / 30, abs=1e-5)  # 40 sent / 30 s


def test_acceptance_and_business_success_are_separate_rates():
    result = summarize(TIMED_RUN, snapshot(a="x 1\n"), snapshot(a="x 2\n"), "saga")

    assert result["attempted"] == 40 and result["accepted"] == 20
    assert result["acceptance_rate"] == 0.5  # accepted / attempted
    assert result["business_success_rate"] == 0.75  # 15 successes / 20 accepted
    assert "availability" not in result


def test_a_run_without_settled_at_falls_back_to_the_load_window_and_says_so():
    older = {k: v for k, v in TIMED_RUN.items() if k != "settled_at"}

    result = summarize(older, snapshot(a="x 1\n"), snapshot(a="x 2\n"), "saga")

    assert result["window_basis"] == "load_only" and result["window_seconds"] == 30
    assert result["settle_seconds"] is None


def test_rates_are_none_when_nothing_was_attempted_or_accepted_not_zero():
    empty = {**TIMED_RUN, "submissions": {}, "final_outcomes": {}}

    result = summarize(empty, snapshot(a="x 1\n"), snapshot(a="x 2\n"), "saga")

    assert result["acceptance_rate"] is None and result["business_success_rate"] is None


def test_the_stock_limit_and_warnings_are_reported_with_the_results():
    capped = {**TIMED_RUN, "final_outcomes": {"COMPLETED": 100}}

    result = summarize(capped, snapshot(a="x 1\n"), snapshot(a="x 2\n"), "saga")

    assert result["stock_limit"] == 100 and result["stock_limit_reached"] is True
    assert result["warnings"] == TIMED_RUN["warnings"]
    assert (
        summarize(TIMED_RUN, snapshot(a="x 1\n"), snapshot(a="x 2\n"), "saga")[
            "stock_limit_reached"
        ]
        is False
    )


FAULT_LOG = [
    {"event": "inject", "fault_id": "f1", "ok": True, "issued_offset_seconds": 10.0},
    {
        "event": "cleanup",
        "fault_id": "f1",
        "ok": True,
        "offset_seconds": 19.5,
        "healthy_after_seconds": 3.5,
        "recovered": True,
    },
]


def test_outage_runs_from_the_inject_command_to_healthy_and_time_to_healthy_excludes_it():
    result = summarize(TIMED_RUN, snapshot(a="x 1\n"), snapshot(a="x 2\n"), "saga", FAULT_LOG)

    assert result["outage_seconds_avg"] == 9.5  # issued at 10.0, healthy at 19.5
    assert result["time_to_healthy_seconds_avg"] == 3.5  # cleanup returned -> healthy
    assert result["recovery_status"] == "ok"


def test_a_run_without_restarts_has_no_recovery_time_rather_than_a_blank():
    event_fault = [
        {"event": "inject", "fault_id": "e1", "ok": True, "issued_offset_seconds": 5.0},
        {"event": "cleanup", "fault_id": "e1", "ok": True, "offset_seconds": 6.0},
    ]

    for records in ([], event_fault):
        result = summarize(TIMED_RUN, snapshot(a="x 1\n"), snapshot(a="x 2\n"), "saga", records)
        assert result["recovery_status"] == "not_applicable"
        assert result["outage_seconds_avg"] is None


def test_a_service_that_never_recovered_is_unmeasured_not_averaged_over_the_rest():
    log = FAULT_LOG + [
        {"event": "inject", "fault_id": "f2", "ok": True, "issued_offset_seconds": 20.0},
        {
            "event": "cleanup",
            "fault_id": "f2",
            "ok": True,
            "offset_seconds": 90.0,
            "healthy_after_seconds": None,
            "recovered": False,
        },
    ]

    result = summarize(TIMED_RUN, snapshot(a="x 1\n"), snapshot(a="x 2\n"), "saga", log)

    assert result["outage_seconds_avg"] is None
    assert result["recovery_status"].startswith("unmeasured(1 of 2")
