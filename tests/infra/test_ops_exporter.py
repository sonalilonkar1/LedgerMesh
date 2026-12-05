"""The operational exporter (LM-053) reports unreachable dependencies, never a false zero."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

from aiokafka import TopicPartition
from prometheus_client import CollectorRegistry

from infra.scripts.ops_exporter import (
    Metrics,
    Snapshot,
    collect_database,
    collect_kafka,
    lag_for_group,
)


def value(metrics: Metrics, name: str, **labels: str) -> float | None:
    return metrics.registry.get_sample_value(name, labels)


# --- lag arithmetic ----------------------------------------------------------------


def test_lag_is_end_minus_committed_summed_per_topic():
    p0, p1 = TopicPartition("wallet.commands", 0), TopicPartition("wallet.commands", 1)

    lag = lag_for_group({p0: 7, p1: 10}, {p0: 10, p1: 10}, {"wallet.commands"})

    assert lag == {"wallet.commands": 3}


def test_a_partition_with_no_commit_counts_from_zero_and_lag_is_never_negative():
    p0, p1 = TopicPartition("t", 0), TopicPartition("t", 1)

    assert lag_for_group({p1: 99}, {p0: 5, p1: 4}, {"t"}) == {"t": 5}


def test_a_topic_with_no_partitions_reports_zero_lag():
    assert lag_for_group({}, {}, {"empty.topic"}) == {"empty.topic": 0}


# --- database collection -----------------------------------------------------------


class FakeConnection:
    def __init__(self, rows: list[SimpleNamespace]) -> None:
        self.rows = rows

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, query):
        return SimpleNamespace(one=lambda: self.rows.pop(0))


class FakeEngine:
    def __init__(self, rows=None, *, broken=False) -> None:
        self.rows, self.broken = rows or [], broken

    def connect(self):
        if self.broken:
            raise ConnectionError("database is down")
        return FakeConnection(self.rows)


def test_prepared_and_compensating_backlog_are_recorded_for_the_coordinator():
    snapshot = Snapshot()
    engine = FakeEngine(
        [SimpleNamespace(total=2, oldest=95.5), SimpleNamespace(total=3, oldest=40.0)]
    )

    collect_database(snapshot, "coordinator", engine)

    assert snapshot.dependency_up == {"postgres-coordinator": 1}
    assert snapshot.prepared_count == {"coordinator": 2}
    assert snapshot.prepared_oldest == {"coordinator": 95.5}
    assert (snapshot.compensating_count, snapshot.compensating_oldest) == (3, 40.0)


def test_participants_report_prepared_transactions_but_not_the_saga_backlog():
    snapshot = Snapshot()

    collect_database(snapshot, "wallet", FakeEngine([SimpleNamespace(total=0, oldest=0)]))

    assert snapshot.prepared_count == {"wallet": 0}
    assert snapshot.compensating_count is None


def test_an_unreachable_database_is_down_and_publishes_no_prepared_series():
    snapshot = Snapshot()

    collect_database(snapshot, "wallet", FakeEngine(broken=True))

    assert snapshot.dependency_up == {"postgres-wallet": 0}
    assert snapshot.prepared_count == {} and snapshot.prepared_oldest == {}


# --- kafka collection --------------------------------------------------------------


class FakeKafka:
    """Stands in for both the admin client and the consumer."""

    def __init__(self, *, fail: bool = False, **_ignored) -> None:
        self.fail = fail

    async def start(self):
        if self.fail:
            raise ConnectionError("broker down")

    async def stop(self):
        return None

    async def describe_topics(self, topics):
        return [
            {"topic": topic, "error_code": 0, "partitions": [{"partition": 0}]} for topic in topics
        ]

    async def end_offsets(self, partitions):
        return {tp: 10 for tp in partitions}

    async def list_consumer_group_offsets(self, group):
        return {TopicPartition("wallet.commands", 0): SimpleNamespace(offset=4)}


def run_kafka(snapshot: Snapshot, **kwargs) -> None:
    groups = {"wallet-saga": ("wallet.commands",)}
    asyncio.run(
        collect_kafka(
            snapshot,
            "unused:9092",
            groups,
            admin_factory=lambda **_: FakeKafka(**kwargs),
            consumer_factory=lambda **_: FakeKafka(**kwargs),
        )
    )


def test_kafka_lag_is_recorded_per_group_and_topic():
    snapshot = Snapshot()

    run_kafka(snapshot)

    assert snapshot.kafka_lag == {("wallet-saga", "wallet.commands"): 6}
    assert snapshot.dependency_up == {"kafka": 1}


def test_an_unreachable_broker_is_down_and_reports_no_lag():
    snapshot = Snapshot()

    run_kafka(snapshot, fail=True)

    assert snapshot.dependency_up == {"kafka": 0}
    assert snapshot.kafka_lag == {}


# --- publishing --------------------------------------------------------------------


def test_a_series_that_disappears_is_removed_not_frozen():
    metrics = Metrics(CollectorRegistry())
    first = Snapshot(prepared_count={"wallet": 4}, prepared_oldest={"wallet": 90.0})
    metrics.publish(first)
    assert value(metrics, "ledgermesh_2pc_prepared_transactions", service="wallet") == 4

    metrics.publish(Snapshot(dependency_up={"postgres-wallet": 0}))

    assert value(metrics, "ledgermesh_2pc_prepared_transactions", service="wallet") is None
    assert value(metrics, "ledgermesh_dependency_up", dependency="postgres-wallet") == 0


def test_an_unmeasured_saga_backlog_is_nan_not_zero():
    metrics = Metrics(CollectorRegistry())

    metrics.publish(Snapshot())

    sample = value(metrics, "ledgermesh_saga_compensating_redemptions")
    assert sample is not None and sample != sample  # NaN
