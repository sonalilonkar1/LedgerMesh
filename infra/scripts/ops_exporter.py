"""Publish the operational signals the alert rules need (LM-053).

    make metrics-ops

Prometheus already scrapes request, redemption, DLQ and invariant metrics. Four
alert signals are not produced by any service, so this exporter computes them
every ``--interval`` seconds and serves them on ``--port`` (default 9106):

* ``ledgermesh_2pc_prepared_transactions{service}`` and
  ``ledgermesh_2pc_oldest_prepared_age_seconds{service}``, from
  ``pg_prepared_xacts``. A PREPARED transaction holds row locks until the
  Coordinator decides, so its age is the stuck-2PC signal.
* ``ledgermesh_saga_compensating_redemptions`` and
  ``ledgermesh_saga_oldest_compensating_age_seconds``, from the Coordinator's
  ``redemptions`` table: the Saga compensation backlog.
* ``ledgermesh_kafka_consumer_lag{group,topic}``: end offset minus committed
  offset, summed over partitions, for every consumer group the project runs.
* ``ledgermesh_dependency_up{dependency}``: 1 when a database or the Kafka
  broker answered this cycle.

A cycle that cannot reach a dependency reports it as down and leaves that
dependency's other series out, so "unreachable" is never mistaken for "zero".
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from ledgermesh_messaging.topics import consumer_groups
from prometheus_client import CollectorRegistry, Gauge, start_http_server
from sqlalchemy import Engine, create_engine, text

from infra.scripts.db import SERVICES, database_url

logger = logging.getLogger(__name__)

PREPARED_QUERY = text(
    """
    SELECT count(*) AS total,
           coalesce(extract(epoch FROM now() - min(prepared)), 0) AS oldest
      FROM pg_prepared_xacts
     WHERE database = current_database()
    """
)
COMPENSATING_QUERY = text(
    """
    SELECT count(*) AS total,
           coalesce(extract(epoch FROM now() - min(updated_at)), 0) AS oldest
      FROM redemptions
     WHERE coordination_mode = 'saga' AND status = 'COMPENSATING'
    """
)

# 2PC participants hold PREPARED rows; the Coordinator database does too.
PREPARED_SERVICES = tuple(SERVICES)


@dataclass
class Snapshot:
    """One collection cycle. A missing key means "could not be measured"."""

    dependency_up: dict[str, int] = field(default_factory=dict)
    prepared_count: dict[str, int] = field(default_factory=dict)
    prepared_oldest: dict[str, float] = field(default_factory=dict)
    compensating_count: int | None = None
    compensating_oldest: float | None = None
    kafka_lag: dict[tuple[str, str], int] = field(default_factory=dict)


class Metrics:
    """The exported gauges, on their own registry so tests can build several."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()
        self.dependency_up = Gauge(
            "ledgermesh_dependency_up",
            "1 if the dependency answered this cycle, 0 if not.",
            ["dependency"],
            registry=self.registry,
        )
        self.prepared_count = Gauge(
            "ledgermesh_2pc_prepared_transactions",
            "Unresolved PREPARED transactions in the service database.",
            ["service"],
            registry=self.registry,
        )
        self.prepared_oldest = Gauge(
            "ledgermesh_2pc_oldest_prepared_age_seconds",
            "Age of the oldest unresolved PREPARED transaction (0 when there is none).",
            ["service"],
            registry=self.registry,
        )
        self.compensating_count = Gauge(
            "ledgermesh_saga_compensating_redemptions",
            "Saga redemptions currently in COMPENSATING.",
            registry=self.registry,
        )
        self.compensating_oldest = Gauge(
            "ledgermesh_saga_oldest_compensating_age_seconds",
            "Seconds since the longest-waiting COMPENSATING redemption last changed.",
            registry=self.registry,
        )
        self.kafka_lag = Gauge(
            "ledgermesh_kafka_consumer_lag",
            "Messages a consumer group has not yet committed on a topic.",
            ["group", "topic"],
            registry=self.registry,
        )

    def publish(self, snapshot: Snapshot) -> None:
        # Clear first so a series that vanished (service unreachable) disappears
        # instead of freezing at its last value.
        for gauge in (
            self.dependency_up,
            self.prepared_count,
            self.prepared_oldest,
            self.kafka_lag,
        ):
            gauge.clear()
        for dependency, up in snapshot.dependency_up.items():
            self.dependency_up.labels(dependency=dependency).set(up)
        for service, count in snapshot.prepared_count.items():
            self.prepared_count.labels(service=service).set(count)
        for service, age in snapshot.prepared_oldest.items():
            self.prepared_oldest.labels(service=service).set(age)
        for (group, topic), lag in snapshot.kafka_lag.items():
            self.kafka_lag.labels(group=group, topic=topic).set(lag)
        # The unlabelled gauges cannot be cleared; NaN is "not measured".
        self.compensating_count.set(
            float("nan") if snapshot.compensating_count is None else snapshot.compensating_count
        )
        self.compensating_oldest.set(
            float("nan") if snapshot.compensating_oldest is None else snapshot.compensating_oldest
        )


def engines_from_env(services: tuple[str, ...] = PREPARED_SERVICES) -> dict[str, Engine]:
    """One engine per service; ``<SERVICE>_DATABASE_URL`` overrides the local default."""
    return {
        service: create_engine(database_url(service), pool_pre_ping=True) for service in services
    }


def collect_database(snapshot: Snapshot, service: str, engine: Engine) -> None:
    """Record the PREPARED backlog and, for the Coordinator, the Saga backlog."""
    name = f"postgres-{service}"
    try:
        with engine.connect() as connection:
            prepared = connection.execute(PREPARED_QUERY).one()
            compensating = (
                connection.execute(COMPENSATING_QUERY).one() if service == "coordinator" else None
            )
    except Exception as error:  # a down database must not stop the other checks
        logger.warning("database check failed for %s: %s", service, type(error).__name__)
        snapshot.dependency_up[name] = 0
        return
    snapshot.dependency_up[name] = 1
    snapshot.prepared_count[service] = int(prepared.total)
    snapshot.prepared_oldest[service] = float(prepared.oldest)
    if compensating is not None:
        snapshot.compensating_count = int(compensating.total)
        snapshot.compensating_oldest = float(compensating.oldest)


def lag_for_group(
    committed: Mapping[object, int], end_offsets: Mapping[object, int], topics: set[str]
) -> dict[str, int]:
    """Sum ``end - committed`` per topic. A partition with no commit counts from 0."""
    lag = dict.fromkeys(sorted(topics), 0)
    for partition, end in end_offsets.items():
        topic = partition.topic  # type: ignore[attr-defined]
        if topic in lag:
            lag[topic] += max(end - committed.get(partition, 0), 0)
    return lag


async def collect_kafka(
    snapshot: Snapshot,
    bootstrap_servers: str,
    groups: Mapping[str, tuple[str, ...]],
    *,
    admin_factory: Callable[..., object] | None = None,
    consumer_factory: Callable[..., object] | None = None,
) -> None:
    """Record consumer-group lag. The factories replace the Kafka clients in tests."""
    from aiokafka import AIOKafkaConsumer, TopicPartition
    from aiokafka.admin import AIOKafkaAdminClient

    admin = (admin_factory or AIOKafkaAdminClient)(bootstrap_servers=bootstrap_servers)
    consumer = (consumer_factory or AIOKafkaConsumer)(
        bootstrap_servers=bootstrap_servers, group_id=None, enable_auto_commit=False
    )
    try:
        await asyncio.wait_for(consumer.start(), timeout=10)  # type: ignore[attr-defined]
        await asyncio.wait_for(admin.start(), timeout=10)  # type: ignore[attr-defined]
        # The consumer's own metadata cache is empty until it subscribes, so ask the
        # broker which partitions each topic has.
        wanted = sorted({topic for topics in groups.values() for topic in topics})
        described = await admin.describe_topics(wanted)  # type: ignore[attr-defined]
        partitions_of = {
            entry["topic"]: sorted(p["partition"] for p in entry.get("partitions", []))
            for entry in described
            if not entry.get("error_code")
        }
        for group, topics in groups.items():
            partitions = [
                TopicPartition(topic, partition)
                for topic in topics
                for partition in partitions_of.get(topic, ())
            ]
            if not partitions:
                continue  # topics not created yet: nothing to measure
            end = await consumer.end_offsets(partitions)  # type: ignore[attr-defined]
            offsets = await admin.list_consumer_group_offsets(group)  # type: ignore[attr-defined]
            committed = {tp: meta.offset for tp, meta in offsets.items()}
            for topic, lag in lag_for_group(committed, end, set(topics)).items():
                snapshot.kafka_lag[(group, topic)] = lag
        snapshot.dependency_up["kafka"] = 1
    except Exception as error:
        logger.warning("kafka check failed: %s", type(error).__name__)
        snapshot.dependency_up["kafka"] = 0
        snapshot.kafka_lag.clear()
    finally:
        for client in (consumer, admin):
            # Best-effort cleanup: a client that never started may refuse to stop.
            with contextlib.suppress(Exception):
                await client.stop()  # type: ignore[attr-defined]


def collect_once(
    engines: Mapping[str, Engine], bootstrap_servers: str, *, kafka: bool = True
) -> Snapshot:
    snapshot = Snapshot()
    for service, engine in engines.items():
        collect_database(snapshot, service, engine)
    if kafka:
        asyncio.run(collect_kafka(snapshot, bootstrap_servers, consumer_groups()))
    return snapshot


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--port", type=int, default=int(os.environ.get("OPS_EXPORTER_PORT", "9106"))
    )
    parser.add_argument("--interval", type=float, default=10.0)
    parser.add_argument(
        "--bootstrap-servers", default=os.environ.get("LM_KAFKA_BOOTSTRAP", "localhost:29092")
    )
    parser.add_argument("--no-kafka", action="store_true", help="skip the Kafka lag check")
    parser.add_argument(
        "--services",
        default=os.environ.get("OPS_SERVICES", ",".join(PREPARED_SERVICES)),
        help="comma-separated databases to check (staging has no identity database)",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO)
    metrics = Metrics()
    # prometheus_client serves the default registry; serve ours explicitly.
    start_http_server(args.port, registry=metrics.registry)
    services = tuple(name.strip() for name in args.services.split(",") if name.strip())
    unknown = sorted(set(services) - set(PREPARED_SERVICES))
    if unknown:
        parser.error(f"unknown service(s): {', '.join(unknown)}")
    engines = engines_from_env(services)
    logger.info("serving operational metrics on :%d every %gs", args.port, args.interval)
    while True:
        started = time.monotonic()
        metrics.publish(collect_once(engines, args.bootstrap_servers, kafka=not args.no_kafka))
        time.sleep(max(args.interval - (time.monotonic() - started), 0.5))


if __name__ == "__main__":
    main()
