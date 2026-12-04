"""Duplicate and out-of-order Kafka event injection for the load harness (LM-035).

These faults act on messages the running Saga already sent, not on a service:

    duplicate:<topic>@start+length   publish the next message seen on <topic> a second time
    reorder:<topic>@start+length     publish two messages with one key again, newer one first

A temporary consumer, with no consumer group so it cannot disturb the real workers,
watches the topic from the fault's start. It keeps the first message (``duplicate``)
or the first two with the same key (``reorder``) and publishes copies of them. A copy
keeps the original ``event_id``, transaction ID, topic, key, headers and bytes, so it
is exactly what a producer retry, a rebalance or a replay could deliver. The receiving
inbox must discard it, and the invariant checker run after the experiment must find
no duplicate business effect and no second terminal outcome.

``length`` is how long the injector waits for the messages to appear; if they do not,
the fault failed and the run is invalid. The reordered copies are copies of messages
that were already delivered once, so they arrive after the original pair: this tests
how consumers treat an old message that shows up again after newer ones, which a real
holding-back proxy (Toxiproxy, not implemented yet) would extend.

The Kafka clients are always closed in ``cleanup``, also when injection failed.
"""

from __future__ import annotations

import asyncio
import os
import threading
import uuid
from dataclasses import dataclass

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import KafkaError
from ledgermesh_messaging import EnvelopeError, EventEnvelope
from ledgermesh_messaging.kafka import create_producer
from ledgermesh_messaging.topics import MAIN_TOPICS

# kind -> how many captured messages it needs
EVENT_KINDS = {"duplicate": 1, "reorder": 2}
EVENT_TOPICS = tuple(topic.name for topic in MAIN_TOPICS)
POLL_SECONDS = 0.25
# A busy consumer can lag well behind the topic, and a copy waits in line behind the backlog.
CONSUMED_WAIT_SECONDS = 90.0

# The consumer group that reads each topic. Several workers can share one group (the
# Coordinator also runs a Saga worker in Compose), so the check asks Kafka what the group
# has committed instead of asking one worker's metrics.
CONSUMER_GROUPS = {topic.name: topic.consumer_group for topic in MAIN_TOPICS}


class EventFaultError(RuntimeError):
    """The event fault could not be carried out."""


@dataclass(frozen=True)
class CapturedMessage:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes
    headers: tuple[tuple[str, bytes], ...]
    event_id: str
    transaction_id: str

    def summary(self) -> dict[str, object]:
        return {
            "topic": self.topic,
            "partition": self.partition,
            "offset": self.offset,
            "event_id": self.event_id,
            "transaction_id": self.transaction_id,
        }


def bootstrap_servers() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")


def make_consumer(topic: str) -> AIOKafkaConsumer:
    # No group: the injector only reads, never commits, and is invisible to the workers.
    return AIOKafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers(),
        group_id=None,
        enable_auto_commit=False,
        auto_offset_reset="latest",
        client_id=f"lm035-event-fault-{uuid.uuid4().hex[:8]}",
    )


def make_producer() -> AIOKafkaProducer:
    return create_producer(bootstrap_servers())


def make_admin() -> AIOKafkaAdminClient:
    return AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers())


def pick(kind: str, captured: list[CapturedMessage]) -> list[CapturedMessage] | None:
    """The messages a fault needs, oldest first, or None while they are not all there."""
    if kind == "duplicate":
        return captured[:1] or None
    by_key: dict[bytes | None, list[CapturedMessage]] = {}
    for message in captured:
        by_key.setdefault(message.key, []).append(message)
        if len(by_key[message.key]) == EVENT_KINDS[kind]:
            return by_key[message.key]
    return None


def replay_order(kind: str, picked: list[CapturedMessage]) -> list[CapturedMessage]:
    """Publishing order of the copies: as seen for duplicate, newest first for reorder."""
    return list(picked) if kind == "duplicate" else list(reversed(picked))


class EventFault:
    """One injection. ``inject`` captures and replays; ``cleanup`` closes the clients."""

    def __init__(
        self, kind: str, topic: str, window_seconds: float, stop: threading.Event | None = None
    ) -> None:
        if kind not in EVENT_KINDS:
            raise EventFaultError(f"unknown event fault {kind!r}")
        if topic not in EVENT_TOPICS:
            raise EventFaultError(f"unknown topic {topic!r}; choose from {', '.join(EVENT_TOPICS)}")
        self.kind = kind
        self.topic = topic
        self.window_seconds = window_seconds
        self._stop = stop or threading.Event()
        self._loop = asyncio.new_event_loop()
        self._consumer: AIOKafkaConsumer | None = None
        self._producer: AIOKafkaProducer | None = None
        self._admin: AIOKafkaAdminClient | None = None

    def inject(self) -> dict[str, object]:
        """Watch the topic, publish the copies and describe what was done."""
        return self._loop.run_until_complete(self._inject())

    def cleanup(self) -> list[str]:
        """Close every client and the event loop. Returns what could not be closed."""
        problems = self._loop.run_until_complete(self._close())
        self._loop.close()
        return problems

    async def _inject(self) -> dict[str, object]:
        self._consumer = make_consumer(self.topic)
        await self._consumer.start()
        await self._consumer.seek_to_end()  # only messages sent from now on
        self._producer = make_producer()
        await self._producer.start()

        captured = await self._capture()
        picked = pick(self.kind, captured)
        if picked is None:
            raise EventFaultError(
                f"{self.kind} on {self.topic}: not enough messages arrived within "
                f"{self.window_seconds:g}s (saw {len(captured)})"
            )
        copies = replay_order(self.kind, picked)
        published = []
        for message in copies:
            sent = await self._producer.send_and_wait(
                message.topic,
                value=message.value,
                key=message.key,
                headers=list(message.headers),
            )
            published.append((TopicPartition(sent.topic, sent.partition), sent.offset))
        details: dict[str, object] = {
            "topic": self.topic,
            "captured": [message.summary() for message in picked],
            "replayed_event_ids": [message.event_id for message in copies],
            "replayed_transaction_ids": [message.transaction_id for message in copies],
            "copy_offsets": [[tp.partition, offset] for tp, offset in published],
        }
        try:
            details.update(await self._confirm_consumed(published))
        except EventFaultError as error:
            ids = ", ".join(f"{m.event_id} (transaction {m.transaction_id})" for m in copies)
            raise EventFaultError(f"{error}; copied {ids}") from error
        return details

    async def _confirm_consumed(
        self, published: list[tuple[TopicPartition, int]]
    ) -> dict[str, object]:
        """Wait until the topic's consumer group has committed past every copy.

        The original of each copy is earlier on the same partition, so a group that has
        committed past the copy has already processed the original and discarded the copy.
        """
        group = CONSUMER_GROUPS[self.topic]
        self._admin = make_admin()
        await self._admin.start()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + CONSUMED_WAIT_SECONDS
        while True:
            committed = await self._admin.list_consumer_group_offsets(group)
            waiting = [
                (tp, offset)
                for tp, offset in published
                if tp not in committed or committed[tp].offset <= offset
            ]
            if not waiting:
                return {"consumer_group": group, "copies_consumed": len(published)}
            if loop.time() >= deadline:
                raise EventFaultError(
                    f"{len(waiting)} of {len(published)} copies on {self.topic} were not consumed "
                    f"by group {group} within {CONSUMED_WAIT_SECONDS:g}s"
                )
            await asyncio.sleep(POLL_SECONDS)

    async def _capture(self) -> list[CapturedMessage]:
        assert self._consumer is not None
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.window_seconds
        captured: list[CapturedMessage] = []
        while pick(self.kind, captured) is None:
            if self._stop.is_set():
                raise EventFaultError(f"{self.kind} on {self.topic}: the load ended first")
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            try:
                record = await asyncio.wait_for(
                    self._consumer.getone(), timeout=min(POLL_SECONDS, remaining)
                )
            except TimeoutError:
                continue
            captured.append(_capture(record))
        return captured

    async def _close(self) -> list[str]:
        problems = []
        for name, client in (
            ("consumer", self._consumer),
            ("producer", self._producer),
            ("admin", self._admin),
        ):
            if client is None:
                continue
            try:
                await (client.close() if name == "admin" else client.stop())
            except (KafkaError, OSError, RuntimeError) as error:
                problems.append(f"{name} did not close: {error}")
        self._consumer = self._producer = self._admin = None
        return problems


def _capture(record) -> CapturedMessage:
    try:
        envelope = EventEnvelope.from_bytes(record.value)
    except EnvelopeError as error:
        raise EventFaultError(
            f"{record.topic}@{record.offset} is not an envelope: {error}"
        ) from error
    return CapturedMessage(
        topic=record.topic,
        partition=record.partition,
        offset=record.offset,
        key=record.key,
        value=record.value,
        headers=tuple((name, value) for name, value in record.headers or ()),
        event_id=str(envelope.event_id),
        transaction_id=str(envelope.transaction_id),
    )


__all__ = ["EVENT_KINDS", "EVENT_TOPICS", "EventFault", "EventFaultError"]
