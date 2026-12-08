"""Capture and replay the lab's own Kafka messages (LM-058).

The same technique as the load harness's ``duplicate`` and ``reorder`` faults
(tests/load/events.py, LM-035), narrowed for a shared, public stack:

- The capture reads one fixed topic from its end, with no consumer group, so it
  cannot disturb the real workers.
- It keeps only messages whose Kafka key is the lab's own aggregate (the lab
  wallet on ``wallet.commands``, the lab reward on ``catalog.commands``), so a
  guest's message is never copied.
- A copy keeps the original bytes, key and headers, including the event id:
  exactly what a producer retry or a replay would deliver.
- ``wait_consumed`` asks Kafka what the topic's consumer group has committed, so
  the run knows the copies were read (and discarded) before it checks effects.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import uuid
from dataclasses import dataclass

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from ledgermesh_messaging import EnvelopeError, EventEnvelope
from ledgermesh_messaging.kafka import create_producer
from ledgermesh_messaging.topics import CATALOG_COMMANDS, WALLET_COMMANDS

# The only topics a lab run may touch, with the group that consumes each.
TOPICS = {
    WALLET_COMMANDS.name: WALLET_COMMANDS.consumer_group,
    CATALOG_COMMANDS.name: CATALOG_COMMANDS.consumer_group,
}
POLL_SECONDS = 0.25


class ReplayError(RuntimeError):
    """The fault could not be carried out; the run proves nothing."""


@dataclass(frozen=True)
class Captured:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes
    headers: tuple[tuple[str, bytes], ...]
    event_id: str
    event_type: str
    transaction_id: str

    def summary(self) -> dict[str, object]:
        return {
            "topic": self.topic,
            "partition": self.partition,
            "offset": self.offset,
            "event_id": self.event_id,
            "event_type": self.event_type,
            "transaction_id": self.transaction_id,
        }


def bootstrap_servers() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")


class KafkaReplay:
    """One capture on one topic for one key. Use as a context manager."""

    def __init__(self, topic: str, key: str) -> None:
        if topic not in TOPICS:
            raise ReplayError(f"the lab may not touch topic {topic!r}")
        self.topic = topic
        self.key = key.encode()
        self._loop = asyncio.new_event_loop()
        self._consumer: AIOKafkaConsumer | None = None
        self._producer = None
        self._admin: AIOKafkaAdminClient | None = None
        self._captured: list[Captured] = []

    def __enter__(self) -> KafkaReplay:
        self._loop.run_until_complete(self._start())
        return self

    def __exit__(self, *_exc: object) -> None:
        self._loop.run_until_complete(self._close())
        self._loop.close()

    def wait_for(self, count: int, timeout_seconds: float) -> list[Captured]:
        """The first ``count`` messages with the lab's key, oldest first."""
        return self._loop.run_until_complete(self._wait_for(count, timeout_seconds))

    def replay(self, messages: list[Captured]) -> list[dict[str, object]]:
        """Publish copies in the given order; returns where each copy landed."""
        return self._loop.run_until_complete(self._replay(messages))

    def wait_consumed(self, copies: list[dict[str, object]], timeout_seconds: float) -> str:
        """Wait until the topic's consumer group committed past every copy."""
        return self._loop.run_until_complete(self._wait_consumed(copies, timeout_seconds))

    # ---- async internals ---------------------------------------------------------

    async def _start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=bootstrap_servers(),
            group_id=None,
            enable_auto_commit=False,
            auto_offset_reset="latest",
            client_id=f"lm058-lab-{uuid.uuid4().hex[:8]}",
        )
        await self._consumer.start()
        await self._consumer.seek_to_end()
        # seek_to_end is lazy; resolving the position now pins "from here on".
        for partition in self._consumer.assignment():
            await self._consumer.position(partition)

    async def _wait_for(self, count: int, timeout_seconds: float) -> list[Captured]:
        assert self._consumer is not None
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_seconds
        while len(self._captured) < count:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise ReplayError(
                    f"only {len(self._captured)} of {count} lab messages appeared on "
                    f"{self.topic} within {timeout_seconds:g}s"
                )
            try:
                record = await asyncio.wait_for(
                    self._consumer.getone(), timeout=min(POLL_SECONDS, remaining)
                )
            except TimeoutError:
                continue
            if record.key == self.key:
                self._captured.append(_capture(record))
        return self._captured[:count]

    async def _replay(self, messages: list[Captured]) -> list[dict[str, object]]:
        if self._producer is None:
            self._producer = create_producer(bootstrap_servers())
            await self._producer.start()
        copies = []
        for message in messages:
            sent = await self._producer.send_and_wait(
                message.topic, value=message.value, key=message.key, headers=list(message.headers)
            )
            copies.append(
                {
                    "partition": sent.partition,
                    "offset": sent.offset,
                    "copy_of_offset": message.offset,
                    "event_id": message.event_id,
                    "event_type": message.event_type,
                    "transaction_id": message.transaction_id,
                }
            )
        return copies

    async def _wait_consumed(self, copies: list[dict[str, object]], timeout_seconds: float) -> str:
        group = TOPICS[self.topic]
        assert group is not None
        if self._admin is None:
            self._admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers())
            await self._admin.start()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_seconds
        while True:
            committed = await self._admin.list_consumer_group_offsets(group)
            waiting = [
                copy
                for copy in copies
                if (tp := TopicPartition(self.topic, int(copy["partition"]))) not in committed
                or committed[tp].offset <= int(copy["offset"])
            ]
            if not waiting:
                return group
            if loop.time() >= deadline:
                raise ReplayError(
                    f"{len(waiting)} of {len(copies)} copies were not consumed by {group} "
                    f"within {timeout_seconds:g}s"
                )
            await asyncio.sleep(POLL_SECONDS)

    async def _close(self) -> None:
        # Closing must never hide the run's own result.
        for client in (self._consumer, self._producer):
            if client is not None:
                with contextlib.suppress(Exception):
                    await client.stop()
        if self._admin is not None:
            with contextlib.suppress(Exception):
                await self._admin.close()


def _capture(record) -> Captured:
    try:
        envelope = EventEnvelope.from_bytes(record.value)
    except EnvelopeError as error:
        raise ReplayError(f"{record.topic}@{record.offset} is not an envelope: {error}") from error
    return Captured(
        topic=record.topic,
        partition=record.partition,
        offset=record.offset,
        key=record.key,
        value=record.value,
        headers=tuple((name, value) for name, value in record.headers or ()),
        event_id=str(envelope.event_id),
        event_type=str(getattr(envelope, "event_type", "")),
        transaction_id=str(envelope.transaction_id),
    )
