"""Tests for duplicate and out-of-order event injection (LM-035)."""

import asyncio
import json
import threading
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest
from aiokafka import TopicPartition
from ledgermesh_messaging import EventEnvelope

from tests.load import events as event_module
from tests.load import run as run_module
from tests.load.events import EventFault, EventFaultError
from tests.load.faults import FaultError, FaultRunner, FaultSpec

TOPIC = "wallet.commands"


def message(transaction_id=None, key="wallet-alice", offset=0, **headers):
    """A record as the consumer would return it, with a real envelope inside."""
    envelope = EventEnvelope(
        event_type="wallet.deduct",
        transaction_id=transaction_id or uuid4(),
        correlation_id=uuid4(),
        aggregate_type="wallet",
        aggregate_id=key,
        workflow_step=1,
    )
    return SimpleNamespace(
        topic=TOPIC,
        partition=3,
        offset=offset,
        key=key.encode(),
        value=envelope.to_bytes(),
        headers=[(name, value.encode()) for name, value in headers.items()],
        envelope=envelope,
    )


class FakeConsumer:
    def __init__(self, records, fail_on_start=False):
        self.records = list(records)
        self.stopped = False
        self.fail_on_start = fail_on_start

    async def start(self):
        if self.fail_on_start:
            raise OSError("broker unreachable")

    async def seek_to_end(self):
        pass

    async def getone(self):
        if self.records:
            return self.records.pop(0)
        await asyncio.sleep(10)  # nothing arrives; the injector's own timeout fires first

    async def stop(self):
        self.stopped = True


class FakeProducer:
    def __init__(self, fail_to_stop=False):
        self.sent = []
        self.stopped = False
        self.fail_to_stop = fail_to_stop

    async def start(self):
        pass

    async def send_and_wait(self, topic, value=None, key=None, headers=None, **_):
        self.sent.append(SimpleNamespace(topic=topic, value=value, key=key, headers=headers))
        return SimpleNamespace(topic=topic, partition=3, offset=100 + len(self.sent))

    async def stop(self):
        if self.fail_to_stop:
            raise RuntimeError("close failed")
        self.stopped = True


class FakeAdmin:
    """Reports what the consumer group has committed for the copies the producer sent."""

    def __init__(self, state):
        self.state = state
        self.closed = False

    async def start(self):
        pass

    async def list_consumer_group_offsets(self, group):
        self.state.group = group
        if not self.state.group_commits:
            return {}
        # a group that has processed everything published so far
        return {
            TopicPartition(TOPIC, 3): SimpleNamespace(
                offset=100 + len(self.state.producer.sent) + 1
            )
        }

    async def close(self):
        self.closed = True


@pytest.fixture
def kafka(monkeypatch):
    """Fake clients; set ``records`` before a fault runs."""
    state = SimpleNamespace(records=[], consumer=None, producer=None, fail_on_start=False)

    def consumer(topic):
        state.consumer = FakeConsumer(state.records, state.fail_on_start)
        return state.consumer

    def producer():
        state.producer = FakeProducer(getattr(state, "fail_to_stop", False))
        return state.producer

    def admin():
        state.admin = FakeAdmin(state)
        return state.admin

    state.group_commits = True  # False: the group never commits past the copies
    state.admin = None
    monkeypatch.setattr(event_module, "make_consumer", consumer)
    monkeypatch.setattr(event_module, "make_producer", producer)
    monkeypatch.setattr(event_module, "make_admin", admin)
    monkeypatch.setattr(event_module, "CONSUMED_WAIT_SECONDS", 0.5)
    return state


def inject(kind, window=1.0):
    fault = EventFault(kind, TOPIC, window)
    details = fault.inject()
    return fault, details


# --- the injector -------------------------------------------------------------------


def test_a_duplicate_keeps_the_original_event_id_key_headers_and_bytes(kafka):
    original = message(trace="abc", attempt="1")
    kafka.records = [original, message()]

    fault, details = inject("duplicate")
    fault.cleanup()

    [copy] = kafka.producer.sent
    assert copy.topic == TOPIC
    assert copy.value == original.value  # the same bytes, so the same event_id
    assert copy.key == original.key
    assert copy.headers == original.headers
    assert details["replayed_event_ids"] == [str(original.envelope.event_id)]
    assert details["replayed_transaction_ids"] == [str(original.envelope.transaction_id)]


def test_a_reorder_publishes_the_newer_message_before_the_older_one(kafka):
    older, other, newer = message(offset=1), message(key="wallet-bob"), message(offset=2)
    kafka.records = [older, other, newer]  # the pair is the two messages with one key

    fault, details = inject("reorder")
    fault.cleanup()

    assert [copy.value for copy in kafka.producer.sent] == [newer.value, older.value]
    assert details["replayed_event_ids"] == [
        str(newer.envelope.event_id),
        str(older.envelope.event_id),
    ]
    assert [item["offset"] for item in details["captured"]] == [1, 2]  # as first seen


def test_a_reorder_needs_two_messages_with_the_same_key(kafka):
    kafka.records = [message(key="wallet-a"), message(key="wallet-b")]
    fault = EventFault("reorder", TOPIC, 0.5)
    with pytest.raises(EventFaultError, match="not enough messages"):
        fault.inject()
    fault.cleanup()
    assert kafka.producer.sent == []


def test_nothing_is_replayed_when_no_message_arrives(kafka):
    fault = EventFault("duplicate", TOPIC, 0.3)
    with pytest.raises(EventFaultError, match="not enough messages"):
        fault.inject()
    fault.cleanup()
    assert kafka.producer.sent == []


def test_the_clients_are_closed_after_a_normal_run_and_after_a_failure(kafka):
    kafka.records = [message()]
    fault, _details = inject("duplicate")
    assert fault.cleanup() == []
    assert kafka.consumer.stopped and kafka.producer.stopped

    kafka.records = []
    fault = EventFault("duplicate", TOPIC, 0.2)
    with pytest.raises(EventFaultError):
        fault.inject()
    assert fault.cleanup() == []
    assert kafka.consumer.stopped and kafka.producer.stopped


def test_a_client_that_will_not_close_is_reported(kafka):
    kafka.records = [message()]
    kafka.fail_to_stop = True
    fault, _details = inject("duplicate")
    assert any("producer did not close" in problem for problem in fault.cleanup())


def test_the_injector_gives_up_when_the_load_ends(kafka):
    stop = threading.Event()
    stop.set()
    fault = EventFault("duplicate", TOPIC, 30, stop)
    with pytest.raises(EventFaultError, match="load ended"):
        fault.inject()
    fault.cleanup()


# --- scheduling and the run record ----------------------------------------------------


def test_event_faults_parse_with_a_topic_target():
    spec = FaultSpec.parse(f"duplicate:{TOPIC}@10s+5s")
    assert (spec.kind, spec.target, spec.start, spec.length) == ("duplicate", TOPIC, 10, 5)
    assert str(spec) == f"duplicate:{TOPIC}@10s+5s"


@pytest.mark.parametrize("text", ["duplicate:wallet@1s+1s", "reorder:nowhere.topic@1s+1s"])
def test_an_event_fault_needs_a_real_topic(text):
    with pytest.raises(FaultError, match="acts on a topic"):
        FaultSpec.parse(text)


def test_a_service_fault_still_needs_a_service():
    with pytest.raises(FaultError, match="unknown target"):
        FaultSpec.parse(f"kill:{TOPIC}@1s+1s")


def run_fault(tmp_path, text, run_id="run-7"):
    runner = FaultRunner([FaultSpec.parse(text)], tmp_path / "faults.jsonl", time.time(), run_id)
    runner.start()
    for thread in runner._threads:
        thread.join(timeout=10)
    log = [json.loads(line) for line in (tmp_path / "faults.jsonl").read_text().splitlines()]
    return runner, log


def test_a_replay_is_logged_with_a_fault_id_topic_event_and_transaction(tmp_path, kafka):
    original = message()
    kafka.records = [original]

    runner, log = run_fault(tmp_path, f"duplicate:{TOPIC}@0s+1s")

    assert runner.problems == []
    inject_line, cleanup_line = log
    assert inject_line["event"] == "inject" and inject_line["ok"] is True
    assert inject_line["fault_id"] == f"run-7-0-duplicate-{TOPIC}"
    assert inject_line["topic"] == TOPIC
    assert inject_line["replayed_event_ids"] == [str(original.envelope.event_id)]
    assert inject_line["replayed_transaction_ids"] == [str(original.envelope.transaction_id)]
    assert "issued_offset_seconds" in inject_line and "time" in inject_line
    assert cleanup_line["event"] == "cleanup" and cleanup_line["clients_closed"] is True
    assert cleanup_line["fault_id"] == inject_line["fault_id"]


def test_the_run_is_invalid_when_no_message_could_be_replayed(tmp_path, kafka):
    runner, log = run_fault(tmp_path, f"duplicate:{TOPIC}@0s+0.3s")
    assert any("could not be injected" in problem for problem in runner.problems)
    assert log[0]["ok"] is False and "not enough messages" in log[0]["error"]
    assert log[1]["event"] == "cleanup" and log[1]["clients_closed"] is True  # still cleaned up


def test_the_run_is_invalid_when_kafka_cannot_be_reached(tmp_path, kafka):
    kafka.fail_on_start = True
    runner, log = run_fault(tmp_path, f"duplicate:{TOPIC}@0s+1s")
    assert any("could not be injected" in problem for problem in runner.problems)
    assert log[-1]["event"] == "cleanup"


def test_the_run_is_invalid_when_a_client_cannot_be_closed(tmp_path, kafka):
    kafka.records = [message()]
    kafka.fail_to_stop = True
    runner, log = run_fault(tmp_path, f"duplicate:{TOPIC}@0s+1s")
    assert any("left Kafka clients open" in problem for problem in runner.problems)
    assert log[-1]["ok"] is False and log[-1]["clients_closed"] is False


def test_event_faults_are_refused_outside_saga_mode(monkeypatch):
    monkeypatch.setattr(
        "sys.argv",
        ["run", "--mode", "two_phase_commit", "--fault", f"duplicate:{TOPIC}@5s+5s"],
    )
    with pytest.raises(SystemExit, match="use --mode saga"):
        run_module.main()


# --- confirming that the consumer group processed the copies ---------------------------


def test_the_consumer_group_is_asked_what_it_committed(kafka):
    kafka.records = [message(offset=1), message(offset=2)]
    fault, details = inject("reorder")
    assert fault.cleanup() == []
    assert kafka.group == "wallet-saga"
    assert details["consumer_group"] == "wallet-saga" and details["copies_consumed"] == 2
    assert details["copy_offsets"] == [[3, 101], [3, 102]]
    assert kafka.admin.closed


def test_a_copy_the_group_never_commits_past_invalidates_the_run(tmp_path, kafka):
    kafka.records = [message()]
    kafka.group_commits = False
    runner, log = run_fault(tmp_path, f"duplicate:{TOPIC}@0s+1s")
    assert any("were not consumed by group wallet-saga" in problem for problem in runner.problems)
    assert log[0]["ok"] is False and "copied" in log[0]["error"]  # names the event and transaction
    assert log[1]["clients_closed"] is True


def test_every_topic_has_a_consumer_group():
    assert set(event_module.CONSUMER_GROUPS) == set(event_module.EVENT_TOPICS)
    assert all(event_module.CONSUMER_GROUPS.values())
    assert event_module.CONSUMER_GROUPS["wallet.results"] == "coordinator-saga"
