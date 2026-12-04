"""Two-replica checks for leader-gated Coordinator background work (LM-038)."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from uuid import uuid4

import pytest
from ledgermesh_messaging import EventEnvelope, TransientError

from services.coordinator.app.recovery import RecoveryWorker
from services.coordinator.app.saga import CoordinatorSagaResultHandler, SagaStarter


@dataclass
class FakeReplica:
    is_leader: bool


class RecoveryProbe:
    def __init__(self) -> None:
        self.calls = 0

    def run_once(self):
        self.calls += 1


def test_only_leader_replica_runs_2pc_recovery() -> None:
    replicas = [FakeReplica(is_leader=True), FakeReplica(is_leader=False)]
    probes = [RecoveryProbe(), RecoveryProbe()]
    workers = [
        RecoveryWorker(
            probe, interval_seconds=0.01, is_leader=lambda replica=replica: replica.is_leader
        )
        for replica, probe in zip(replicas, probes, strict=True)
    ]

    for worker in workers:
        worker.start()
    time.sleep(0.06)
    for worker in workers:
        worker.stop()

    assert [probe.calls > 0 for probe in probes] == [True, False]


class EmptyRows:
    def all(self):
        return []


class ScanSession:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    async def execute(self, _statement):
        return EmptyRows()


class SessionFactory:
    def __init__(self) -> None:
        self.opens = 0

    def __call__(self):
        self.opens += 1
        return ScanSession()


class NeverQuote:
    async def get_quote(self, _reward_id):
        raise AssertionError("there are no requested rows to quote")


class UnusedMachine:
    def start(self, *_args):
        raise AssertionError("there are no requested rows to start")


def test_only_leader_replica_scans_and_starts_sagas() -> None:
    async def check() -> None:
        replicas = [FakeReplica(is_leader=True), FakeReplica(is_leader=False)]
        factories = [SessionFactory(), SessionFactory()]
        starters = [
            SagaStarter(
                factory,
                NeverQuote(),
                UnusedMachine(),
                is_leader=lambda replica=replica: replica.is_leader,
            )
            for replica, factory in zip(replicas, factories, strict=True)
        ]

        assert [await starter.run_once() for starter in starters] == [0, 0]
        assert [factory.opens for factory in factories] == [1, 0]

    asyncio.run(check())


class SyncConnection:
    def connection(self):
        return self


class HandlerSession:
    def __init__(self) -> None:
        self.calls = 0

    async def run_sync(self, callback):
        self.calls += 1
        return callback(SyncConnection())


class ResultMachine:
    def __init__(self) -> None:
        self.calls = 0

    def handle_result(self, _connection, _envelope):
        self.calls += 1
        return []


def test_only_leader_replica_applies_saga_results() -> None:
    async def check() -> None:
        replicas = [FakeReplica(is_leader=True), FakeReplica(is_leader=False)]
        machines = [ResultMachine(), ResultMachine()]
        sessions = [HandlerSession(), HandlerSession()]
        handlers = [
            CoordinatorSagaResultHandler(
                machine,
                is_leader=lambda replica=replica: replica.is_leader,
            )
            for replica, machine in zip(replicas, machines, strict=True)
        ]
        envelope = EventEnvelope(
            event_type="wallet.points_deducted",
            transaction_id=uuid4(),
            correlation_id=uuid4(),
            aggregate_type="wallet",
            aggregate_id="leader-test-user",
            payload={},
        )

        await handlers[0](sessions[0], envelope)
        with pytest.raises(TransientError):
            await handlers[1](sessions[1], envelope)

        assert [machine.calls for machine in machines] == [1, 0]
        assert [session.calls for session in sessions] == [1, 0]

    asyncio.run(check())
