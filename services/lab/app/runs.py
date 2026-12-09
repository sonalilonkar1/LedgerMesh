"""Run records and the one-at-a-time run store (LM-058).

Only one scenario runs at a time on the whole stack, and a new one can start
only after a cooldown. Runs are kept in memory (the last ``KEEP_RUNS``): the
lab is a demo tool, and its evidence is the transactions themselves, which
stay in the service databases.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from services.lab.app.registry import Scenario

KEEP_RUNS = 50
COOLDOWN_SECONDS = 30

# What a run can be:
# - passed: every behaviour check held and a fresh invariant check found nothing;
# - unverified: the behaviour checks held, but no invariant check that started
#   after the run was available, so it is not full evidence;
# - failed: the fault was injected and a check did not hold;
# - error: the run could not be carried out (for example Kafka was
#   unreachable), so it proves nothing either way.
RUNNING, PASSED, UNVERIFIED, FAILED, ERROR = "running", "passed", "unverified", "failed", "error"
FINAL = frozenset({PASSED, UNVERIFIED, FAILED, ERROR})

SUCCESS_STATUSES = frozenset({"COMMITTED", "COMPLETED"})
FAILURE_STATUSES = frozenset({"ABORTED", "FAILED", "COMPENSATED"})
TERMINAL_STATUSES = SUCCESS_STATUSES | FAILURE_STATUSES


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def new_run_id(scenario_id: str) -> str:
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{scenario_id}-{uuid.uuid4().hex[:6]}"


@dataclass
class Run:
    scenario: Scenario
    run_id: str
    started_at: str = field(default_factory=utc_now)
    started_monotonic: float = field(default_factory=time.monotonic)
    finished_at: str | None = None
    finished_monotonic: float | None = None
    state: str = RUNNING
    phase: str = "starting"
    steps: list[dict[str, str]] = field(default_factory=list)
    transactions: dict[str, dict[str, Any]] = field(default_factory=dict)
    fault: dict[str, Any] = field(default_factory=dict)
    checks: list[dict[str, Any]] = field(default_factory=list)
    summary: str = ""
    invariants: dict[str, Any] = field(default_factory=lambda: {"state": "pending"})
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    # ---- updates, called from the scenario thread -------------------------------

    def step(self, message: str, *, phase: str | None = None) -> None:
        with self._lock:
            if phase:
                self.phase = phase
            self.steps.append({"at": utc_now(), "message": message})

    def track(self, transaction: dict[str, Any], **extra: Any) -> None:
        """Add or update one transaction this run created."""
        with self._lock:
            key = str(transaction["transaction_id"])
            current = self.transactions.setdefault(key, {"transaction_id": key})
            current.update({k: v for k, v in transaction.items() if v is not None})
            current.update(extra)

    def record_fault(self, **details: Any) -> None:
        with self._lock:
            self.fault.update(details)

    def check(self, name: str, passed: bool, detail: str) -> None:
        with self._lock:
            self.checks.append({"name": name, "passed": bool(passed), "detail": detail})

    def set_invariants(self, result: dict[str, Any]) -> None:
        with self._lock:
            self.invariants = result

    def finish(self, state: str, summary: str) -> None:
        with self._lock:
            if self.state in FINAL:
                return
            self.state = state
            self.summary = summary
            self.phase = "finished"
            self.finished_at = utc_now()
            self.finished_monotonic = time.monotonic()

    # ---- reading ------------------------------------------------------------------

    @property
    def finished(self) -> bool:
        return self.state in FINAL

    def elapsed_seconds(self) -> float:
        end = self.finished_monotonic or time.monotonic()
        return round(end - self.started_monotonic, 1)

    def view(self) -> dict[str, Any]:
        with self._lock:
            return {
                "run_id": self.run_id,
                "scenario": self.scenario.view(),
                "coordination_mode": self.scenario.coordination_mode,
                "state": self.state,
                "phase": self.phase,
                "started_at": self.started_at,
                "finished_at": self.finished_at,
                "elapsed_seconds": self.elapsed_seconds(),
                "fault": dict(self.fault),
                "steps": list(self.steps),
                "transactions": [dict(t) for t in self.transactions.values()],
                "checks": list(self.checks),
                "summary": self.summary,
                "invariants": dict(self.invariants),
            }


class Busy(Exception):
    """Another run is in progress, or the cooldown has not passed."""

    def __init__(self, retry_after: int, detail: str) -> None:
        super().__init__(detail)
        self.retry_after = retry_after
        self.detail = detail


class RunStore:
    def __init__(
        self,
        *,
        cooldown_seconds: float = COOLDOWN_SECONDS,
        keep: int = KEEP_RUNS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.cooldown_seconds = cooldown_seconds
        self.keep = keep
        self.clock = clock
        self._lock = threading.Lock()
        self._runs: OrderedDict[str, Run] = OrderedDict()
        self._active: Run | None = None
        self._last_finished_at: float | None = None

    def start(self, scenario: Scenario) -> Run:
        """Register a new run, or raise ``Busy``. The caller then executes it."""
        with self._lock:
            if self._active is not None and not self._active.finished:
                remaining = scenario.timeout_seconds
                raise Busy(
                    remaining,
                    f"Scenario {self._active.scenario.id} is still running "
                    f"(run {self._active.run_id}). Only one scenario runs at a time.",
                )
            if self._active is not None and self._last_finished_at is None:
                self._last_finished_at = self.clock()
            if self._last_finished_at is not None:
                wait = self.cooldown_seconds - (self.clock() - self._last_finished_at)
                if wait > 0:
                    raise Busy(
                        int(wait) + 1,
                        "The stack is settling after the last scenario. Please wait a moment.",
                    )
            run = Run(scenario=scenario, run_id=new_run_id(scenario.id))
            self._active = run
            self._last_finished_at = None
            self._runs[run.run_id] = run
            while len(self._runs) > self.keep:
                self._runs.popitem(last=False)
            return run

    def finished(self, run: Run) -> None:
        """Mark the end of the active run; the cooldown starts now."""
        with self._lock:
            if self._active is run:
                self._last_finished_at = self.clock()

    def get(self, run_id: str) -> Run | None:
        with self._lock:
            return self._runs.get(run_id)

    def recent(self) -> list[Run]:
        with self._lock:
            return list(reversed(self._runs.values()))

    @property
    def active(self) -> Run | None:
        with self._lock:
            return self._active if self._active and not self._active.finished else None
