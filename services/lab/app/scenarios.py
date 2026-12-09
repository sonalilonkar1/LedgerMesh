"""What each failure scenario does and how its result is judged (LM-058).

Every run uses a fresh guest-format wallet (1,000 points) and the lab-only
rewards, so it never touches a visitor's wallet or the public demo rewards.
A run ends in one of three states:

- ``passed``: every check of the expected behaviour held;
- ``failed``: the fault was injected, but a check did not hold;
- ``error``: the fault could not be carried out (Kafka unreachable, no leader,
  and so on), so the run is not evidence either way.

After the scenario, the run waits for an invariant check that started after
the scenario ended. Only that result is shown as ``fresh``.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Protocol

from services.lab.app.clients import (
    CatalogClient,
    CoordinatorPool,
    InvariantProbe,
    UpstreamError,
    WalletClient,
    new_lab_user,
    new_trace,
    trace_url,
)
from services.lab.app.kafka_replay import Captured, KafkaReplay, ReplayError
from services.lab.app.registry import HEADPHONES, STICKER, Scenario
from services.lab.app.runs import (
    ERROR,
    FAILED,
    FAILURE_STATUSES,
    PASSED,
    SUCCESS_STATUSES,
    TERMINAL_STATUSES,
    UNVERIFIED,
    Run,
)

logger = logging.getLogger(__name__)

STARTING_POINTS = 1_000
STICKER_POINTS = 100
HEADPHONES_POINTS = 600
STEP_DOWN_HOLD_SECONDS = 30
INVARIANT_WAIT_SECONDS = 45
POLL_SECONDS = 1.0


class Replay(Protocol):
    def __enter__(self) -> Replay: ...
    def __exit__(self, *exc: object) -> None: ...
    def wait_for(self, count: int, timeout_seconds: float) -> list[Captured]: ...
    def replay(self, messages: list[Captured]) -> list[dict[str, object]]: ...
    def wait_consumed(self, copies: list[dict[str, object]], timeout_seconds: float) -> str: ...


@dataclass
class Lab:
    """Everything a scenario may touch. Tests pass fakes."""

    coordinators: CoordinatorPool
    wallet: WalletClient
    catalog: CatalogClient
    invariants: InvariantProbe
    replay: Callable[[str, str], Replay] = KafkaReplay
    sleep: Callable[[float], None] = time.sleep
    clock: Callable[[], float] = time.monotonic
    wall_clock: Callable[[], float] = time.time
    invariant_wait_seconds: float = INVARIANT_WAIT_SECONDS

    @classmethod
    def from_environment(cls) -> Lab:
        return cls(
            coordinators=CoordinatorPool.from_environment(),
            wallet=WalletClient.from_environment(),
            catalog=CatalogClient.from_environment(),
            invariants=InvariantProbe.from_environment(),
        )


class ScenarioFailed(Exception):
    """Raised by a scenario to end with ``error`` and a readable reason."""


@dataclass
class Context:
    run: Run
    lab: Lab
    deadline: float
    transactions: list[str] = field(default_factory=list)

    def remaining(self, cap: float | None = None) -> float:
        left = max(0.0, self.deadline - self.lab.clock())
        return min(left, cap) if cap is not None else left

    # ---- shared steps -------------------------------------------------------------

    def new_wallet(self) -> str:
        user = new_lab_user()
        wallet = self.lab.wallet.create_lab_wallet(user)
        self.run.record_fault(lab_user=user)
        self.run.step(f"Created lab wallet {user} with {wallet['available_points']} points")
        return user

    def redeem(
        self, user: str, reward: str, *, label: str, only: str | None = None
    ) -> dict[str, Any]:
        trace = new_trace()
        node, created = self.lab.coordinators.create(
            {
                "user_id": user,
                "reward_id": reward,
                "quantity": 1,
                "coordination_mode": self.run.scenario.coordination_mode,
            },
            trace=trace,
            only=only,
        )
        transaction_id = str(created["transaction_id"])
        self.transactions.append(transaction_id)
        self.run.track(
            created,
            label=label,
            accepted_by=node,
            trace_id=trace.trace_id,
            trace_url=trace_url(trace.trace_id),
        )
        return created

    def wait_terminal(self, transaction_ids: list[str], cap: float = 90) -> dict[str, str]:
        """Poll until every transaction is final or time runs out; returns statuses."""
        statuses: dict[str, str] = {}
        deadline = self.lab.clock() + self.remaining(cap)
        while True:
            for transaction_id in transaction_ids:
                if statuses.get(transaction_id) in TERMINAL_STATUSES:
                    continue
                try:
                    body = self.lab.coordinators.redemption(transaction_id)
                except UpstreamError as error:
                    logger.warning("status read failed: %s", error)
                    continue
                statuses[transaction_id] = body["status"]
                self.run.track(body)
            if all(statuses.get(t) in TERMINAL_STATUSES for t in transaction_ids):
                return statuses
            if self.lab.clock() >= deadline:
                return statuses
            self.lab.sleep(POLL_SECONDS)

    def timeline(self, transaction_id: str) -> list[str]:
        steps = [t["to_status"] for t in self.lab.coordinators.transitions(transaction_id)]
        self.run.track({"transaction_id": transaction_id}, timeline=steps)
        return steps


# ---- scenarios ------------------------------------------------------------------------


def saga_duplicate(ctx: Context) -> None:
    run, lab = ctx.run, ctx.lab
    user = ctx.new_wallet()
    with lab.replay("wallet.commands", user) as replay:
        created = ctx.redeem(user, STICKER, label="redemption")
        run.step("Started a Saga redemption; watching wallet.commands", phase="capturing")
        (original,) = replay.wait_for(1, ctx.remaining(30))
        run.step(
            f"Captured {original.event_type} at offset {original.offset}; "
            "publishing an exact copy (same event id)",
            phase="injecting",
        )
        copies = replay.replay([original])
        run.record_fault(
            kind="duplicate",
            topic="wallet.commands",
            original=original.summary(),
            copies=copies,
        )
        group = replay.wait_consumed(copies, ctx.remaining(60))
        run.step(f"Consumer group {group} has read the copy", phase="settling")
    transaction_id = str(created["transaction_id"])
    status = ctx.wait_terminal([transaction_id]).get(transaction_id)
    steps = ctx.timeline(transaction_id)
    balance = lab.wallet.balance(user)
    run.check(
        "Redemption completed",
        status == "COMPLETED",
        f"final status {status or 'unknown'}",
    )
    run.check(
        "Points deducted exactly once",
        balance == STARTING_POINTS - STICKER_POINTS,
        f"balance {STARTING_POINTS} -> {balance} (one deduction = "
        f"{STARTING_POINTS - STICKER_POINTS})",
    )
    run.check(
        "No transition repeated",
        len(steps) == len(set(steps)),
        " -> ".join(steps),
    )


def saga_reorder(ctx: Context) -> None:
    run, lab = ctx.run, ctx.lab
    user = ctx.new_wallet()
    with lab.replay("catalog.commands", STICKER) as replay:
        first = ctx.redeem(user, STICKER, label="first")
        second = ctx.redeem(user, STICKER, label="second")
        run.step("Started two Saga redemptions; watching catalog.commands", phase="capturing")
        older, newer = replay.wait_for(2, ctx.remaining(45))
        ids = [str(first["transaction_id"]), str(second["transaction_id"])]
        statuses = ctx.wait_terminal(ids, cap=60)
        before = {t: ctx.timeline(t) for t in ids}
        run.step(
            f"Both reserve commands handled (offsets {older.offset}, {newer.offset}); "
            "publishing copies newest first",
            phase="injecting",
        )
        copies = replay.replay([newer, older])
        run.record_fault(
            kind="reorder",
            topic="catalog.commands",
            original=[older.summary(), newer.summary()],
            copies=copies,
        )
        group = replay.wait_consumed(copies, ctx.remaining(60))
        run.step(f"Consumer group {group} has read both copies", phase="settling")
    lab.sleep(3.0)  # give any (wrong) effect of the copies time to show
    after = {t: ctx.timeline(t) for t in ids}
    final = {t: lab.coordinators.redemption(t)["status"] for t in ids}
    balance = lab.wallet.balance(user)
    run.check(
        "Both redemptions completed",
        all(final[t] == "COMPLETED" for t in ids),
        ", ".join(f"{t[:8]}: {final[t]}" for t in ids),
    )
    run.check(
        "No state moved backward or repeated",
        all(after[t] == before[t] for t in ids) and all(statuses.get(t) == final[t] for t in ids),
        "timelines unchanged after the late copies",
    )
    run.check(
        "Points deducted once per redemption",
        balance == STARTING_POINTS - 2 * STICKER_POINTS,
        f"balance {STARTING_POINTS} -> {balance} (expected {STARTING_POINTS - 2 * STICKER_POINTS})",
    )


def balance_race(ctx: Context) -> None:
    run, lab = ctx.run, ctx.lab
    scenario = run.scenario
    user = ctx.new_wallet()
    stock_before = lab.catalog.available(HEADPHONES)
    start = threading.Barrier(scenario.concurrency)
    errors: list[str] = []

    def one(index: int) -> None:
        start.wait(timeout=10)
        try:
            ctx.redeem(user, HEADPHONES, label=f"request {index + 1}")
        except UpstreamError as error:
            errors.append(str(error))

    run.record_fault(
        kind="race",
        requests=scenario.requests,
        concurrency=scenario.concurrency,
        reward=HEADPHONES,
        points_each=HEADPHONES_POINTS,
        starting_points=STARTING_POINTS,
    )
    run.step(
        f"Sending {scenario.requests} redemptions of {HEADPHONES_POINTS} points at once",
        phase="injecting",
    )
    with ThreadPoolExecutor(max_workers=scenario.concurrency) as pool:
        list(pool.map(one, range(scenario.requests)))
    if errors:
        run.step(f"{len(errors)} requests were refused before starting: {errors[0]}")
    if not ctx.transactions:
        raise ScenarioFailed("no redemption was accepted")
    run.step(
        f"{len(ctx.transactions)} redemptions accepted; waiting for each to finish",
        phase="settling",
    )
    statuses = ctx.wait_terminal(list(ctx.transactions), cap=100)
    counts = Counter(statuses.get(t, "UNKNOWN") for t in ctx.transactions)
    successes = sum(counts[s] for s in SUCCESS_STATUSES)
    balance = lab.wallet.balance(user)
    stock_after = lab.catalog.available(HEADPHONES)
    run.record_fault(outcomes=dict(counts))
    success_name = "COMMITTED" if scenario.coordination_mode == "two_phase_commit" else "COMPLETED"
    run.check(
        f"Exactly one {success_name}",
        successes == 1,
        ", ".join(f"{count} {status}" for status, count in counts.most_common()),
    )
    run.check(
        "Every other request failed cleanly",
        all(statuses.get(t) in TERMINAL_STATUSES for t in ctx.transactions)
        and sum(counts[s] for s in FAILURE_STATUSES) == len(ctx.transactions) - successes,
        "no redemption left unfinished",
    )
    run.check(
        "Balance never negative",
        balance >= 0 and balance == STARTING_POINTS - successes * HEADPHONES_POINTS,
        f"balance {STARTING_POINTS} -> {balance}",
    )
    run.check(
        "Inventory never negative",
        stock_after >= 0 and stock_after == stock_before - successes,
        f"available {stock_before} -> {stock_after}",
    )


def coordinator_failover(ctx: Context) -> None:
    run, lab = ctx.run, ctx.lab
    views = lab.coordinators.leadership()
    if len(views) < 2 or not all(view.get("enabled") for view in views):
        raise ScenarioFailed(
            "failover needs two Coordinators with etcd leadership enabled; "
            "this stack has " + ", ".join(v["name"] for v in views)
        )
    old = _wait_for_leader(ctx, exclude=None, above=0, cap=20)
    old_name, old_token = old["name"], int(old["fencing_token"])
    run.step(f"{old_name} is the leader with fencing token {old_token}", phase="preparing")
    user = ctx.new_wallet()
    in_flight = ctx.redeem(user, STICKER, label="in flight at handover", only=old_name)
    lab.coordinators.step_down(old_name, STEP_DOWN_HOLD_SECONDS)
    run.record_fault(
        kind="failover",
        old_leader=old_name,
        old_token=old_token,
        hold_seconds=STEP_DOWN_HOLD_SECONDS,
    )
    run.step(
        f"{old_name} gave up its lease and stays out of the election for {STEP_DOWN_HOLD_SECONDS}s",
        phase="injecting",
    )
    new = _wait_for_leader(ctx, exclude=old_name, above=old_token, cap=40)
    new_name, new_token = new["name"], int(new["fencing_token"])
    run.record_fault(new_leader=new_name, new_token=new_token)
    run.step(f"{new_name} took over with fencing token {new_token}", phase="settling")
    fresh = ctx.redeem(user, STICKER, label="new work on the new leader", only=new_name)
    ids = [str(in_flight["transaction_id"]), str(fresh["transaction_id"])]
    statuses = ctx.wait_terminal(ids, cap=60)
    status_code, title = lab.wallet.stale_token_probe(old_token)
    run.record_fault(stale_probe={"token": old_token, "status": status_code, "title": title})
    run.step(f"Wallet answered {status_code} to the old leader's token {old_token}")
    old_view = next((v for v in lab.coordinators.leadership() if v["name"] == old_name), {})
    run.check(
        "Follower took over",
        new_name != old_name and new_token > old_token,
        f"{old_name} (token {old_token}) -> {new_name} (token {new_token})",
    )
    run.check(
        "Old leader is fenced",
        status_code == 409,
        f"Wallet answered {status_code} {title}".strip(),
    )
    run.check(
        "Old leader stepped down",
        not old_view.get("leader", False),
        f"{old_name} reports leader={bool(old_view.get('leader'))}",
    )
    run.check(
        "In-flight redemption finished",
        statuses.get(ids[0]) in TERMINAL_STATUSES,
        f"final status {statuses.get(ids[0], 'unknown')}",
    )
    run.check(
        "New leader commits new work",
        statuses.get(ids[1]) == "COMMITTED",
        f"final status {statuses.get(ids[1], 'unknown')}",
    )


def _wait_for_leader(
    ctx: Context, *, exclude: str | None, above: int, cap: float
) -> dict[str, Any]:
    deadline = ctx.lab.clock() + ctx.remaining(cap)
    while True:
        leader = ctx.lab.coordinators.leader()
        if (
            leader
            and leader["name"] != exclude
            and leader.get("fencing_token") is not None
            and int(leader["fencing_token"]) > above
        ):
            return leader
        if ctx.lab.clock() >= deadline:
            what = "new leader" if exclude else "leader"
            raise ScenarioFailed(f"no {what} was elected within {cap:g}s")
        ctx.lab.sleep(POLL_SECONDS)


SCENARIO_STEPS: dict[str, Callable[[Context], None]] = {
    "saga-duplicate": saga_duplicate,
    "saga-reorder": saga_reorder,
    "2pc-race": balance_race,
    "saga-race": balance_race,
    "coordinator-failover": coordinator_failover,
}


def execute(run: Run, lab: Lab, scenario: Scenario | None = None) -> None:
    """Run one scenario to the end. Never raises: problems become the run's state."""
    scenario = scenario or run.scenario
    ctx = Context(run=run, lab=lab, deadline=lab.clock() + scenario.timeout_seconds)
    try:
        SCENARIO_STEPS[scenario.id](ctx)
    except (ScenarioFailed, ReplayError, UpstreamError) as error:
        run.step(f"Run could not be completed: {error}")
        run.finish(ERROR, f"The fault could not be carried out: {error}")
    except Exception as error:  # noqa: BLE001 - a run must always end
        logger.exception("lab scenario %s crashed", scenario.id)
        run.finish(ERROR, f"The run stopped unexpectedly ({type(error).__name__}).")
    if run.finished:  # error: the invariants would not be evidence of this run
        run.set_invariants({"state": "skipped", "detail": "The run did not complete."})
        return

    ended = lab.wall_clock()
    run.step("Waiting for an invariant check that starts after the run", phase="checking")
    invariants = lab.invariants.result_after(ended, lab.invariant_wait_seconds, sleep=lab.sleep)
    # Shown with the result, so anyone can see the check started after this.
    invariants["run_ended_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ended))
    run.set_invariants(invariants)
    if invariants["state"] == "fresh":
        run.check(
            "Invariants hold (fresh check)",
            invariants["total"] == 0,
            f"{invariants['total']} violations, check started {invariants['check_started_at']}",
        )
    checks = run.view()["checks"]
    failed = [check["name"] for check in checks if not check["passed"]]
    if failed:
        run.finish(FAILED, "Not as expected: " + ", ".join(failed) + ".")
    elif invariants["state"] != "fresh":
        run.finish(
            UNVERIFIED,
            "Behaviour as expected, but no invariant check ran after the run, "
            "so this is not complete evidence.",
        )
    else:
        run.finish(PASSED, "Behaviour as expected and a fresh invariant check found no violations.")
