"""HTTP clients the lab uses to drive and observe the stack (LM-058).

- ``CoordinatorPool`` knows every Coordinator. Only the leader accepts new
  redemptions (a follower answers 503), so a create is tried on each in turn;
  reads work on any of them, because they share one database.
- ``WalletClient`` creates lab wallets, reads balances and sends the stale
  fencing token probe.
- ``InvariantProbe`` reads the invariant exporter's metrics, including when its
  last successful check ran, so an old result is never shown as fresh.
"""

from __future__ import annotations

import logging
import os
import re
import secrets
import time
import uuid
from dataclasses import dataclass
from typing import Any

import httpx

logger = logging.getLogger(__name__)

TIMEOUT_SECONDS = 5.0
OPERATOR_TOKEN_HEADER = "X-LedgerMesh-Operator-Token"


class UpstreamError(RuntimeError):
    """A call the scenario needed did not succeed."""


def new_lab_user() -> str:
    """A fresh guest-format wallet id, so a lab run never touches a real user."""
    return f"guest-{uuid.uuid4().hex}"


@dataclass(frozen=True)
class TraceContext:
    trace_id: str
    traceparent: str


def new_trace() -> TraceContext:
    """A W3C trace context the lab starts, so it knows the trace id up front."""
    trace_id = secrets.token_hex(16)
    span_id = secrets.token_hex(8)
    return TraceContext(trace_id, f"00-{trace_id}-{span_id}-01")


def trace_url(trace_id: str) -> str | None:
    """Link to the trace when a trace viewer is deployed (``LAB_TRACE_URL``)."""
    template = os.environ.get("LAB_TRACE_URL", "")
    return template.replace("{trace_id}", trace_id) if "{trace_id}" in template else None


# ---- Coordinators ------------------------------------------------------------------------


@dataclass(frozen=True)
class CoordinatorNode:
    name: str
    client: httpx.Client


class CoordinatorPool:
    def __init__(self, urls: dict[str, str], operator_token: str | None = None) -> None:
        if not urls:
            raise ValueError("at least one Coordinator URL is required")
        self.nodes = [
            CoordinatorNode(name, httpx.Client(base_url=url, timeout=TIMEOUT_SECONDS))
            for name, url in urls.items()
        ]
        self.operator_token = operator_token

    @classmethod
    def from_environment(cls) -> CoordinatorPool:
        # LAB_COORDINATOR_URLS: "name=url,name=url"; COORDINATOR_URL as a fallback.
        raw = os.environ.get("LAB_COORDINATOR_URLS", "")
        urls: dict[str, str] = {}
        for item in filter(None, (part.strip() for part in raw.split(","))):
            name, _, url = item.partition("=")
            if not url:
                raise ValueError(f"LAB_COORDINATOR_URLS entry needs name=url, got {item!r}")
            urls[name.strip()] = url.strip()
        if not urls:
            urls["coordinator"] = os.environ.get("COORDINATOR_URL", "http://localhost:8000")
        return cls(urls, os.environ.get("LEDGERMESH_OPERATOR_TOKEN") or None)

    def node(self, name: str) -> CoordinatorNode:
        for node in self.nodes:
            if node.name == name:
                return node
        raise UpstreamError(f"unknown Coordinator {name!r}")

    def create(
        self,
        body: dict[str, Any],
        *,
        trace: TraceContext | None = None,
        only: str | None = None,
    ) -> tuple[str, dict[str, Any]]:
        """Create a redemption on whichever Coordinator leads; returns (node, body)."""
        headers = {"Idempotency-Key": str(uuid.uuid4()), "X-Correlation-Id": str(uuid.uuid4())}
        if trace:
            headers["traceparent"] = trace.traceparent
        problems = []
        for node in self.nodes:
            if only and node.name != only:
                continue
            try:
                response = node.client.post("/v1/redemptions", json=body, headers=headers)
            except httpx.HTTPError as error:
                problems.append(f"{node.name}: {error!r}")
                continue
            if response.status_code == 503:
                problems.append(f"{node.name}: not the leader")
                continue
            if response.status_code >= 400:
                raise UpstreamError(
                    f"{node.name} refused the redemption: {response.status_code} {_title(response)}"
                )
            return node.name, response.json()
        raise UpstreamError("no Coordinator accepted the redemption (" + "; ".join(problems) + ")")

    def _read(self, path: str) -> Any:
        problems = []
        for node in self.nodes:
            try:
                response = node.client.get(path)
            except httpx.HTTPError as error:
                problems.append(f"{node.name}: {error!r}")
                continue
            if response.status_code < 500:
                response.raise_for_status()
                return response.json()
            problems.append(f"{node.name}: {response.status_code}")
        raise UpstreamError(f"GET {path} failed on every Coordinator: " + "; ".join(problems))

    def redemption(self, transaction_id: str) -> dict[str, Any]:
        return self._read(f"/v1/redemptions/{transaction_id}")

    def transitions(self, transaction_id: str) -> list[dict[str, Any]]:
        return self._read(f"/v1/redemptions/{transaction_id}/transitions")

    def leadership(self) -> list[dict[str, Any]]:
        """What each Coordinator says about itself; unreachable ones are marked."""
        views = []
        for node in self.nodes:
            try:
                response = node.client.get("/leadership")
                body = response.json()
            except (httpx.HTTPError, ValueError) as error:
                views.append({"name": node.name, "leader": False, "error": repr(error)})
                continue
            views.append(
                {
                    "name": node.name,
                    "leader": bool(body.get("leader")),
                    "fencing_token": body.get("fencing_token"),
                    "enabled": bool(body.get("enabled", True)),
                }
            )
        return views

    def leader(self) -> dict[str, Any] | None:
        leaders = [view for view in self.leadership() if view["leader"]]
        return leaders[0] if len(leaders) == 1 else None

    def step_down(self, name: str, hold_seconds: int) -> dict[str, Any]:
        # Outside local/test the Coordinator's /internal routes need the
        # operator token (a 404 without it); locally they are open.
        headers = {OPERATOR_TOKEN_HEADER: self.operator_token} if self.operator_token else {}
        response = self.node(name).client.post(
            "/internal/v1/leadership/step-down",
            json={"hold_seconds": hold_seconds},
            headers=headers,
        )
        if response.status_code != 200:
            hint = " (is LEDGERMESH_OPERATOR_TOKEN set?)" if response.status_code == 404 else ""
            raise UpstreamError(f"{name} refused the step-down: {response.status_code}{hint}")
        return response.json()


# ---- Wallet ---------------------------------------------------------------------------------


class WalletClient:
    def __init__(self, url: str) -> None:
        self.client = httpx.Client(base_url=url, timeout=TIMEOUT_SECONDS)

    @classmethod
    def from_environment(cls) -> WalletClient:
        return cls(os.environ.get("WALLET_URL", "http://localhost:8001"))

    def create_lab_wallet(self, user_id: str) -> dict[str, Any]:
        response = self.client.put(f"/v1/guest-wallets/{user_id}")
        if response.status_code not in (200, 201):
            raise UpstreamError(f"Wallet did not create the lab wallet: {response.status_code}")
        return response.json()

    def balance(self, user_id: str) -> int:
        response = self.client.get(f"/v1/wallets/{user_id}")
        if response.status_code != 200:
            raise UpstreamError(f"Wallet balance read failed: {response.status_code}")
        return int(response.json()["available_points"])

    def stale_token_probe(self, token: int) -> tuple[int, str]:
        """Send a 2PC abort with ``token`` for a transaction that does not exist.

        The Wallet checks the fencing token before it looks the transaction up,
        so a stale token is refused with 409 and nothing else happens; a current
        token gets 404 (no such transaction).
        """
        response = self.client.post(
            f"/v1/transactions/{uuid.uuid4()}/abort", headers={"X-Fencing-Token": str(token)}
        )
        return response.status_code, _title(response)


# ---- Catalog ------------------------------------------------------------------------------


class CatalogClient:
    def __init__(self, url: str) -> None:
        self.client = httpx.Client(base_url=url, timeout=TIMEOUT_SECONDS)

    @classmethod
    def from_environment(cls) -> CatalogClient:
        return cls(os.environ.get("CATALOG_URL", "http://localhost:8002"))

    def available(self, reward_id: str) -> int:
        response = self.client.get(f"/v1/rewards/{reward_id}")
        if response.status_code != 200:
            raise UpstreamError(
                f"Catalog has no {reward_id} ({response.status_code}); "
                "run `stack.sh demo-rewards` to seed the lab rewards"
            )
        return int(response.json()["available_inventory"])


# ---- Invariant exporter -----------------------------------------------------------------

_SAMPLE = re.compile(r"^(?P<name>[a-z_]+)(?:\{(?P<labels>[^}]*)\})?\s+(?P<value>\S+)$")
_LABEL = re.compile(r'(\w+)="([^"]*)"')


def parse_metrics(text: str) -> dict[str, Any]:
    """The invariant exporter's samples as plain values."""
    violations: dict[str, int] = {}
    up = None
    last_success = None
    last_success_started = None
    for line in text.splitlines():
        match = _SAMPLE.match(line.strip())
        if not match:
            continue
        name, value = match["name"], float(match["value"])
        if name == "ledgermesh_invariant_violations":
            labels = dict(_LABEL.findall(match["labels"] or ""))
            if "invariant" in labels:
                violations[labels["invariant"]] = int(value)
        elif name == "ledgermesh_invariant_check_up":
            up = int(value)
        elif name == "ledgermesh_invariant_check_last_success_timestamp_seconds":
            last_success = value
        elif name == "ledgermesh_invariant_check_last_success_started_timestamp_seconds":
            last_success_started = value
    return {
        "violations": violations,
        "up": up,
        "last_success": last_success,
        "last_success_started": last_success_started,
    }


class InvariantProbe:
    def __init__(self, url: str | None) -> None:
        self.url = url
        self.client = httpx.Client(timeout=TIMEOUT_SECONDS) if url else None

    @classmethod
    def from_environment(cls) -> InvariantProbe:
        return cls(os.environ.get("LAB_INVARIANTS_URL") or None)

    def read(self) -> dict[str, Any] | None:
        if not self.client or not self.url:
            return None
        try:
            response = self.client.get(self.url)
            response.raise_for_status()
        except httpx.HTTPError as error:
            logger.warning("invariant exporter unreachable: %r", error)
            return None
        return parse_metrics(response.text)

    def result_after(
        self, since_epoch: float, timeout_seconds: float, sleep=time.sleep
    ) -> dict[str, Any]:
        """Wait for a successful check that *started* after ``since_epoch``.

        A check that was already running when the run ended may have read the
        databases before the run's last writes, so one that only finished
        later does not count. ``fresh`` only for a check that started after
        the run; an exporter without the start time never gives ``fresh``.
        Otherwise the last values are still shown, labelled ``stale`` (or
        ``unavailable`` when the exporter could not be read at all), never as
        a clean result.
        """
        deadline = time.monotonic() + timeout_seconds
        last = None
        while True:
            sample = self.read()
            if sample is not None:
                last = sample
                started = sample.get("last_success_started")
                fresh = sample["up"] == 1 and started is not None and started >= since_epoch
                if fresh:
                    return _invariant_view("fresh", sample)
            if time.monotonic() >= deadline:
                break
            sleep(2.0)
        if last is None:
            return {"state": "unavailable", "detail": "The invariant exporter could not be read."}
        return _invariant_view("stale", last)


def _utc(epoch: float | None) -> str | None:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch)) if epoch else None


def _invariant_view(state: str, sample: dict[str, Any]) -> dict[str, Any]:
    violations = sample["violations"]
    checked = sample["last_success"]
    started = sample.get("last_success_started")
    return {
        "state": state,
        "up": sample["up"],
        "check_started_at": _utc(started),
        "checked_at": _utc(checked),
        "violations": violations,
        "total": sum(violations.values()),
    }


def _title(response: httpx.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return ""
    return str(body.get("title", "")) if isinstance(body, dict) else ""
