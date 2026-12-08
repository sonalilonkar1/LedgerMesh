"""Lease-backed single-leader admission for Coordinator writes."""

from __future__ import annotations

import logging
import os
import threading
import time
import uuid
from collections.abc import Callable
from urllib.parse import urlparse

from etcd3gw.client import Etcd3Client
from etcd3gw.lease import Lease
from ledgermesh_messaging.metrics import REGISTRY
from prometheus_client import Gauge

logger = logging.getLogger(__name__)

LEADER = Gauge(
    "ledgermesh_coordinator_leader",
    "Whether this Coordinator holds the leader lease",
    registry=REGISTRY,
)
QUORUM = Gauge(
    "ledgermesh_etcd_quorum_available",
    "Whether a linearizable etcd request succeeded",
    registry=REGISTRY,
)


def leadership_enabled() -> bool:
    return os.environ.get("COORDINATOR_LEADERSHIP_ENABLED", "false").lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


class EtcdLeadership:
    """Acquire a single key under an etcd lease and fail closed on uncertainty.

    All reads use etcd3's default linearizable consistency. A successful local
    flag alone never admits a write: each request verifies that this instance
    still owns the key in etcd.
    """

    def __init__(
        self,
        endpoints: str | None = None,
        *,
        identity: str | None = None,
        key: str = "/ledgermesh/coordinator/leader",
        ttl_seconds: int | None = None,
        renew_interval_seconds: float | None = None,
        request_timeout_seconds: float | None = None,
        client_factory: Callable[..., object] = Etcd3Client,
    ) -> None:
        self.identity = identity or str(uuid.uuid4())
        self.key = key
        self.ttl_seconds = (
            ttl_seconds
            if ttl_seconds is not None
            else int(os.environ.get("COORDINATOR_LEADER_TTL_SECONDS", "9"))
        )
        self.renew_interval_seconds = (
            renew_interval_seconds
            if renew_interval_seconds is not None
            else float(os.environ.get("COORDINATOR_LEADER_RENEW_INTERVAL_SECONDS", "2"))
        )
        self.request_timeout_seconds = (
            request_timeout_seconds
            if request_timeout_seconds is not None
            else float(os.environ.get("ETCD_REQUEST_TIMEOUT_SECONDS", "1"))
        )
        if (
            self.ttl_seconds < 3
            or self.renew_interval_seconds <= 0
            or self.renew_interval_seconds >= self.ttl_seconds
            or self.request_timeout_seconds <= 0
        ):
            raise ValueError(
                "lease TTL must be >= 3s and renewal interval must be positive and < TTL"
            )
        configured = endpoints or os.environ.get(
            "ETCD_ENDPOINTS", "http://localhost:23791,http://localhost:23792,http://localhost:23793"
        )
        self.clients = [
            self._make_client(endpoint, client_factory) for endpoint in configured.split(",")
        ]
        if not self.clients:
            raise ValueError("at least one ETCD_ENDPOINTS URL is required")
        self._stop = threading.Event()
        self._leader = threading.Event()
        self._quorum = threading.Event()
        self._lock = threading.RLock()
        self._lease_id: int | None = None
        # etcd's create_revision is cluster-wide and strictly increases each
        # time the leased leader key is recreated, making it a fencing token.
        self._fencing_token: int | None = None
        # Until this monotonic time, the member stays out of the election (step_down).
        self._hold_until = 0.0
        self._thread: threading.Thread | None = None

    def _make_client(self, endpoint: str, client_factory: Callable) -> object:
        parsed = urlparse(endpoint.strip())
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError(f"invalid etcd endpoint: {endpoint!r}")
        return client_factory(
            parsed.hostname,
            parsed.port or (443 if parsed.scheme == "https" else 2379),
            parsed.scheme,
            timeout=self.request_timeout_seconds,
        )

    @property
    def is_leader(self) -> bool:
        if not self._leader.is_set():
            return False
        try:
            for client in self.clients:
                try:
                    values = client.get(self.key)
                    self._set_quorum(True)
                    if self.identity.encode() in values:
                        return True
                    self._set_leader(False, "leadership key is owned by another member")
                    return False
                except Exception:
                    continue
        except Exception:
            logger.exception("leadership verification failed")
        self._set_quorum(False)
        self._set_leader(False, "linearizable leadership check failed")
        return False

    @property
    def quorum_available(self) -> bool:
        return self._quorum.is_set()

    @property
    def fencing_token(self) -> int | None:
        with self._lock:
            return self._fencing_token if self._leader.is_set() else None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="coordinator-leader-lease", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=self.ttl_seconds)
        self._set_leader(False, "shutdown")
        self._release()
        for client in self.clients:
            session = getattr(client, "session", None)
            if session is not None:
                session.close()

    def step_down(self, hold_seconds: float) -> int | None:
        """Give up leadership now and stay out of the election for ``hold_seconds``.

        Used by the failure scenario lab (LM-058) to hand leadership to a
        follower on purpose. The lease is revoked, so the leader key disappears
        at once and a follower can take over with a larger fencing token; until
        the hold ends this member does not try to acquire the lease again.
        Returns the fencing token this member held, or None if it was not the leader.
        """
        if hold_seconds <= 0:
            raise ValueError("hold_seconds must be positive")
        with self._lock:
            token = self._fencing_token if self._leader.is_set() else None
            self._hold_until = time.monotonic() + hold_seconds
        self._set_leader(False, "stepped down on request")
        self._release()
        return token

    @property
    def holding(self) -> bool:
        """Whether a step-down is keeping this member out of the election."""
        with self._lock:
            return time.monotonic() < self._hold_until

    def _run(self) -> None:
        while not self._stop.is_set():
            if self._lease_id is None:
                if not self.holding:
                    self._acquire()
            else:
                self._renew()
            self._stop.wait(self.renew_interval_seconds)

    def _acquire(self) -> None:
        for client in self.clients:
            lease = None
            try:
                lease = client.lease(ttl=self.ttl_seconds)
                self._set_quorum(True)
                if client.create(self.key, self.identity, lease=lease):
                    values = client.get(self.key, metadata=True)
                    matching = [
                        metadata for value, metadata in values if value == self.identity.encode()
                    ]
                    if not matching:
                        raise RuntimeError("leadership key disappeared after lease acquisition")
                    token = int(matching[0]["create_revision"])
                    if token <= 0:
                        raise RuntimeError("etcd returned an invalid leadership revision")
                    with self._lock:
                        self._lease_id = lease.id
                        self._fencing_token = token
                    self._set_leader(True, "lease acquired")
                    logger.info(
                        "coordinator fencing token acquired", extra={"fencing_token": token}
                    )
                    return
                lease.revoke()
                return
            except Exception:
                logger.warning("etcd lease acquisition failed", exc_info=True)
                self._set_quorum(False)
                if lease is not None:
                    try:
                        lease.revoke()
                    except Exception:
                        logger.debug("could not revoke unused etcd lease", exc_info=True)
        self._set_leader(False, "unable to acquire lease")

    def _renew(self) -> None:
        lease_id = self._lease_id
        assert lease_id is not None
        for client in self.clients:
            try:
                ttl = Lease(lease_id, client).refresh()
                if ttl <= 0:
                    raise RuntimeError("etcd lease expired")
                values = client.get(self.key)
                if self.identity.encode() not in values:
                    raise RuntimeError("leadership key ownership changed")
                self._set_quorum(True)
                self._set_leader(True, "lease renewed")
                return
            except Exception:
                logger.warning("etcd lease renewal failed", exc_info=True)
        self._set_quorum(False)
        with self._lock:
            self._lease_id = None
            self._fencing_token = None
        self._set_leader(False, "lease renewal failed; stepping down")

    def _release(self) -> None:
        with self._lock:
            lease_id, self._lease_id = self._lease_id, None
        if lease_id is None:
            return
        for client in self.clients:
            try:
                Lease(lease_id, client).revoke()
                return
            except Exception:
                continue

    def _set_leader(self, value: bool, reason: str) -> None:
        was_leader = self._leader.is_set()
        if value:
            self._leader.set()
        else:
            self._leader.clear()
            with self._lock:
                self._fencing_token = None
        LEADER.set(int(value))
        if value != was_leader:
            logger.info("coordinator leadership changed", extra={"leader": value, "reason": reason})

    def _set_quorum(self, value: bool) -> None:
        changed = self._quorum.is_set() != value
        if value:
            self._quorum.set()
        else:
            self._quorum.clear()
        QUORUM.set(int(value))
        if changed:
            logger.info("etcd quorum health changed", extra={"quorum_available": value})
