"""Guest demo sessions for visitors who do not sign in (LM-051).

"Try Demo" gives a visitor a random guest id (``guest-`` and 32 hex digits)
and a wallet with demo points. The session lives only in a signed, HTTP-only
cookie, so the web app keeps no session state of its own:

- the cookie holds only the guest id and its expiry. It is signed with
  HMAC-SHA256, so a visitor cannot change either or claim another guest's id;
- the redemptions each guest made are kept by this app (``GuestLedger``), not
  in the cookie. Replaying an old cookie cannot reset the per-session limit,
  and two redemptions started at once are both kept;
- a guest can read only their own wallet and their own redemptions;
- the session expires after ``WEB_GUEST_SESSION_SECONDS`` (an hour by default).
  Guest records are then unreachable, but they are not deleted: the
  cross-service invariant checks (LM-031) need every redemption's wallet
  effects to stay in place;
- new sessions are rate-limited per client IP, and redemptions per session and
  in total per session, so guest data stays bounded.

The rate limits and the ledger are kept in memory, per process. That fits the
single web container in staging; several replicas would each apply their own
limits. When the web app restarts, open sessions stay valid but their list of
redemptions starts empty (the redemptions themselves are unaffected).
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import math
import os
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import lru_cache
from threading import Lock
from uuid import uuid4

from ledgermesh_messaging.safeguards import is_local_environment

logger = logging.getLogger(__name__)

COOKIE_NAME = "ledgermesh_guest"
SECRET_VARIABLE = "WEB_SESSION_SECRET"
SECRET_MIN_LENGTH = 32


def _int_setting(name: str, default: int) -> int:
    value = int(os.environ.get(name, default))
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


@dataclass(frozen=True)
class GuestSettings:
    secret: bytes
    session_seconds: int = 3600
    max_redemptions: int = 20
    sessions_per_ip_per_minute: int = 10
    redemptions_per_session_per_minute: int = 10
    secure_cookie: bool = False

    @classmethod
    def from_environment(cls) -> GuestSettings:
        secret = os.environ.get(SECRET_VARIABLE, "")
        if len(secret) < SECRET_MIN_LENGTH:
            if not is_local_environment():
                raise RuntimeError(
                    f"{SECRET_VARIABLE} must be set to at least {SECRET_MIN_LENGTH} "
                    "characters outside local and test environments"
                )
            # Local runs get a fresh secret per process: guest sessions simply
            # end when the web app restarts.
            secret = secrets.token_urlsafe(32)
        return cls(
            secret=secret.encode(),
            session_seconds=_int_setting("WEB_GUEST_SESSION_SECONDS", 3600),
            max_redemptions=_int_setting("WEB_GUEST_MAX_REDEMPTIONS", 20),
            sessions_per_ip_per_minute=_int_setting("WEB_GUEST_SESSIONS_PER_IP_PER_MINUTE", 10),
            redemptions_per_session_per_minute=_int_setting("WEB_GUEST_REDEMPTIONS_PER_MINUTE", 10),
            secure_cookie=os.environ.get("WEB_COOKIE_SECURE", "false").lower() == "true",
        )


def new_guest_id() -> str:
    return f"guest-{uuid4().hex}"


@dataclass(frozen=True)
class GuestSession:
    guest_id: str
    expires_at: int


def _b64encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _b64decode(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


class SessionCodec:
    """Turns a session into a signed cookie value and back."""

    def __init__(self, secret: bytes, clock: Callable[[], float] = time.time) -> None:
        self._secret = secret
        self._clock = clock

    def _sign(self, payload: str) -> str:
        return _b64encode(hmac.new(self._secret, payload.encode(), hashlib.sha256).digest())

    def encode(self, session: GuestSession) -> str:
        document = {"g": session.guest_id, "e": session.expires_at}
        payload = _b64encode(json.dumps(document, separators=(",", ":")).encode())
        return f"{payload}.{self._sign(payload)}"

    def decode(self, value: str | None) -> GuestSession | None:
        """The session in ``value``, or None if it is missing, forged or expired."""
        if not value or value.count(".") != 1:
            return None
        payload, signature = value.split(".")
        if not hmac.compare_digest(signature, self._sign(payload)):
            return None
        try:
            document = json.loads(_b64decode(payload))
            session = GuestSession(guest_id=str(document["g"]), expires_at=int(document["e"]))
        except (ValueError, KeyError, TypeError):
            return None
        if session.expires_at <= self._clock():
            return None
        return session


@dataclass
class _Window:
    started: float
    count: int = 0


@dataclass
class RateLimiter:
    """Fixed-window counters per key, in memory."""

    limit: int
    window_seconds: float = 60.0
    clock: Callable[[], float] = time.monotonic
    _windows: dict[str, _Window] = field(default_factory=dict)
    _lock: Lock = field(default_factory=Lock)

    def hit(self, key: str) -> int:
        """Count one attempt. Returns 0 if allowed, else seconds until it may retry."""
        now = self.clock()
        with self._lock:
            # Forget finished windows so the table cannot grow without bound.
            if len(self._windows) > 10_000:
                self._windows = {
                    name: window
                    for name, window in self._windows.items()
                    if now - window.started < self.window_seconds
                }
            window = self._windows.get(key)
            if window is None or now - window.started >= self.window_seconds:
                window = self._windows[key] = _Window(started=now)
            window.count += 1
            if window.count <= self.limit:
                return 0
            return max(1, math.ceil(window.started + self.window_seconds - now))


@dataclass
class _GuestRecord:
    expires_at: int
    transactions: list[str] = field(default_factory=list)
    pending: int = 0


@dataclass
class GuestLedger:
    """The redemptions each guest made, in memory, so the cookie cannot undo them.

    A redemption first reserves a slot (``reserve``), so concurrent requests
    cannot together exceed ``max_redemptions``; ``finish`` then records its
    transaction id, or frees the slot if the redemption was not created.
    """

    max_redemptions: int
    clock: Callable[[], float] = time.time
    _guests: dict[str, _GuestRecord] = field(default_factory=dict)
    _lock: Lock = field(default_factory=Lock)

    def _record(self, session: GuestSession) -> _GuestRecord:
        # Callers hold the lock. Forget expired guests so the table stays bounded.
        if len(self._guests) > 10_000:
            now = self.clock()
            self._guests = {
                guest: record for guest, record in self._guests.items() if record.expires_at > now
            }
        record = self._guests.get(session.guest_id)
        if record is None:
            record = self._guests[session.guest_id] = _GuestRecord(session.expires_at)
        return record

    def transactions(self, session: GuestSession) -> tuple[str, ...]:
        with self._lock:
            return tuple(self._record(session).transactions)

    def owns(self, session: GuestSession, transaction_id: str) -> bool:
        return transaction_id in self.transactions(session)

    def left(self, session: GuestSession) -> int:
        with self._lock:
            record = self._record(session)
            return max(0, self.max_redemptions - len(record.transactions) - record.pending)

    def reserve(self, session: GuestSession) -> bool:
        """Take one of the session's redemptions; False when none is left."""
        with self._lock:
            record = self._record(session)
            if len(record.transactions) + record.pending >= self.max_redemptions:
                return False
            record.pending += 1
            return True

    def finish(self, session: GuestSession, transaction_id: str | None) -> None:
        """End a reservation: record the redemption, or free the slot (None)."""
        with self._lock:
            record = self._record(session)
            record.pending = max(0, record.pending - 1)
            # A replayed Idempotency-Key returns the same redemption: count it once.
            if transaction_id is not None and transaction_id not in record.transactions:
                record.transactions.append(transaction_id)


@dataclass
class GuestDemo:
    settings: GuestSettings
    codec: SessionCodec
    session_limiter: RateLimiter
    redemption_limiter: RateLimiter
    clock: Callable[[], float] = time.time
    ledger: GuestLedger = None  # type: ignore[assignment]  # set in __post_init__

    def __post_init__(self) -> None:
        if self.ledger is None:
            self.ledger = GuestLedger(self.settings.max_redemptions, clock=self.clock)

    @classmethod
    def create(cls, settings: GuestSettings) -> GuestDemo:
        return cls(
            settings=settings,
            codec=SessionCodec(settings.secret),
            session_limiter=RateLimiter(settings.sessions_per_ip_per_minute),
            redemption_limiter=RateLimiter(settings.redemptions_per_session_per_minute),
        )

    def start(self) -> GuestSession:
        return GuestSession(
            guest_id=new_guest_id(),
            expires_at=int(self.clock()) + self.settings.session_seconds,
        )

    def max_age(self, session: GuestSession) -> int:
        return max(0, session.expires_at - int(self.clock()))


@lru_cache
def get_guest_demo() -> GuestDemo:
    return GuestDemo.create(GuestSettings.from_environment())
