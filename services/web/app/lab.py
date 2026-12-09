"""Access to the failure scenario lab from the web app (LM-058).

Anyone can open ``/lab`` and watch runs. Starting a run needs the lab access
code (``LAB_ACCESS_CODE``), which the operator gives to the people running the
demo. A correct code sets a signed, HTTP-only cookie (``ledgermesh_lab``) that
holds only its expiry; the code itself is never stored in the browser.

- Wrong codes are rate-limited per client, so the code cannot be guessed.
- Starting runs is rate-limited per client as well; the lab service itself
  also allows only one run at a time, with a cooldown.
- Without ``LAB_URL`` the lab is switched off: the page says so.
- Without ``LAB_ACCESS_CODE``, local and test runs need no code; anywhere else
  nobody can start a run.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import lru_cache

from ledgermesh_messaging.safeguards import is_local_environment

from services.web.app.guest import RateLimiter, get_guest_demo

COOKIE_NAME = "ledgermesh_lab"
CODE_MIN_LENGTH = 12
PASS_SECONDS = 2 * 3600


@dataclass
class LabAccess:
    url: str | None
    code: str | None
    secret: bytes
    code_required: bool
    secure_cookie: bool = False
    clock: Callable[[], float] = time.time
    attempts: RateLimiter = field(default_factory=lambda: RateLimiter(limit=5))
    starts: RateLimiter = field(default_factory=lambda: RateLimiter(limit=3))

    @classmethod
    def from_environment(cls) -> LabAccess:
        demo = get_guest_demo()
        code = os.environ.get("LAB_ACCESS_CODE") or None
        if code is not None and len(code) < CODE_MIN_LENGTH:
            raise RuntimeError(f"LAB_ACCESS_CODE must be at least {CODE_MIN_LENGTH} characters")
        return cls(
            url=os.environ.get("LAB_URL") or None,
            code=code,
            # A key of its own, derived from the session secret, so a guest
            # cookie can never be replayed as a lab pass.
            secret=hmac.new(demo.settings.secret, b"ledgermesh-lab", hashlib.sha256).digest(),
            code_required=code is not None or not is_local_environment(),
            secure_cookie=demo.settings.secure_cookie,
        )

    @property
    def enabled(self) -> bool:
        return self.url is not None

    @property
    def can_unlock(self) -> bool:
        """Whether a run can be started at all (a code is set, or none is needed)."""
        return self.code is not None or not self.code_required

    def check_code(self, presented: str) -> bool:
        if self.code is None:
            return False
        return hmac.compare_digest(presented.encode(), self.code.encode())

    # ---- the signed pass ---------------------------------------------------------

    def _sign(self, payload: str) -> str:
        digest = hmac.new(self.secret, payload.encode(), hashlib.sha256).digest()
        return base64.urlsafe_b64encode(digest).rstrip(b"=").decode()

    def issue(self) -> str:
        payload = str(int(self.clock()) + PASS_SECONDS)
        return f"{payload}.{self._sign(payload)}"

    def unlocked(self, cookie: str | None) -> bool:
        if not self.can_unlock:
            return False
        if not self.code_required:
            return True
        if not cookie or cookie.count(".") != 1:
            return False
        payload, signature = cookie.split(".")
        if not hmac.compare_digest(signature, self._sign(payload)):
            return False
        try:
            return int(payload) > self.clock()
        except ValueError:
            return False


@lru_cache
def get_lab_access() -> LabAccess:
    return LabAccess.from_environment()
