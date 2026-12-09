"""Minimal rewards and redemption web interface (LM-011).

Serves a static page and a small backend-for-frontend under ``/api``. The
browser only ever talks to this app, which calls the Wallet, Catalog and
Coordinator APIs on its behalf, so:

- service addresses come from configuration (``WALLET_URL``, ``CATALOG_URL``,
  ``COORDINATOR_URL``), not from the page;
- there is no cross-origin setup;
- every error reaching the browser is a short, safe message. A service's
  4xx problem keeps its title and detail; a 5xx, timeout or connection
  failure becomes "<service> is unavailable"; anything unexpected becomes a
  generic error. Stack traces and internal details are logged, never sent.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from functools import lru_cache
from http.cookiejar import CookieJar, DefaultCookiePolicy
from http.cookies import CookieError, SimpleCookie
from pathlib import Path as FilePath
from typing import Annotated, Any, Literal
from uuid import UUID, uuid4

import httpx
from fastapi import Depends, FastAPI, Header, Path, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field

from services.web.app.guest import COOKIE_NAME, GuestDemo, GuestSession, get_guest_demo
from services.web.app.lab import COOKIE_NAME as LAB_COOKIE
from services.web.app.lab import PASS_SECONDS, LabAccess, get_lab_access

SERVICE_NAME = "web"
STATIC = FilePath(__file__).parent / "static"
TIMEOUT_SECONDS = float(os.environ.get("WEB_UPSTREAM_TIMEOUT_SECONDS", "5"))

logger = logging.getLogger(__name__)

app = FastAPI(title="LedgerMesh Web", version="0.1.0")
app.mount("/static", StaticFiles(directory=STATIC), name="static")


# --- Errors the browser may see ---------------------------------------------------


class UserFacingError(Exception):
    """An error whose message is safe to show to the user."""

    def __init__(
        self, status: int, title: str, detail: str, headers: dict[str, str] | None = None
    ) -> None:
        super().__init__(detail)
        self.status = status
        self.title = title
        self.detail = detail
        self.headers = headers


def _error(
    status: int, title: str, detail: str, headers: dict[str, str] | None = None
) -> JSONResponse:
    return JSONResponse(
        status_code=status, content={"title": title, "detail": detail}, headers=headers
    )


@app.exception_handler(UserFacingError)
async def user_facing_error(_request: Request, error: UserFacingError) -> JSONResponse:
    return _error(error.status, error.title, error.detail, error.headers)


@app.exception_handler(RequestValidationError)
async def invalid_request(_request: Request, error: RequestValidationError) -> JSONResponse:
    fields = sorted(
        {".".join(str(part) for part in e["loc"][1:]) or "request" for e in error.errors()}
    )
    return _error(422, "Invalid request", f"Please check: {', '.join(fields)}.")


@app.exception_handler(Exception)
async def unexpected_error(_request: Request, error: Exception) -> JSONResponse:
    # Logged with its traceback for operators; the browser gets no internals.
    logger.exception("unexpected error in the web interface")
    return _error(500, "Something went wrong", "Please try again in a moment.")


# --- Upstream services ---------------------------------------------------------------


@dataclass(frozen=True)
class Upstream:
    name: str
    client: httpx.Client
    # Further instances of the same service, tried in order when one is
    # unreachable or answers 503. Several Coordinators run with leader
    # election (LM-058): only the leader accepts new redemptions, a follower
    # answers 503, and reads work on any of them.
    others: tuple[httpx.Client, ...] = ()

    def _send(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        clients = (self.client, *self.others)
        for index, client in enumerate(clients):
            last = index == len(clients) - 1
            try:
                response = client.request(method, path, **kwargs)
            except httpx.HTTPError as error:
                logger.warning("%s unreachable for %s %s: %r", self.name, method, path, error)
                if last:
                    raise UserFacingError(
                        503, f"{self.name} is unavailable", "Please try again in a moment."
                    ) from error
                continue
            if response.status_code == 503 and not last:
                continue
            return response
        raise AssertionError("no upstream client")

    def call(self, method: str, path: str, **kwargs: Any) -> Any:
        return self.send(method, path, **kwargs).json()

    def send(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        """The response of a successful call (below 400); errors as in ``call``."""
        response = self._send(method, path, **kwargs)
        if response.status_code >= 500:
            logger.warning(
                "%s returned %s for %s %s", self.name, response.status_code, method, path
            )
            raise UserFacingError(
                502, f"{self.name} is unavailable", "Please try again in a moment."
            )
        if response.status_code >= 400:
            raise self._problem(response)
        return response

    def _problem(self, response: httpx.Response) -> UserFacingError:
        """Pass on a service's own 4xx problem title and detail, nothing else."""
        try:
            body = response.json()
        except ValueError:
            body = {}
        title = body.get("title") if isinstance(body, dict) else None
        detail = body.get("detail") if isinstance(body, dict) else None
        if not isinstance(title, str) or not isinstance(detail, str):
            title, detail = "Request was rejected", f"{self.name} could not complete the request."
        retry_after = response.headers.get("retry-after", "")
        headers = {"Retry-After": retry_after} if retry_after.isdigit() else None
        return UserFacingError(response.status_code, title, detail, headers)


@dataclass(frozen=True)
class Upstreams:
    wallet: Upstream
    catalog: Upstream
    coordinator: Upstream
    lab: Upstream | None = None


@lru_cache
def get_upstreams() -> Upstreams:
    def upstream(name: str, variable: str, default: str) -> Upstream:
        # A comma-separated list names several instances (see Upstream.others).
        urls = [url.strip() for url in os.environ.get(variable, default).split(",") if url.strip()]
        clients = [httpx.Client(base_url=url, timeout=TIMEOUT_SECONDS) for url in urls]
        return Upstream(name, clients[0], tuple(clients[1:]))

    lab_url = os.environ.get("LAB_URL")
    return Upstreams(
        wallet=upstream("Wallet", "WALLET_URL", "http://localhost:8001"),
        catalog=upstream("Catalog", "CATALOG_URL", "http://localhost:8002"),
        coordinator=upstream("Coordinator", "COORDINATOR_URL", "http://localhost:8000"),
        lab=upstream("Failure lab", "LAB_URL", lab_url) if lab_url else None,
    )


Services = Annotated[Upstreams, Depends(get_upstreams)]


# --- Pages ------------------------------------------------------------------------------


@app.get("/health", tags=["health"])
async def health() -> dict[str, str]:
    return {"status": "ok", "service": SERVICE_NAME}


@app.get("/", include_in_schema=False)
def landing() -> FileResponse:
    """The public landing page (LM-051): no sign-in, no session needed."""
    return FileResponse(STATIC / "landing.html")


@app.get("/demo", include_in_schema=False)
def demo_page() -> FileResponse:
    """The guest demo (LM-051); the page starts its own guest session."""
    return FileResponse(STATIC / "demo.html")


# The sign-in pages carry no secrets, but /auth/verify is opened with a one-time
# token in its URL fragment: no referrer leaves the page and nothing is cached.
SIGNIN_HEADERS = {"Referrer-Policy": "no-referrer", "Cache-Control": "no-store"}


@app.get("/signin", include_in_schema=False)
def signin_page() -> FileResponse:
    """Passwordless sign-in (LM-052): request a link, or see who is signed in."""
    return FileResponse(STATIC / "signin.html", headers=SIGNIN_HEADERS)


@app.get("/auth/verify", include_in_schema=False)
def verify_page() -> FileResponse:
    """Where the emailed link lands. The page asks before it uses the token."""
    return FileResponse(STATIC / "signin.html", headers=SIGNIN_HEADERS)


@app.get("/lab", include_in_schema=False)
def lab_page() -> FileResponse:
    """The failure scenario lab (LM-058): anyone can watch, the code starts runs."""
    return FileResponse(STATIC / "lab.html")


@app.get("/console", include_in_schema=False)
def console_page() -> FileResponse:
    """The LM-011 console, which redeems as one of the seeded users."""
    return FileResponse(STATIC / "console.html")


# --- API for the page ---------------------------------------------------------------------


def _refuse_guest_id(user_id: str) -> None:
    """Guest wallets are reachable only through their own session (LM-051)."""
    if user_id.startswith("guest-"):
        raise UserFacingError(
            404, "Wallet not found", "Guest wallets are only available in their own demo."
        )


class RedeemRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user_id: str = Field(min_length=1, max_length=128)
    reward_id: str = Field(min_length=1, max_length=128)
    quantity: int = Field(ge=1, le=100)
    coordination_mode: Literal["two_phase_commit", "saga"]


UserId = Annotated[str, Path(pattern=r"^[A-Za-z0-9_-]{1,128}$")]


@app.get("/api/users/{user_id}/wallet")
def wallet(user_id: UserId, services: Services) -> Any:
    # The pattern keeps the id a single, plain path segment (no "..", no "/").
    _refuse_guest_id(user_id)
    return services.wallet.call("GET", f"/v1/wallets/{user_id}")


# Hosted smoke test rewards (tests/hosted, infra/staging/fixtures.py) and the
# failure lab's rewards (LM-058) are real Catalog rows, but not for visitors.
TEST_REWARD_PREFIX = ("smoke-", "lab-")
# Guest demo rewards (infra/staging/demo_rewards.py) stay listed when sold out:
# the sold out one is how a visitor watches 2PC abort and a Saga compensate.
DEMO_REWARD_PREFIX = "demo-"


def _listed(reward: Any) -> bool:
    if not isinstance(reward, dict):
        return False
    reward_id = str(reward.get("reward_id", ""))
    if reward_id.startswith(TEST_REWARD_PREFIX):
        return False
    in_stock = (reward.get("available_inventory") or 0) > 0
    return in_stock or reward_id.startswith(DEMO_REWARD_PREFIX)


@app.get("/api/rewards")
def rewards(services: Services) -> Any:
    # Catalog lists only rewards in stock by default; the filter above decides here.
    listed = services.catalog.call("GET", "/v1/rewards", params={"available_only": "false"})
    if not isinstance(listed, list):
        return listed
    return [reward for reward in listed if _listed(reward)]


@app.post("/api/redemptions", status_code=202)
def redeem(
    request: RedeemRequest,
    services: Services,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", max_length=128)] = None,
) -> Any:
    _refuse_guest_id(request.user_id)
    # The page sends one key per click, so a retried submit is not a second redemption.
    return services.coordinator.call(
        "POST",
        "/v1/redemptions",
        json=request.model_dump(),
        headers={"Idempotency-Key": idempotency_key or str(uuid4())},
    )


@app.get("/api/redemptions/{transaction_id}")
def redemption(transaction_id: UUID, services: Services) -> dict[str, Any]:
    """The redemption's current status and its full transition timeline."""
    current = services.coordinator.call("GET", f"/v1/redemptions/{transaction_id}")
    timeline = services.coordinator.call("GET", f"/v1/redemptions/{transaction_id}/transitions")
    return {"redemption": current, "timeline": timeline}


# --- Guest demo (LM-051) ------------------------------------------------------------------

Demo = Annotated[GuestDemo, Depends(get_guest_demo)]


def _client_ip(request: Request) -> str:
    # Uvicorn sets this from X-Forwarded-For only for FORWARDED_ALLOW_IPS (Caddy).
    return request.client.host if request.client else "unknown"


def _set_session_cookie(response: Response, demo: GuestDemo, session: GuestSession) -> None:
    response.set_cookie(
        COOKIE_NAME,
        demo.codec.encode(session),
        max_age=demo.max_age(session),
        httponly=True,
        samesite="lax",
        secure=demo.settings.secure_cookie,
        path="/",
    )


def _too_many(retry_after: int, detail: str) -> UserFacingError:
    return UserFacingError(
        429, "Too many requests", detail, headers={"Retry-After": str(retry_after)}
    )


def require_guest(request: Request, demo: Demo) -> GuestSession:
    session = demo.codec.decode(request.cookies.get(COOKIE_NAME))
    if session is None:
        raise UserFacingError(
            401, "No demo session", "Start the demo again: your session has ended."
        )
    return session


Guest = Annotated[GuestSession, Depends(require_guest)]


def _session_view(demo: GuestDemo, session: GuestSession, wallet: Any) -> dict[str, Any]:
    return {
        "guest_id": session.guest_id,
        "expires_in_seconds": demo.max_age(session),
        "redemptions_left": demo.ledger.left(session),
        "transactions": list(demo.ledger.transactions(session)),
        "wallet": wallet,
    }


@app.post("/api/guest-sessions", status_code=201)
def start_guest_session(
    request: Request, response: Response, demo: Demo, services: Services
) -> dict[str, Any]:
    """Start a guest demo: a new guest id, its demo wallet and a session cookie."""
    retry_after = demo.session_limiter.hit(_client_ip(request))
    if retry_after:
        raise _too_many(retry_after, "Too many demo sessions were started. Please wait a moment.")
    session = demo.start()
    wallet = services.wallet.call("PUT", f"/v1/guest-wallets/{session.guest_id}")
    _set_session_cookie(response, demo, session)
    return _session_view(demo, session, wallet)


@app.get("/api/guest-sessions/current")
def current_guest_session(session: Guest, demo: Demo, services: Services) -> dict[str, Any]:
    wallet = services.wallet.call("GET", f"/v1/wallets/{session.guest_id}")
    return _session_view(demo, session, wallet)


@app.delete("/api/guest-sessions/current", status_code=204)
def end_guest_session(response: Response) -> Response:
    response.delete_cookie(COOKIE_NAME, path="/")
    response.status_code = 204
    return response


class DemoRedeemRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reward_id: str = Field(min_length=1, max_length=128)
    quantity: int = Field(ge=1, le=5)
    coordination_mode: Literal["two_phase_commit", "saga"]


@app.post("/api/demo/redemptions", status_code=202)
def demo_redeem(
    body: DemoRedeemRequest,
    session: Guest,
    demo: Demo,
    services: Services,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", max_length=128)] = None,
) -> Any:
    """Redeem as the session's guest. The user id always comes from the session."""
    limit_reached = UserFacingError(
        429,
        "Demo limit reached",
        "This demo session has used all its redemptions. Start a new demo to continue.",
    )
    if demo.ledger.left(session) == 0:
        raise limit_reached
    retry_after = demo.redemption_limiter.hit(session.guest_id)
    if retry_after:
        raise _too_many(retry_after, "Too many redemptions. Please wait a moment.")
    # Reserved before the call, so concurrent requests cannot exceed the limit.
    if not demo.ledger.reserve(session):
        raise limit_reached
    transaction_id = None
    try:
        created = services.coordinator.call(
            "POST",
            "/v1/redemptions",
            json={"user_id": session.guest_id, **body.model_dump()},
            headers={"Idempotency-Key": idempotency_key or str(uuid4())},
        )
        transaction_id = str(created["transaction_id"])
    finally:
        demo.ledger.finish(session, transaction_id)
    return created


@app.get("/api/demo/redemptions/{transaction_id}")
def demo_redemption(
    transaction_id: UUID, session: Guest, demo: Demo, services: Services
) -> dict[str, Any]:
    """One of this guest's own redemptions; any other id is "not found"."""
    if not demo.ledger.owns(session, str(transaction_id)):
        raise UserFacingError(
            404, "Redemption not found", "This demo session has no such redemption."
        )
    return redemption(transaction_id, services)


# --- Passwordless sign-in (LM-052) -----------------------------------------------------
#
# The Identity Service owns users, login links and sessions; this app only
# forwards. The browser talks to this origin alone, so the session cookie is
# first-party: Identity's ``lm_session`` value is copied into a cookie set
# here (HttpOnly, SameSite=Lax, Secure when WEB_COOKIE_SECURE=true) and sent
# back to Identity on each call. Tokens, cookies and addresses are never
# logged. The guest demo does not depend on any of this.

IDENTITY_COOKIE = "lm_session"


@lru_cache
def get_identity() -> Upstream:
    # A jar that accepts no cookie: one shared client serves every visitor, so
    # it must never keep one visitor's session and send it for another.
    jar = CookieJar(policy=DefaultCookiePolicy(allowed_domains=[]))
    base_url = os.environ.get("IDENTITY_URL", "http://localhost:8005")
    client = httpx.Client(base_url=base_url, timeout=TIMEOUT_SECONDS, cookies=jar)
    return Upstream("Sign-in", client)


Identity = Annotated[Upstream, Depends(get_identity)]


def require_json(request: Request) -> None:
    """A cross-site HTML form cannot send JSON, so this blocks login CSRF."""
    content_type = request.headers.get("content-type", "")
    if content_type.split(";", 1)[0].strip().lower() != "application/json":
        raise UserFacingError(415, "Unsupported request", "Send the request as JSON.")


JsonOnly = Depends(require_json)


def _identity_headers(request: Request) -> dict[str, str]:
    """The browser's address (for Identity's per-IP limits) and its session, if any."""
    headers = {"X-Forwarded-For": _client_ip(request)}
    session = request.cookies.get(IDENTITY_COOKIE)
    if session:
        headers["Cookie"] = f"{IDENTITY_COOKIE}={session}"
    return headers


def _secure_cookie() -> bool:
    return os.environ.get("WEB_COOKIE_SECURE", "false").lower() == "true"


def _session_from(response: httpx.Response) -> tuple[str, int] | None:
    """Identity's new session cookie value and Max-Age, from its Set-Cookie."""
    for header in response.headers.get_list("set-cookie"):
        cookie: SimpleCookie = SimpleCookie()
        try:
            cookie.load(header)
        except CookieError:
            continue
        morsel = cookie.get(IDENTITY_COOKIE)
        if morsel is not None and morsel.value and str(morsel["max-age"]).isdigit():
            return morsel.value, int(morsel["max-age"])
    return None


def _clear_session(response: Response) -> None:
    response.delete_cookie(
        IDENTITY_COOKIE, path="/", httponly=True, samesite="lax", secure=_secure_cookie()
    )


class LoginLinkRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    email: str = Field(min_length=1, max_length=320)


class VerifyLinkRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    token: str = Field(min_length=1, max_length=256)


@app.post("/api/auth/login-requests", status_code=202, dependencies=[JsonOnly])
def request_login_link(body: LoginLinkRequest, request: Request, identity: Identity) -> Any:
    """Ask Identity to email a sign-in link. The answer is the same for every address."""
    return identity.call(
        "POST",
        "/v1/auth/login-requests",
        json=body.model_dump(),
        headers={"X-Forwarded-For": _client_ip(request)},
    )


@app.post("/api/auth/verify", dependencies=[JsonOnly])
def verify_login_link(
    body: VerifyLinkRequest, request: Request, response: Response, identity: Identity
) -> dict[str, Any]:
    """Use the emailed token once and start a session for this browser."""
    # Any current session goes along, so Identity revokes it (no session fixation).
    answer = identity.send(
        "POST", "/v1/auth/verify", json=body.model_dump(), headers=_identity_headers(request)
    )
    session = _session_from(answer)
    if session is None:
        logger.warning("identity verified a link but returned no session cookie")
        raise UserFacingError(502, "Sign-in is unavailable", "Please try again in a moment.")
    value, max_age = session
    response.set_cookie(
        IDENTITY_COOKIE,
        value,
        max_age=max_age,
        httponly=True,
        samesite="lax",
        secure=_secure_cookie(),
        path="/",
    )
    user = answer.json().get("user") or {}
    return {"user": {"email": user.get("email"), "role": user.get("role")}}


@app.get("/api/me")
def me(request: Request, identity: Identity) -> Any:
    """Who is signed in, or 401. A guest gets 401 without a call to Identity."""
    if not request.cookies.get(IDENTITY_COOKIE):
        return _error(401, "Not signed in", "Sign in to see your account.")
    try:
        current = identity.call("GET", "/v1/me", headers=_identity_headers(request))
    except UserFacingError as error:
        if error.status != 401:
            raise
        # Expired or revoked: drop the stale cookie so the page shows the form.
        ended = _error(401, "Not signed in", "Your session has ended. Please sign in again.")
        _clear_session(ended)
        return ended
    return {
        "email": current.get("email"),
        "role": current.get("role"),
        "session": current.get("session"),
    }


@app.post("/api/auth/logout", status_code=204, dependencies=[JsonOnly])
def logout(request: Request, identity: Identity) -> Response:
    """Revoke the session at Identity, then clear the cookie here."""
    if request.cookies.get(IDENTITY_COOKIE):
        identity.send("POST", "/v1/auth/logout", json={}, headers=_identity_headers(request))
    response = Response(status_code=204)
    _clear_session(response)
    return response


# --- Failure scenario lab (LM-058) ---------------------------------------------------------

LabAccessDependency = Annotated[LabAccess, Depends(get_lab_access)]
RunId = Annotated[str, Path(pattern=r"^[0-9A-Za-z-]{1,80}$")]


def _lab(services: Upstreams, access: LabAccess) -> Upstream:
    if services.lab is None or not access.enabled:
        raise UserFacingError(
            503, "Failure lab is off", "The failure scenario lab is not enabled on this site."
        )
    return services.lab


@app.get("/api/lab")
def lab_overview(request: Request, services: Services, access: LabAccessDependency) -> Any:
    """The scenarios, and whether this visitor may start one."""
    overview = _lab(services, access).call("GET", "/v1/scenarios")
    return {
        **overview,
        "code_required": access.code_required,
        "can_unlock": access.can_unlock,
        "unlocked": access.unlocked(request.cookies.get(LAB_COOKIE)),
    }


class LabCode(BaseModel):
    model_config = ConfigDict(extra="forbid")

    code: str = Field(min_length=1, max_length=256)


@app.post("/api/lab/access")
def unlock_lab(
    body: LabCode, request: Request, response: Response, access: LabAccessDependency
) -> dict[str, bool]:
    retry_after = access.attempts.hit(_client_ip(request))
    if retry_after:
        raise _too_many(retry_after, "Too many attempts. Please wait a moment.")
    if not access.check_code(body.code):
        raise UserFacingError(403, "Wrong access code", "That lab access code is not valid.")
    response.set_cookie(
        LAB_COOKIE,
        access.issue(),
        max_age=PASS_SECONDS,
        httponly=True,
        samesite="strict",
        secure=access.secure_cookie,
        path="/",
    )
    return {"unlocked": True}


@app.delete("/api/lab/access", status_code=204)
def lock_lab(response: Response) -> Response:
    response.delete_cookie(LAB_COOKIE, path="/")
    response.status_code = 204
    return response


class LabRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    scenario_id: str = Field(pattern=r"^[a-z0-9-]{1,64}$")


@app.post("/api/lab/runs", status_code=202)
def start_lab_run(
    body: LabRunRequest, request: Request, services: Services, access: LabAccessDependency
) -> Any:
    lab = _lab(services, access)
    if not access.unlocked(request.cookies.get(LAB_COOKIE)):
        raise UserFacingError(
            403, "Lab is locked", "Enter the lab access code to start a scenario."
        )
    retry_after = access.starts.hit(_client_ip(request))
    if retry_after:
        raise _too_many(retry_after, "Too many scenarios were started. Please wait a moment.")
    return lab.call("POST", "/v1/runs", json=body.model_dump())


@app.get("/api/lab/runs")
def lab_runs(services: Services, access: LabAccessDependency) -> Any:
    return _lab(services, access).call("GET", "/v1/runs")


@app.get("/api/lab/runs/{run_id}")
def lab_run(run_id: RunId, services: Services, access: LabAccessDependency) -> Any:
    return _lab(services, access).call("GET", f"/v1/runs/{run_id}")
