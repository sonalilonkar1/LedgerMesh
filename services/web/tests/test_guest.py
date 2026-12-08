"""Guest demo sessions in the web app (LM-051).

The Wallet and Coordinator are fakes (``httpx.MockTransport``); the session
clock is a test clock, so expiry is tested without waiting.
"""

from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

from services.web.app.guest import (
    COOKIE_NAME,
    GuestDemo,
    GuestSession,
    GuestSettings,
    RateLimiter,
    SessionCodec,
)
from services.web.app.main import app, get_guest_demo, get_upstreams
from services.web.tests.test_web import REDEMPTION, REWARDS, TIMELINE, FakeServices

SECRET = b"s" * 32


class Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


def guest_wallet(user_id: str, points: int = 1000) -> dict:
    return {
        "user_id": user_id,
        "available_points": points,
        "version": 0,
        "updated_at": "2026-12-05T10:00:00Z",
    }


class GuestServices(FakeServices):
    """Creates guest wallets and gives each redemption a new transaction id."""

    def __init__(self) -> None:
        super().__init__()
        self.handlers["wallet"] = self._wallet
        self.modes: dict[str, str] = {}
        self.by_key: dict[str, str] = {}

    def _wallet(self, request: httpx.Request) -> httpx.Response:
        user_id = request.url.path.rsplit("/", 1)[-1]
        return httpx.Response(201 if request.method == "PUT" else 200, json=guest_wallet(user_id))

    def _coordinator(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            mode = httpx.Response(200, content=request.content).json()["coordination_mode"]
            # Like the Coordinator: one Idempotency-Key is one redemption.
            key = request.headers["Idempotency-Key"]
            transaction_id = self.by_key.setdefault(key, str(uuid4()))
            self.modes[transaction_id] = mode
            created = {**REDEMPTION, "transaction_id": transaction_id, "coordination_mode": mode}
            return httpx.Response(202, json=created)
        if request.url.path.endswith("/transitions"):
            return httpx.Response(200, json=TIMELINE)
        # Every redemption has finished by the time the page asks about it.
        transaction_id = request.url.path.rsplit("/", 1)[-1]
        mode = self.modes.get(transaction_id, "saga")
        status = "COMMITTED" if mode == "two_phase_commit" else "COMPLETED"
        return httpx.Response(
            200,
            json={
                **REDEMPTION,
                "transaction_id": transaction_id,
                "coordination_mode": mode,
                "status": status,
            },
        )


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def settings():
    return GuestSettings(secret=SECRET, max_redemptions=3, sessions_per_ip_per_minute=2)


@pytest.fixture
def services(clock, settings):
    fake = GuestServices()
    demo = GuestDemo(
        settings=settings,
        codec=SessionCodec(SECRET, clock=clock),
        session_limiter=RateLimiter(settings.sessions_per_ip_per_minute, clock=clock),
        redemption_limiter=RateLimiter(settings.redemptions_per_session_per_minute, clock=clock),
        clock=clock,
    )
    app.dependency_overrides[get_upstreams] = fake.upstreams
    app.dependency_overrides[get_guest_demo] = lambda: demo
    yield fake
    app.dependency_overrides.clear()


def new_client() -> TestClient:
    return TestClient(app, raise_server_exceptions=False)


def start(client: TestClient) -> dict:
    response = client.post("/api/guest-sessions")
    assert response.status_code == 201, response.text
    return response.json()


def redeem(client: TestClient, mode: str = "saga", key: str | None = None) -> httpx.Response:
    return client.post(
        "/api/demo/redemptions",
        json={"reward_id": "reward-coffee", "quantity": 1, "coordination_mode": mode},
        headers={"Idempotency-Key": key or str(uuid4())},
    )


# --- Starting a demo needs no account ---------------------------------------------


def test_try_demo_creates_a_guest_wallet_and_an_http_only_cookie(services):
    client = new_client()

    response = client.post("/api/guest-sessions")

    assert response.status_code == 201
    body = response.json()
    assert body["guest_id"].startswith("guest-") and len(body["guest_id"]) == 38
    assert body["wallet"]["user_id"] == body["guest_id"]
    assert body["wallet"]["available_points"] == 1000
    assert body["redemptions_left"] == 3
    assert body["expires_in_seconds"] == 3600
    created = services.requests[-1]
    assert (created.method, created.url.path) == ("PUT", f"/v1/guest-wallets/{body['guest_id']}")
    cookie = response.headers["set-cookie"]
    assert cookie.startswith(f"{COOKIE_NAME}=")
    assert "HttpOnly" in cookie and "SameSite=lax" in cookie and "Max-Age=3600" in cookie


def test_each_demo_gets_its_own_guest(services):
    first, second = start(new_client()), start(new_client())

    assert first["guest_id"] != second["guest_id"]


def test_the_current_session_shows_the_guests_own_wallet(services):
    client = new_client()
    guest = start(client)

    response = client.get("/api/guest-sessions/current")

    assert response.status_code == 200
    assert response.json()["wallet"]["user_id"] == guest["guest_id"]
    assert services.requests[-1].url.path == f"/v1/wallets/{guest['guest_id']}"


def test_without_a_session_the_demo_api_answers_401(services):
    client = new_client()

    assert client.get("/api/guest-sessions/current").status_code == 401
    assert redeem(client).status_code == 401
    assert client.get(f"/api/demo/redemptions/{uuid4()}").status_code == 401


def test_ending_the_demo_clears_the_cookie(services):
    client = new_client()
    start(client)

    response = client.delete("/api/guest-sessions/current")

    assert response.status_code == 204
    assert client.get("/api/guest-sessions/current").status_code == 401


# --- Guests redeem as themselves and see only their own data -------------------------


@pytest.mark.parametrize("mode", ["saga", "two_phase_commit"])
def test_a_guest_redeems_as_their_own_guest_id(services, mode):
    client = new_client()
    guest = start(client)

    response = redeem(client, mode)

    assert response.status_code == 202
    sent = services.requests[-1]
    assert (sent.method, sent.url.path) == ("POST", "/v1/redemptions")
    assert httpx.Response(200, content=sent.content).json() == {
        "user_id": guest["guest_id"],
        "reward_id": "reward-coffee",
        "quantity": 1,
        "coordination_mode": mode,
    }
    transaction_id = response.json()["transaction_id"]
    assert client.get("/api/guest-sessions/current").json()["transactions"] == [transaction_id]
    status = client.get(f"/api/demo/redemptions/{transaction_id}")
    assert status.status_code == 200
    assert status.json()["redemption"]["transaction_id"] == transaction_id


def test_a_guest_cannot_choose_whose_points_to_spend(services):
    client = new_client()
    start(client)

    response = client.post(
        "/api/demo/redemptions",
        json={
            "user_id": "user-alice",
            "reward_id": "reward-coffee",
            "quantity": 1,
            "coordination_mode": "saga",
        },
    )

    assert response.status_code == 422
    assert not [r for r in services.requests if r.method == "POST"]


def test_a_guest_cannot_read_another_guests_redemption(services):
    alice, mallory = new_client(), new_client()
    start(alice)
    start(mallory)
    transaction_id = redeem(alice).json()["transaction_id"]
    calls = len(services.requests)

    response = mallory.get(f"/api/demo/redemptions/{transaction_id}")

    assert response.status_code == 404
    assert len(services.requests) == calls


def test_guest_wallets_are_not_reachable_through_the_open_pages(services):
    client = new_client()
    guest = start(client)
    calls = len(services.requests)

    balance = client.get(f"/api/users/{guest['guest_id']}/wallet")
    spend = client.post(
        "/api/redemptions",
        json={
            "user_id": guest["guest_id"],
            "reward_id": "reward-coffee",
            "quantity": 1,
            "coordination_mode": "saga",
        },
    )

    assert balance.status_code == 404
    assert spend.status_code == 404
    assert len(services.requests) == calls


# --- The cookie cannot be forged, and it expires ------------------------------------------


def test_a_tampered_cookie_is_not_a_session(services):
    client = new_client()
    start(client)
    transaction_id = redeem(client).json()["transaction_id"]
    other_secret = SessionCodec(b"x" * 32)
    forged = other_secret.encode(GuestSession("guest-" + "0" * 32, 2_000_000_000))

    client.cookies.set(COOKIE_NAME, forged)

    assert client.get("/api/guest-sessions/current").status_code == 401
    assert client.get(f"/api/demo/redemptions/{transaction_id}").status_code == 401


@pytest.mark.parametrize("value", ["", "garbage", "a.b.c", "e30.AAAA"])
def test_a_malformed_cookie_is_not_a_session(services, value):
    client = new_client()
    client.cookies.set(COOKIE_NAME, value)

    assert client.get("/api/guest-sessions/current").status_code == 401


def test_a_session_expires_after_an_hour(services, clock):
    client = new_client()
    start(client)
    transaction_id = redeem(client).json()["transaction_id"]

    clock.now += 3599
    assert client.get(f"/api/demo/redemptions/{transaction_id}").status_code == 200
    clock.now += 1
    assert client.get(f"/api/demo/redemptions/{transaction_id}").status_code == 401
    assert redeem(client).status_code == 401


def test_redeeming_does_not_extend_the_session(services, clock):
    client = new_client()
    start(client)
    clock.now += 3000

    redeem(client)

    assert client.get("/api/guest-sessions/current").json()["expires_in_seconds"] == 600


# --- Guest data stays bounded -------------------------------------------------------------


def test_starting_demos_is_rate_limited_per_client(services, clock):
    client = new_client()
    start(client)
    start(client)

    limited = client.post("/api/guest-sessions")

    assert limited.status_code == 429
    assert 1 <= int(limited.headers["retry-after"]) <= 60
    assert sum(r.method == "PUT" for r in services.requests) == 2
    clock.now += 60
    assert client.post("/api/guest-sessions").status_code == 201


def test_a_session_has_a_fixed_number_of_redemptions(services):
    client = new_client()
    start(client)

    results = [redeem(client).status_code for _ in range(4)]

    assert results == [202, 202, 202, 429]
    assert client.get("/api/guest-sessions/current").json()["redemptions_left"] == 0


def test_replaying_an_old_cookie_does_not_reset_the_limit(services):
    # The count is kept by the web app, not in the cookie (review on #124).
    client = new_client()
    start(client)
    first_cookie = client.cookies[COOKIE_NAME]

    results = []
    for _ in range(5):
        client.cookies.set(COOKIE_NAME, first_cookie)
        results.append(redeem(client).status_code)

    assert results == [202, 202, 202, 429, 429]


def test_concurrent_redemptions_are_all_kept_and_share_the_limit(services):
    # Two tabs (or two buttons) redeeming at once hold the same cookie.
    client = new_client()
    start(client)
    cookie = client.cookies[COOKIE_NAME]
    tabs = [new_client() for _ in range(4)]
    for tab in tabs:
        tab.cookies.set(COOKIE_NAME, cookie)

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(redeem, tabs))

    accepted = [r.json()["transaction_id"] for r in results if r.status_code == 202]
    assert sorted(r.status_code for r in results) == [202, 202, 202, 429]
    session = client.get("/api/guest-sessions/current").json()
    assert sorted(session["transactions"]) == sorted(accepted)
    for transaction_id in accepted:
        assert client.get(f"/api/demo/redemptions/{transaction_id}").status_code == 200


def test_a_retried_redemption_is_counted_once(services):
    client = new_client()
    start(client)

    first = redeem(client, key="same-click")
    again = redeem(client, key="same-click")

    assert first.json()["transaction_id"] == again.json()["transaction_id"]
    session = client.get("/api/guest-sessions/current").json()
    assert session["transactions"] == [first.json()["transaction_id"]]
    assert session["redemptions_left"] == 2


def test_a_rejected_redemption_does_not_use_up_the_limit(services):
    client = new_client()
    start(client)
    services.handlers["coordinator"] = lambda request: httpx.Response(503, json={"title": "down"})

    assert redeem(client).status_code == 502

    session = client.get("/api/guest-sessions/current").json()
    assert session["transactions"] == []
    assert session["redemptions_left"] == 3


def test_test_rewards_are_not_listed(services):
    smoke = {**REWARDS[0], "reward_id": "smoke-gh1a1-completed", "name": "Hosted smoke"}
    services.handlers["catalog"] = lambda request: httpx.Response(200, json=[*REWARDS, smoke])

    listed = new_client().get("/api/rewards").json()

    assert [r["reward_id"] for r in listed] == [r["reward_id"] for r in REWARDS]


SOLD_OUT_DEMO = {
    **REWARDS[0],
    "reward_id": "demo-hoodie",
    "name": "Limited edition hoodie",
    "total_inventory": 0,
    "available_inventory": 0,
}


def test_the_sold_out_demo_reward_is_listed_and_other_sold_out_rewards_are_not(services):
    sold_out_other = {**SOLD_OUT_DEMO, "reward_id": "reward-gone", "name": "Gone"}
    sold_out_smoke = {**SOLD_OUT_DEMO, "reward_id": "smoke-gh1a1-sold-out"}
    services.handlers["catalog"] = lambda request: httpx.Response(
        200, json=[*REWARDS, SOLD_OUT_DEMO, sold_out_other, sold_out_smoke]
    )

    listed = new_client().get("/api/rewards").json()

    assert [r["reward_id"] for r in listed] == ["reward-coffee", "demo-hoodie"]
    assert listed[1]["available_inventory"] == 0
    # Catalog hides sold out rewards unless asked; the web app asks.
    assert services.requests[-1].url.params["available_only"] == "false"


@pytest.mark.parametrize(
    ("mode", "final"), [("two_phase_commit", "ABORTED"), ("saga", "COMPENSATED")]
)
def test_a_guest_can_redeem_the_sold_out_reward_and_see_it_fail(services, mode, final):
    """The web app never blocks a sold out reward: the protocol decides, and fails."""
    services.handlers["catalog"] = lambda request: httpx.Response(200, json=[SOLD_OUT_DEMO])
    sent = []
    base = services._coordinator

    def coordinator(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            sent.append(httpx.Response(200, content=request.content).json())
            return base(request)
        response = base(request)
        if request.url.path.endswith("/transitions"):
            return response
        return httpx.Response(200, json={**response.json(), "status": final})

    services.handlers["coordinator"] = coordinator
    client = new_client()
    start(client)

    created = client.post(
        "/api/demo/redemptions",
        json={"reward_id": "demo-hoodie", "quantity": 1, "coordination_mode": mode},
        headers={"Idempotency-Key": str(uuid4())},
    )

    assert created.status_code == 202
    assert sent[0]["reward_id"] == "demo-hoodie" and sent[0]["coordination_mode"] == mode
    view = client.get(f"/api/demo/redemptions/{created.json()['transaction_id']}").json()
    assert view["redemption"]["status"] == final


def test_redemptions_are_rate_limited_per_session():
    limiter = RateLimiter(2, clock=Clock())

    hits = [limiter.hit("guest-a") for _ in range(3)]

    assert hits[:2] == [0, 0]
    assert hits[2] > 0
    assert limiter.hit("guest-b") == 0


# --- Configuration --------------------------------------------------------------------------


def test_a_deployment_must_configure_the_session_secret(monkeypatch):
    monkeypatch.setenv("LEDGERMESH_ENV", "staging")
    monkeypatch.delenv("WEB_SESSION_SECRET", raising=False)

    with pytest.raises(RuntimeError, match="WEB_SESSION_SECRET"):
        GuestSettings.from_environment()


def test_local_runs_work_without_a_configured_secret(monkeypatch):
    monkeypatch.setenv("LEDGERMESH_ENV", "local")
    monkeypatch.delenv("WEB_SESSION_SECRET", raising=False)

    assert len(GuestSettings.from_environment().secret) >= 32


# --- Pages: landing, demo, console --------------------------------------------------------


def test_the_landing_page_is_public_and_links_to_the_demo(services):
    client = new_client()

    page = client.get("/", follow_redirects=False)

    assert page.status_code == 200
    assert "text/html" in page.headers["content-type"]
    assert '<a id="try-demo" class="button large" href="/demo">Try Demo</a>' in page.text
    assert "Two-Phase Commit vs Saga" in page.text
    # No session, no sign-in, no calls to any service just to show the page.
    assert "set-cookie" not in page.headers
    assert "<form" not in page.text and "password" not in page.text.lower()
    assert services.requests == []


def test_the_landing_page_needs_no_script_to_reach_the_demo(services):
    page = new_client().get("/")

    assert "<script" not in page.text
    assert 'href="/demo"' in page.text


def test_the_demo_page_and_its_scripts_are_served(services):
    client = new_client()

    page = client.get("/demo")

    assert page.status_code == 200
    assert '<script type="module" src="/static/demo.js">' in page.text
    assert 'id="rewards"' in page.text and 'value="saga"' in page.text
    for asset in ("demo.js", "ui.js", "polling.js", "styles.css"):
        assert client.get(f"/static/{asset}").status_code == 200, asset


def test_the_demo_page_offers_a_failure_to_try(services):
    client = new_client()

    page = client.get("/demo").text
    script = client.get("/static/demo.js").text
    styles = client.get("/static/styles.css").text

    assert 'id="failure-hint"' in page and "sold out item" in page
    assert '"Sold out"' in script
    # Failure steps are red and compensation steps are the Saga's copper.
    assert ".timeline li.failure strong { color: var(--bad); }" in styles
    assert ".timeline li.compensation strong { color: var(--saga); }" in styles


def test_the_lm011_console_is_still_served(services):
    page = new_client().get("/console")

    assert page.status_code == 200
    assert '<script type="module" src="/static/app.js">' in page.text


def test_an_unauthenticated_visitor_runs_a_saga_and_a_2pc_redemption(services):
    """The whole unauthenticated happy path, as the demo page drives it."""
    client = new_client()
    assert client.get("/").status_code == 200
    assert client.get("/demo").status_code == 200
    assert client.get("/api/guest-sessions/current").status_code == 401

    guest = start(client)
    assert client.get("/api/rewards").status_code == 200

    finished = {}
    for mode in ("saga", "two_phase_commit"):
        created = redeem(client, mode)
        assert created.status_code == 202
        view = client.get(f"/api/demo/redemptions/{created.json()['transaction_id']}").json()
        redemption = view["redemption"]
        assert redemption["transaction_id"] == created.json()["transaction_id"]
        assert redemption["coordination_mode"] == mode
        assert view["timeline"]
        finished[mode] = redemption["status"]

    assert finished == {"saga": "COMPLETED", "two_phase_commit": "COMMITTED"}
    session = client.get("/api/guest-sessions/current").json()
    assert session["guest_id"] == guest["guest_id"]
    assert len(session["transactions"]) == 2
    assert session["redemptions_left"] == 1
