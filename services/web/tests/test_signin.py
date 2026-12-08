"""Passwordless sign-in through the web app (LM-052).

The Identity Service is a fake (``httpx.MockTransport``) that answers like the
real one: a fixed 202 for every login request, a session cookie on verify, and
401 for an unknown session. The other upstreams are the usual fakes, so the
guest demo is exercised alongside.
"""

from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from services.web.app.guest import GuestDemo, GuestSettings
from services.web.app.main import Upstream, app, get_guest_demo, get_identity, get_upstreams
from services.web.tests.test_guest import GuestServices
from services.web.tests.test_web import FakeServices

STATIC = Path(__file__).parents[1] / "app" / "static"
ACCEPTED = {
    "message": "If this address can receive email, a sign-in link is on its way. "
    "It expires in 15 minutes."
}
TOKEN = "t" * 43
SESSION = "s" * 43
USER = {"id": "8d7c7d6e-1111-4d4d-9a9a-0123456789ab", "email": "alice@example.com", "role": "user"}
SESSION_VIEW = {"expires_at": "2026-12-07T22:00:00Z", "idle_expires_at": "2026-12-07T10:30:00Z"}


class FakeIdentity:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.sessions = {SESSION}
        self.down = False

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.down:
            raise httpx.ConnectError("connection refused", request=request)
        path = request.url.path
        cookie = request.headers.get("cookie", "")
        signed_in = any(f"lm_session={s}" == cookie for s in self.sessions)
        if path == "/v1/auth/login-requests":
            return httpx.Response(202, json=ACCEPTED)
        if path == "/v1/auth/verify":
            if httpx.Response(200, content=request.content).json()["token"] != TOKEN:
                return httpx.Response(
                    400,
                    json={
                        "title": "Sign-in link is invalid",
                        "detail": "This link is invalid or has expired. Request a new one.",
                    },
                )
            return httpx.Response(
                200,
                json={"user": USER, "session": SESSION_VIEW},
                headers={
                    "set-cookie": f"lm_session={SESSION}; HttpOnly; Max-Age=43200; "
                    "Path=/; SameSite=lax; Secure"
                },
            )
        if path == "/v1/me":
            if not signed_in:
                return httpx.Response(401, json={"title": "Not signed in", "detail": "x"})
            return httpx.Response(
                200, json={**USER, "email_verified_at": None, "session": SESSION_VIEW}
            )
        if path == "/v1/auth/logout":
            self.sessions.clear()
            return httpx.Response(204)
        return httpx.Response(404)

    def upstream(self) -> Upstream:
        return Upstream(
            "Sign-in",
            httpx.Client(base_url="http://identity", transport=httpx.MockTransport(self.handle)),
        )


@pytest.fixture
def identity():
    fake = FakeIdentity()
    app.dependency_overrides[get_identity] = fake.upstream
    app.dependency_overrides[get_upstreams] = FakeServices().upstreams
    yield fake
    app.dependency_overrides.clear()


@pytest.fixture
def client(identity):
    return TestClient(app, raise_server_exceptions=False)


JSON = {"Content-Type": "application/json"}


def sign_in(client) -> httpx.Response:
    return client.post("/api/auth/verify", json={"token": TOKEN})


# --- Pages --------------------------------------------------------------------------


@pytest.mark.parametrize("path", ["/signin", "/auth/verify"])
def test_the_sign_in_page_is_served_without_referrer_or_caching(client, path):
    page = client.get(path)

    assert page.status_code == 200
    assert 'id="signin-form"' in page.text
    assert "Send sign-in link" in page.text
    assert '<script type="module" src="/static/signin.js">' in page.text
    assert page.headers["referrer-policy"] == "no-referrer"
    assert page.headers["cache-control"] == "no-store"
    assert client.get("/static/signin.js").status_code == 200


def test_the_page_has_one_email_field_and_a_signed_in_state():
    page = (STATIC / "signin.html").read_text()

    assert page.count("<input") == 1
    assert 'type="email"' in page
    for marker in ('id="user-email"', 'id="user-role"', 'id="signout"', ">Sign out<"):
        assert marker in page


def test_the_page_matches_the_redesign_and_writes_text_safely():
    page = (STATIC / "signin.html").read_text()
    script = (STATIC / "signin.js").read_text()

    assert "IBM+Plex+Sans" in page
    assert 'class="topbar"' in page and 'class="head-band"' in page
    assert "innerHTML" not in script
    # The token is read from the fragment and removed from the address bar.
    assert "location.hash" in script and "replaceState" in script


@pytest.mark.parametrize("name", ["landing", "demo"])
def test_the_top_bar_links_to_sign_in_and_keeps_the_guest_demo(name):
    page = (STATIC / f"{name}.html").read_text()

    assert '<a class="signin-link" href="/signin">Sign in</a>' in page
    if name == "landing":
        assert 'id="try-demo"' in page and ">Try Demo<" in page
    else:
        assert 'id="start"' in page and ">End demo<" in page


# --- Login requests ---------------------------------------------------------------------


def test_a_login_request_returns_the_generic_answer_and_forwards_the_client_ip(client, identity):
    response = client.post("/api/auth/login-requests", json={"email": "Alice@Example.com"})

    assert response.status_code == 202
    assert response.json() == ACCEPTED
    sent = identity.requests[-1]
    assert sent.method == "POST"
    assert sent.url.path == "/v1/auth/login-requests"
    assert sent.headers["x-forwarded-for"] == "testclient"
    assert "cookie" not in sent.headers


def test_login_requests_must_be_json(client, identity):
    response = client.post("/api/auth/login-requests", data={"email": "alice@example.com"})

    assert response.status_code == 415
    assert identity.requests == []


def test_identity_problems_and_retry_after_pass_through(client, identity):
    def limited(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            429,
            json={"title": "Too many requests", "detail": "Too many requests. Try again later."},
            headers={"Retry-After": "120"},
        )

    identity.handle = limited
    response = client.post("/api/auth/login-requests", json={"email": "alice@example.com"})

    assert response.status_code == 429
    assert response.headers["retry-after"] == "120"
    assert response.json()["title"] == "Too many requests"


def test_identity_down_is_a_clean_503(client, identity):
    identity.down = True

    response = client.post("/api/auth/login-requests", json={"email": "alice@example.com"})

    assert response.status_code == 503
    assert response.json() == {
        "title": "Sign-in is unavailable",
        "detail": "Please try again in a moment.",
    }


# --- Verify, me, logout ---------------------------------------------------------------


def test_verify_sets_an_httponly_lax_session_cookie(client, identity):
    response = sign_in(client)

    assert response.status_code == 200
    assert response.json() == {"user": {"email": "alice@example.com", "role": "user"}}
    header = response.headers["set-cookie"].lower()
    assert header.startswith(f"lm_session={SESSION}")
    assert "httponly" in header and "samesite=lax" in header and "max-age=43200" in header
    assert "secure" not in header  # WEB_COOKIE_SECURE is unset in tests


def test_the_cookie_is_secure_when_configured(client, monkeypatch):
    monkeypatch.setenv("WEB_COOKIE_SECURE", "true")

    assert "secure" in sign_in(client).headers["set-cookie"].lower()


def test_an_invalid_link_sets_no_cookie(client):
    response = client.post("/api/auth/verify", json={"token": "wrong"})

    assert response.status_code == 400
    assert "set-cookie" not in response.headers
    assert response.json()["title"] == "Sign-in link is invalid"


def test_me_without_a_cookie_is_401_without_calling_identity(client, identity):
    response = client.get("/api/me")

    assert response.status_code == 401
    assert identity.requests == []


def test_me_after_sign_in_shows_email_and_role(client, identity):
    sign_in(client)

    response = client.get("/api/me")

    assert response.status_code == 200
    assert response.json()["email"] == "alice@example.com"
    assert response.json()["role"] == "user"
    assert identity.requests[-1].headers["cookie"] == f"lm_session={SESSION}"


def test_an_ended_session_is_401_and_the_cookie_is_cleared(client, identity):
    client.cookies.set("lm_session", "revoked-session-value")

    response = client.get("/api/me")

    assert response.status_code == 401
    assert 'lm_session=""' in response.headers["set-cookie"]


def test_logout_revokes_at_identity_and_clears_the_cookie(client, identity):
    sign_in(client)

    response = client.post("/api/auth/logout", headers=JSON)

    assert response.status_code == 204
    assert identity.requests[-1].url.path == "/v1/auth/logout"
    assert "max-age=0" in response.headers["set-cookie"].lower()
    assert client.get("/api/me").status_code == 401


def test_logout_needs_json_so_a_cross_site_form_cannot_sign_anyone_out(client, identity):
    sign_in(client)

    assert client.post("/api/auth/logout").status_code == 415
    assert identity.sessions == {SESSION}


def test_the_shared_identity_client_never_keeps_a_session_cookie(monkeypatch):
    get_identity.cache_clear()
    identity = get_identity()
    response = httpx.Response(
        200,
        headers={"set-cookie": f"lm_session={SESSION}; Path=/; HttpOnly"},
        request=httpx.Request("POST", "http://identity:8005/v1/auth/verify"),
    )

    identity.client.cookies.extract_cookies(response)

    assert not identity.client.cookies
    get_identity.cache_clear()


def test_the_guest_demo_works_without_identity(client, identity):
    identity.down = True
    app.dependency_overrides[get_upstreams] = GuestServices().upstreams
    demo = GuestDemo.create(GuestSettings(secret=b"s" * 32))
    app.dependency_overrides[get_guest_demo] = lambda: demo

    assert client.get("/demo").status_code == 200
    started = client.post("/api/guest-sessions")
    assert started.status_code == 201
    assert client.get("/api/guest-sessions/current").status_code == 200
    assert identity.requests == []
