"""Hosted smoke: passwordless sign-in and the demo inbox (LM-052).

Only what a visitor can see through the public gateway: the sign-in page,
the generic answer to a login request, and that the Mailpit demo inbox is
closed without the viewer credentials. The link itself is not followed here:
reading the inbox needs those credentials, which the smoke suite does not get.
Each run requests one link for its own ``example.com`` address, so a run
never pushes a shared address into the per-address rate limit.
"""

from __future__ import annotations

import httpx

from tests.hosted._support import Settings, requires_hosted

pytestmark = requires_hosted

GENERIC = "If this address can receive email, a sign-in link is on its way."


def test_the_sign_in_page_and_its_script_are_served(client: httpx.Client):
    for path in ("/signin", "/auth/verify"):
        page = client.get(path)
        assert page.status_code == 200, f"{path}: HTTP {page.status_code}"
        assert 'id="signin-form"' in page.text
        assert page.headers.get("referrer-policy") == "no-referrer"
        assert "set-cookie" not in page.headers
    script = client.get("/static/signin.js")
    assert script.status_code == 200
    assert "javascript" in script.headers.get("content-type", "")


def test_the_landing_page_links_to_sign_in(client: httpx.Client):
    assert 'href="/signin"' in client.get("/").text


def test_a_login_request_gets_the_generic_answer(client: httpx.Client, settings: Settings):
    address = f"smoke-{settings.run_id or settings.token}@example.com"

    response = client.post("/api/auth/login-requests", json={"email": address})

    assert response.status_code == 202, f"HTTP {response.status_code}: {response.text[:200]}"
    assert response.json()["message"].startswith(GENERIC)
    assert "set-cookie" not in response.headers


def test_signed_out_visitors_have_no_account(client: httpx.Client):
    response = client.get("/api/me")

    assert response.status_code == 401


def test_the_demo_inbox_needs_credentials(client: httpx.Client):
    for path in ("/inbox/", "/inbox/api/v1/messages"):
        response = client.get(path)
        assert response.status_code == 401, f"{path}: HTTP {response.status_code}"
        assert "basic" in response.headers.get("www-authenticate", "").lower()


def test_the_identity_service_is_not_public(client: httpx.Client):
    for method, path in (
        ("POST", "/v1/auth/login-requests"),
        ("GET", "/v1/me"),
        ("GET", "/v1/sessions/introspect"),
        ("GET", "/v1/operator/auth-events"),
    ):
        response = client.request(method, path)
        assert response.status_code == 404, f"{method} {path}: HTTP {response.status_code}"
        assert response.content == b""
