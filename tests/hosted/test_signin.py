"""Hosted smoke: passwordless sign-in and the demo inbox (LM-052).

Through the public gateway only: the sign-in page, the generic answer to a
login request, and that the Mailpit demo inbox is closed without the viewer
login. With ``LEDGERMESH_HOSTED_VIEWER_PASSWORD`` set (the same login as
Grafana and Jaeger), the whole flow runs the way a presenter would: request a
link, read it from the inbox, use it, see the account, use it again (refused)
and sign out. Each run uses its own ``example.com`` address, so a run never
pushes a shared address into the per-address rate limit.
"""

from __future__ import annotations

import re
import uuid
from typing import Any

import httpx
import pytest

from tests.hosted._support import (
    VIEWER_USER,
    Deadline,
    Settings,
    make_client,
    requires_hosted,
    wait_for,
)

pytestmark = requires_hosted

GENERIC = "If this address can receive email, a sign-in link is on its way."
TOKEN = re.compile(r"/auth/verify#token=([A-Za-z0-9_-]+)")


def _address(settings: Settings, label: str) -> str:
    return f"smoke-{settings.run_id or settings.token}-{label}@example.com"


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
    response = client.post(
        "/api/auth/login-requests", json={"email": _address(settings, "generic")}
    )

    assert response.status_code == 202, f"HTTP {response.status_code}: {response.text[:200]}"
    assert response.json()["message"].startswith(GENERIC)
    assert "set-cookie" not in response.headers


def test_signed_out_visitors_have_no_account(client: httpx.Client):
    assert client.get("/api/me").status_code == 401


@pytest.mark.parametrize("path", ["/inbox/", "/inbox", "/inbox/api/v1/messages"])
def test_the_demo_inbox_needs_the_viewer_login(client: httpx.Client, path: str):
    response = client.get(path)
    assert response.status_code == 401, f"GET {path}: HTTP {response.status_code}"
    assert response.headers.get("www-authenticate", "").startswith("Basic"), f"GET {path}"
    wrong = client.get(path, auth=(VIEWER_USER, f"wrong-{uuid.uuid4().hex}"))
    assert wrong.status_code == 401, f"GET {path} with a wrong password: HTTP {wrong.status_code}"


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


def test_a_presenter_signs_in_with_the_link_from_the_demo_inbox(
    client: httpx.Client, settings: Settings, deadline: Deadline
):
    if not settings.viewer_password:
        pytest.skip("LEDGERMESH_HOSTED_VIEWER_PASSWORD is not set")
    viewer = (VIEWER_USER, settings.viewer_password)
    address = _address(settings, "flow")
    visitor = make_client(settings)
    try:
        sent = visitor.post("/api/auth/login-requests", json={"email": address})
        assert sent.status_code == 202, f"HTTP {sent.status_code}: {sent.text[:200]}"

        def search() -> list[dict[str, Any]]:
            response = client.get(
                "/inbox/api/v1/search", params={"query": f'to:"{address}"'}, auth=viewer
            )
            assert response.status_code == 200, f"inbox search: HTTP {response.status_code}"
            return response.json().get("messages") or []

        remaining = deadline.remaining()
        if remaining <= 0:
            pytest.fail("the hosted smoke run used its whole time budget")
        (message, *_) = wait_for(
            search,
            bool,
            what="the sign-in email in the demo inbox",
            timeout=min(settings.wait_seconds, remaining),
            describe=lambda messages: f"{len(messages)} messages",
        )
        body = client.get(f"/inbox/api/v1/message/{message['ID']}", auth=viewer)
        assert body.status_code == 200, f"inbox message: HTTP {body.status_code}"
        match = TOKEN.search(body.json()["Text"])
        assert match, "the email has no /auth/verify#token= link"
        assert f"https://{settings.host}" in body.json()["Text"], "the link is not the public site"

        verified = visitor.post("/api/auth/verify", json={"token": match.group(1)})
        assert verified.status_code == 200, f"verify: HTTP {verified.status_code}"
        cookie = verified.headers.get("set-cookie", "").lower()
        assert cookie.startswith("lm_session=") and "httponly" in cookie and "secure" in cookie
        assert verified.json()["user"] == {"email": address, "role": "user"}

        me = visitor.get("/api/me")
        assert me.status_code == 200 and me.json()["email"] == address

        # The link works once.
        again = make_client(settings)
        try:
            replay = again.post("/api/auth/verify", json={"token": match.group(1)})
            assert replay.status_code == 400, f"replayed link: HTTP {replay.status_code}"
        finally:
            again.close()

        out = visitor.post("/api/auth/logout", json={})
        assert out.status_code == 204
        assert visitor.get("/api/me").status_code == 401
    finally:
        visitor.close()
