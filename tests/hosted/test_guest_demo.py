"""Hosted smoke: the public landing page and guest demo (LM-051).

Everything goes through the public gateway, as a visitor's browser would:
the landing page, the demo page, and the web app's guest API. Each guest is
its own HTTP client, so it has its own session cookie and nothing leaks
between guests or into the shared gateway client.

The guest's wallet is created by the web app when the demo starts. The reward
is this run's ``smoke-<run_id>-guest-demo`` fixture, so the inventory it uses
is known and no other run touches it.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any

import httpx
import pytest

from tests.hosted._support import (
    SAGA_AUDIT_TRAILS,
    TERMINAL_STATUSES,
    Deadline,
    Diagnostics,
    Settings,
    make_client,
    requires_hosted,
    wait_for,
)

pytestmark = requires_hosted

COOKIE = "ledgermesh_guest"
GUEST_POINTS = 1_000
# The status timeline of a 2PC redemption that commits (two_phase_commit.py).
TWO_PHASE_COMMIT_TRAIL = ["REQUESTED", "PREPARING", "COMMIT_DECIDED", "COMMITTED"]
# ... and one that aborts because Catalog votes NO.
TWO_PHASE_COMMIT_ABORT_TRAIL = ["REQUESTED", "PREPARING", "ABORT_DECIDED", "ABORTED"]
# Always sold out (infra/staging/demo_rewards.py): the demo's failure case.
SOLD_OUT_REWARD = "demo-hoodie"


class Guest:
    """One visitor: their own client, so their own session cookie."""

    def __init__(self, settings: Settings, deadline: Deadline, diagnostics: Diagnostics):
        self.settings = settings
        self.deadline = deadline
        self.diagnostics = diagnostics
        self.http = make_client(settings)
        self.session: dict[str, Any] = {}

    def close(self) -> None:
        self.http.close()

    def start(self) -> dict[str, Any]:
        response = self.http.post("/api/guest-sessions")
        assert response.status_code == 201, f"start demo: HTTP {response.status_code}"
        assert COOKIE in response.cookies, "starting the demo must set the session cookie"
        set_cookie = response.headers.get("set-cookie", "").lower()
        assert "httponly" in set_cookie and "secure" in set_cookie, set_cookie
        self.session = response.json()
        return self.session

    def redeem(self, scenario: str, reward: str, mode: str) -> dict[str, Any]:
        key = self.settings.idempotency_key(scenario)
        response = self.http.post(
            "/api/demo/redemptions",
            json={"reward_id": reward, "quantity": 1, "coordination_mode": mode},
            headers={"Idempotency-Key": key},
        )
        entry = self.diagnostics.redemption(scenario)
        entry.update(idempotency_key=key, http_status=response.status_code)
        assert response.status_code == 202, f"{scenario}: HTTP {response.status_code}"
        created = response.json()
        self.diagnostics.observe(scenario, created)
        return created

    def wait_until_final(self, scenario: str, transaction_id: str) -> dict[str, Any]:
        def fetch() -> dict[str, Any]:
            response = self.http.get(f"/api/demo/redemptions/{transaction_id}")
            assert response.status_code == 200, f"{scenario}: HTTP {response.status_code}"
            body = response.json()
            self.diagnostics.observe(scenario, body["redemption"])
            return body

        remaining = self.deadline.remaining()
        if remaining <= 0:
            pytest.fail("the hosted smoke run used its whole time budget")
        return wait_for(
            fetch,
            lambda body: body["redemption"]["status"] in TERMINAL_STATUSES,
            what=f"{scenario} to finish",
            timeout=min(self.settings.wait_seconds, remaining),
            describe=lambda body: body["redemption"]["status"],
        )


@pytest.fixture
def guests(settings: Settings, deadline: Deadline, diagnostics: Diagnostics) -> Iterator[Any]:
    made: list[Guest] = []

    def new_guest() -> Guest:
        guest = Guest(settings, deadline, diagnostics)
        made.append(guest)
        return guest

    yield new_guest
    for guest in made:
        guest.close()


def test_the_landing_page_is_public(client: httpx.Client):
    response = client.get("/")
    assert response.status_code == 200, f"GET /: HTTP {response.status_code}"
    assert response.headers["content-type"].startswith("text/html")
    assert 'id="try-demo"' in response.text and 'href="/demo"' in response.text
    assert "set-cookie" not in response.headers, "the landing page must not start a session"


def test_the_demo_page_and_its_files_are_served(client: httpx.Client):
    response = client.get("/demo")
    assert response.status_code == 200, f"GET /demo: HTTP {response.status_code}"
    assert response.headers["content-type"].startswith("text/html")
    for name in ("demo.js", "ui.js", "polling.js", "styles.css"):
        asset = client.get(f"/static/{name}")
        assert asset.status_code == 200, f"GET /static/{name}: HTTP {asset.status_code}"


def test_the_demo_lists_its_own_rewards_and_no_test_rewards(client: httpx.Client):
    # infra/staging/demo_rewards.py creates them on every deploy.
    response = client.get("/api/rewards")
    assert response.status_code == 200, f"GET /api/rewards: HTTP {response.status_code}"
    listed = {reward["reward_id"]: reward for reward in response.json()}
    for reward_id in ("demo-coffee", "demo-movie", "demo-book", "demo-earbuds"):
        assert reward_id in listed, f"{reward_id} is missing from the demo"
        assert listed[reward_id]["available_inventory"] > 0, f"{reward_id} is sold out"
    assert not [r for r in listed if r.startswith("smoke-")], "test rewards are listed"
    # The demo's failure case is listed even though it is sold out.
    assert SOLD_OUT_REWARD in listed, f"{SOLD_OUT_REWARD} is missing from the demo"
    assert listed[SOLD_OUT_REWARD]["available_inventory"] == 0, f"{SOLD_OUT_REWARD} has stock"


def test_a_guest_sees_2pc_abort_and_a_saga_refund_on_the_sold_out_reward(guests):
    # demo-hoodie is never restocked (demo_rewards.py), so every guest shares it
    # safely and no run fixture is needed.
    guest = guests()
    guest.start()

    expected = {
        "two_phase_commit": ("ABORTED", TWO_PHASE_COMMIT_ABORT_TRAIL),
        "saga": ("COMPENSATED", SAGA_AUDIT_TRAILS["COMPENSATED"]),
    }
    for mode, (final, trail) in expected.items():
        scenario = f"guest-demo-sold-out-{mode}"
        created = guest.redeem(scenario, SOLD_OUT_REWARD, mode)
        body = guest.wait_until_final(scenario, created["transaction_id"])
        redemption = body["redemption"]
        assert redemption["status"] == final, f"{scenario}: {redemption['status']}"
        assert [step["to_status"] for step in body["timeline"]] == trail, scenario

    # 2PC never took the points; the Saga took them and gave them back.
    current = guest.http.get("/api/guest-sessions/current")
    assert current.status_code == 200, f"current session: HTTP {current.status_code}"
    assert current.json()["wallet"]["available_points"] == GUEST_POINTS


def test_a_guest_redeems_with_a_saga_and_with_2pc(fixtures_ready: Settings, guests):
    reward = fixtures_ready.fixture_id("guest-demo")
    guest = guests()
    session = guest.start()
    assert session["guest_id"].startswith("guest-")
    assert session["wallet"]["available_points"] == GUEST_POINTS
    assert session["transactions"] == []

    expected = {"saga": ("COMPLETED", SAGA_AUDIT_TRAILS["COMPLETED"])}
    expected["two_phase_commit"] = ("COMMITTED", TWO_PHASE_COMMIT_TRAIL)
    created_ids = []
    for mode, (final, trail) in expected.items():
        scenario = f"guest-demo-{mode}"
        created = guest.redeem(scenario, reward, mode)
        transaction_id = created["transaction_id"]
        assert str(uuid.UUID(transaction_id)) == transaction_id
        assert created["coordination_mode"] == mode
        created_ids.append(transaction_id)

        body = guest.wait_until_final(scenario, transaction_id)
        redemption = body["redemption"]
        assert redemption["transaction_id"] == transaction_id
        assert redemption["coordination_mode"] == mode
        assert redemption["status"] == final, f"{scenario}: {redemption['status']}"
        assert [step["to_status"] for step in body["timeline"]] == trail, scenario

    current = guest.http.get("/api/guest-sessions/current")
    assert current.status_code == 200, f"current session: HTTP {current.status_code}"
    assert current.json()["transactions"] == created_ids
    assert current.json()["wallet"]["available_points"] == GUEST_POINTS - 200


def test_a_guest_cannot_see_another_guests_redemption(fixtures_ready: Settings, guests):
    owner, other = guests(), guests()
    owner.start()
    other.start()
    created = owner.redeem("guest-demo-isolation", fixtures_ready.fixture_id("guest-demo"), "saga")
    path = f"/api/demo/redemptions/{created['transaction_id']}"

    assert owner.http.get(path).status_code == 200
    assert other.http.get(path).status_code == 404
    # A forged cookie and no cookie at all are not sessions.
    stranger = make_client(fixtures_ready)
    try:
        forged = {"Cookie": f"{COOKIE}=e30.forged"}
        assert stranger.get(path, headers=forged).status_code == 401
        assert stranger.get(path).status_code == 401
        assert stranger.get("/api/guest-sessions/current").status_code == 401
    finally:
        stranger.close()
    # Finish the redemption so the run leaves nothing in flight.
    owner.wait_until_final("guest-demo-isolation", created["transaction_id"])


def test_ending_the_demo_ends_the_session(guests):
    guest = guests()
    guest.start()
    assert guest.http.delete("/api/guest-sessions/current").status_code == 204
    assert guest.http.get("/api/guest-sessions/current").status_code == 401
