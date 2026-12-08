"""The failure lab in the web app (LM-058).

The lab service and Coordinators are fakes (``httpx.MockTransport``). Checks
that the code gates starting runs, that attempts and starts are rate-limited,
that only a scenario id reaches the lab, and that the Coordinator upstream
falls over to the next instance when one answers 503.
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from services.web.app.guest import RateLimiter
from services.web.app.lab import COOKIE_NAME, LabAccess
from services.web.app.main import Upstream, Upstreams, app, get_lab_access, get_upstreams
from services.web.tests.test_web import FakeServices

CODE = "lab-code-for-tests"
SCENARIOS = {
    "scenarios": [{"id": "saga-race", "title": "Saga: balance race"}],
    "active_run_id": None,
    "cooldown_seconds": 30,
}
RUN = {"run_id": "20261208T000000Z-saga-race-abc123", "state": "running"}


class Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


class FakeLab:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.busy = False

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        if path == "/v1/scenarios":
            return httpx.Response(200, json=SCENARIOS)
        if path == "/v1/runs" and request.method == "POST":
            if self.busy:
                return httpx.Response(
                    429,
                    json={"title": "Lab is busy", "detail": "Only one scenario runs at a time."},
                    headers={"Retry-After": "17"},
                )
            return httpx.Response(202, json=RUN)
        if path == "/v1/runs":
            return httpx.Response(200, json={"runs": [RUN]})
        if path == f"/v1/runs/{RUN['run_id']}":
            return httpx.Response(200, json=RUN)
        return httpx.Response(404, json={"title": "Run not found", "detail": "Unknown run."})


def make_access(*, code: str | None = CODE, required: bool = True, clock=None) -> LabAccess:
    return LabAccess(
        url="http://lab:8090",
        code=code,
        secret=b"k" * 32,
        code_required=required,
        clock=clock or Clock(),
    )


@pytest.fixture
def lab_setup():
    fake = FakeServices()
    lab = FakeLab()
    access = make_access()

    def upstreams() -> Upstreams:
        base = fake.upstreams()
        client = httpx.Client(base_url="http://lab", transport=httpx.MockTransport(lab.handle))
        return Upstreams(
            base.wallet, base.catalog, base.coordinator, Upstream("Failure lab", client)
        )

    app.dependency_overrides[get_upstreams] = upstreams
    app.dependency_overrides[get_lab_access] = lambda: access
    yield TestClient(app), lab, access
    app.dependency_overrides.clear()


def unlock(client: TestClient) -> None:
    response = client.post("/api/lab/access", json={"code": CODE})
    assert response.status_code == 200, response.text


def test_the_lab_page_is_served(lab_setup) -> None:
    client, _, _ = lab_setup
    page = client.get("/lab")
    assert page.status_code == 200
    assert '<script type="module" src="/static/lab.js">' in page.text
    assert 'id="run-invariants"' in page.text


def test_overview_is_public_and_says_it_is_locked(lab_setup) -> None:
    client, _, _ = lab_setup
    body = client.get("/api/lab").json()
    assert body["scenarios"] == SCENARIOS["scenarios"]
    assert body["code_required"] is True
    assert body["unlocked"] is False


def test_starting_a_run_needs_the_code(lab_setup) -> None:
    client, lab, _ = lab_setup
    response = client.post("/api/lab/runs", json={"scenario_id": "saga-race"})
    assert response.status_code == 403
    assert not [r for r in lab.requests if r.method == "POST"]


def test_a_wrong_code_is_refused_and_sets_no_cookie(lab_setup) -> None:
    client, _, _ = lab_setup
    response = client.post("/api/lab/access", json={"code": "guess"})
    assert response.status_code == 403
    assert COOKIE_NAME not in response.cookies


def test_the_right_code_unlocks_and_runs_start(lab_setup) -> None:
    client, lab, _ = lab_setup
    unlock(client)
    assert client.get("/api/lab").json()["unlocked"] is True

    response = client.post("/api/lab/runs", json={"scenario_id": "saga-race"})
    assert response.status_code == 202
    assert response.json() == RUN
    (sent,) = [r for r in lab.requests if r.method == "POST"]
    assert sent.read() == b'{"scenario_id":"saga-race"}'  # only the scenario id


def test_the_cookie_holds_no_code_and_is_http_only(lab_setup) -> None:
    client, _, _ = lab_setup
    response = client.post("/api/lab/access", json={"code": CODE})
    header = response.headers["set-cookie"]
    assert CODE not in header
    assert "HttpOnly" in header
    assert "samesite=strict" in header.lower()


def test_a_forged_or_expired_pass_is_refused() -> None:
    clock = Clock()
    access = make_access(clock=clock)
    good = access.issue()
    assert access.unlocked(good)
    payload, signature = good.split(".")
    assert not access.unlocked(f"{int(payload) + 9999}.{signature}")
    assert not access.unlocked("not-a-pass")
    assert not access.unlocked(None)
    clock.now += 3 * 3600
    assert not access.unlocked(good)


def test_a_guest_cookie_signature_cannot_open_the_lab() -> None:
    access = make_access()
    other = LabAccess(url="x", code=CODE, secret=b"other" * 8, code_required=True)
    assert not access.unlocked(other.issue())


def test_wrong_codes_are_rate_limited(lab_setup) -> None:
    client, _, access = lab_setup
    access.attempts = RateLimiter(limit=2)
    for _ in range(2):
        assert client.post("/api/lab/access", json={"code": "nope"}).status_code == 403
    limited = client.post("/api/lab/access", json={"code": CODE})
    assert limited.status_code == 429
    assert int(limited.headers["Retry-After"]) > 0


def test_starts_are_rate_limited(lab_setup) -> None:
    client, _, access = lab_setup
    access.starts = RateLimiter(limit=1)
    unlock(client)
    assert client.post("/api/lab/runs", json={"scenario_id": "saga-race"}).status_code == 202
    assert client.post("/api/lab/runs", json={"scenario_id": "saga-race"}).status_code == 429


def test_a_busy_lab_passes_on_retry_after(lab_setup) -> None:
    client, lab, _ = lab_setup
    lab.busy = True
    unlock(client)
    response = client.post("/api/lab/runs", json={"scenario_id": "saga-race"})
    assert response.status_code == 429
    assert response.headers["Retry-After"] == "17"
    assert response.json()["title"] == "Lab is busy"


@pytest.mark.parametrize(
    "body",
    [
        {"scenario_id": "../../v1/scenarios"},
        {"scenario_id": "SAGA RACE"},
        {"scenario_id": "saga-race", "users": 10_000},
        {"scenario_id": "saga-race", "fault": "kill:kafka"},
    ],
)
def test_only_a_plain_scenario_id_is_accepted(lab_setup, body) -> None:
    client, lab, _ = lab_setup
    unlock(client)
    assert client.post("/api/lab/runs", json=body).status_code == 422
    assert not [r for r in lab.requests if r.method == "POST"]


def test_runs_can_be_watched_without_the_code(lab_setup) -> None:
    client, _, _ = lab_setup
    assert client.get(f"/api/lab/runs/{RUN['run_id']}").json() == RUN
    assert client.get("/api/lab/runs").json() == {"runs": [RUN]}
    assert client.get("/api/lab/runs/unknown-run").status_code == 404


def test_run_ids_must_be_a_single_plain_segment(lab_setup) -> None:
    client, lab, _ = lab_setup
    assert client.get("/api/lab/runs/a.b").status_code == 422
    assert not [r for r in lab.requests if "a.b" in str(r.url)]


def test_lock_clears_the_pass(lab_setup) -> None:
    client, _, _ = lab_setup
    unlock(client)
    assert client.delete("/api/lab/access").status_code == 204
    assert client.get("/api/lab").json()["unlocked"] is False


def test_without_a_code_outside_local_nobody_can_start() -> None:
    access = make_access(code=None, required=True)
    assert not access.can_unlock
    assert not access.unlocked(access.issue())
    assert not access.check_code("")


def test_without_a_code_locally_the_lab_is_open() -> None:
    access = make_access(code=None, required=False)
    assert access.can_unlock and access.unlocked(None)


def test_the_lab_is_off_without_a_lab_url() -> None:
    fake = FakeServices()
    app.dependency_overrides[get_upstreams] = fake.upstreams
    app.dependency_overrides[get_lab_access] = lambda: make_access()
    try:
        response = TestClient(app).get("/api/lab")
        assert response.status_code == 503
        assert response.json()["title"] == "Failure lab is off"
    finally:
        app.dependency_overrides.clear()


def test_lab_rewards_are_not_listed_for_visitors(lab_setup) -> None:
    client, _, _ = lab_setup
    rewards = client.get("/api/rewards").json()
    assert all(not r["reward_id"].startswith(("lab-", "smoke-")) for r in rewards)


# ---- Coordinator failover in the web app's upstream -------------------------------------------


def coordinator(status: int, seen: list[str], name: str) -> httpx.Client:
    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(name)
        return httpx.Response(status, json={"transaction_id": "t", "title": "x", "detail": "y"})

    return httpx.Client(base_url=f"http://{name}", transport=httpx.MockTransport(handle))


def test_a_follower_503_falls_over_to_the_leader() -> None:
    seen: list[str] = []
    upstream = Upstream(
        "Coordinator",
        coordinator(503, seen, "follower"),
        (coordinator(202, seen, "leader"),),
    )
    assert upstream.call("POST", "/v1/redemptions", json={}) == {
        "transaction_id": "t",
        "title": "x",
        "detail": "y",
    }
    assert seen == ["follower", "leader"]


def test_an_unreachable_instance_falls_over_too() -> None:
    seen: list[str] = []

    def down(request: httpx.Request) -> httpx.Response:
        seen.append("down")
        raise httpx.ConnectError("refused")

    first = httpx.Client(base_url="http://down", transport=httpx.MockTransport(down))
    upstream = Upstream("Coordinator", first, (coordinator(200, seen, "up"),))
    upstream.call("GET", "/v1/redemptions/x")
    assert seen == ["down", "up"]


def test_when_every_instance_is_a_follower_the_visitor_sees_unavailable() -> None:
    seen: list[str] = []
    upstream = Upstream("Coordinator", coordinator(503, seen, "a"), (coordinator(503, seen, "b"),))
    with pytest.raises(Exception) as error:
        upstream.call("POST", "/v1/redemptions", json={})
    assert error.value.status == 502
    assert seen == ["a", "b"]


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js is not installed")
def test_lab_page_labels() -> None:
    tests = Path(__file__).parent / "lab.test.mjs"
    result = subprocess.run(["node", "--test", str(tests)], capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr
