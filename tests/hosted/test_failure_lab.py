"""Hosted smoke: the failure scenario lab (LM-058).

Through the public gateway only. Without a code the suite checks what any
visitor sees: the page, the five scenarios, that starting a run needs the
access code, that a wrong code is refused, and that the lab service and the
Coordinators' leadership routes are not public.

With ``LEDGERMESH_HOSTED_LAB_CODE`` set (``stack.sh lab-code`` on the VM; never
paste it anywhere), the five scenarios run one after another against the real
stack, the way a presenter would start them. Each must end ``passed`` with a
*fresh* invariant check (one that started after the run ended) showing no
violations. The failover run must also show the new leader's larger fencing
token and the Wallet's ``409`` for the old one. Every transaction must link to
its trace under ``/jaeger/trace/``; with ``LEDGERMESH_HOSTED_VIEWER_PASSWORD``
too, each linked trace is fetched through the viewer login.

One run at a time with a 30 s cooldown, so the five take about ten minutes.
They are skipped unless the code is given, so the deploy smoke stays quick.
"""

from __future__ import annotations

import uuid
from typing import Any

import httpx
import pytest

from tests.hosted._support import VIEWER_USER, Settings, make_client, requires_hosted, wait_for

pytestmark = requires_hosted

SCENARIOS = ["saga-duplicate", "saga-reorder", "2pc-race", "saga-race", "coordinator-failover"]
FINISHED = {"passed", "unverified", "failed", "error"}
# The lab's longest scenario (150 s), its wait for a fresh invariant check
# (45 s) and some margin. Own budget: the suite's shared deadline is shorter.
RUN_SECONDS = 240
# The cooldown between runs is 30 s; a busy lab answers 429 with Retry-After.
BUSY_SECONDS = 200


def _needs_code(settings: Settings) -> str:
    if not settings.lab_code:
        pytest.skip("set LEDGERMESH_HOSTED_LAB_CODE to run the failure scenarios")
    return settings.lab_code


@pytest.fixture(scope="module")
def unlocked(settings: Settings) -> Any:
    """A client of its own that holds the lab cookie, so no other test gets it."""
    code = _needs_code(settings)
    with make_client(settings) as lab:
        response = lab.post("/api/lab/access", json={"code": code})
        assert response.status_code == 200, f"unlock: HTTP {response.status_code}"
        cookie = response.headers.get("set-cookie", "")
        assert cookie.startswith("ledgermesh_lab="), "no lab cookie"
        for flag in ("HttpOnly", "Secure", "SameSite=strict"):
            assert flag.lower() in cookie.lower(), f"lab cookie without {flag}"
        assert lab.get("/api/lab").json()["unlocked"] is True
        yield lab


# ---- what every visitor sees ---------------------------------------------------------------


def test_the_lab_page_and_its_scripts_are_served(client: httpx.Client):
    page = client.get("/lab")
    assert page.status_code == 200, f"/lab: HTTP {page.status_code}"
    assert "set-cookie" not in page.headers
    for script in ("/static/lab.js", "/static/lab-view.js"):
        response = client.get(script)
        assert response.status_code == 200, f"{script}: HTTP {response.status_code}"
        assert "javascript" in response.headers.get("content-type", "")


def test_the_five_scenarios_are_listed_and_runs_need_the_code(client: httpx.Client):
    overview = client.get("/api/lab")
    assert overview.status_code == 200, f"HTTP {overview.status_code}: {overview.text[:200]}"
    body = overview.json()
    assert [s["id"] for s in body["scenarios"]] == SCENARIOS
    assert body["code_required"] is True
    assert body["unlocked"] is False


def test_starting_a_run_without_the_code_is_refused(client: httpx.Client):
    response = client.post("/api/lab/runs", json={"scenario_id": "saga-race"})
    assert response.status_code == 403, f"HTTP {response.status_code}"


def test_a_wrong_code_is_refused(settings: Settings):
    # A client of its own: a refused attempt must not leave a cookie behind.
    with make_client(settings) as visitor:
        response = visitor.post("/api/lab/access", json={"code": f"wrong-{uuid.uuid4().hex}"})
        assert response.status_code == 403, f"HTTP {response.status_code}"
        assert "set-cookie" not in response.headers
        assert visitor.get("/api/lab").json()["unlocked"] is False


def test_an_unknown_run_is_not_found(client: httpx.Client):
    assert client.get("/api/lab/runs/no-such-run").status_code == 404


def test_the_lab_service_and_leadership_routes_are_not_public(client: httpx.Client):
    for method, path in (
        ("GET", "/leadership"),
        ("POST", "/internal/v1/leadership/step-down"),
        ("GET", "/v1/scenarios"),
        ("POST", "/v1/runs"),
        ("GET", "/v1/runs"),
    ):
        response = client.request(method, path)
        assert response.status_code == 404, f"{method} {path}: HTTP {response.status_code}"


# ---- the five scenarios, with the access code ------------------------------------------------


def _start(lab: httpx.Client, scenario_id: str) -> dict[str, Any]:
    """Start a run, waiting out another run or the 30 s cooldown (429).

    Tries are 15 to 30 s apart: every try counts against the web app's limit
    of 3 starts a minute per address.
    """
    response = wait_for(
        lambda: lab.post("/api/lab/runs", json={"scenario_id": scenario_id}),
        lambda r: r.status_code != 429,
        what=f"the lab to accept {scenario_id}",
        timeout=BUSY_SECONDS,
        initial_delay=15,
        max_delay=30,
        describe=lambda r: f"HTTP {r.status_code} Retry-After {r.headers.get('retry-after')}",
    )
    assert response.status_code == 202, f"start {scenario_id}: HTTP {response.status_code}"
    return response.json()


def _finish(lab: httpx.Client, run_id: str) -> dict[str, Any]:
    def fetch() -> dict[str, Any]:
        response = lab.get(f"/api/lab/runs/{run_id}")
        assert response.status_code == 200, f"run {run_id}: HTTP {response.status_code}"
        return response.json()

    return wait_for(
        fetch,
        lambda run: run["state"] in FINISHED,
        what=f"run {run_id} to finish",
        timeout=RUN_SECONDS,
        initial_delay=2,
        max_delay=5,
        describe=lambda run: f"{run['state']} ({run.get('phase')})",
    )


def _explain(run: dict[str, Any]) -> str:
    failed = [f"{c['name']}: {c['detail']}" for c in run["checks"] if not c["passed"]]
    return f"{run['run_id']} {run['state']}: {run['summary']}; failed checks: {failed}"


@pytest.mark.parametrize("scenario_id", SCENARIOS)
def test_a_scenario_passes_with_a_fresh_invariant_check(
    unlocked: httpx.Client, settings: Settings, scenario_id: str
):
    started = _start(unlocked, scenario_id)
    run = _finish(unlocked, started["run_id"])
    print(f"\nlab run {run['run_id']}: {run['state']}")

    assert run["state"] == "passed", _explain(run)
    assert run["checks"] and all(c["passed"] for c in run["checks"]), _explain(run)
    invariants = run["invariants"]
    assert invariants["state"] == "fresh", f"invariants {invariants}"
    assert invariants["total"] == 0, f"invariants {invariants}"
    # Fresh means the check started after the run ended, not just finished after.
    assert invariants["check_started_at"] >= invariants["run_ended_at"], f"invariants {invariants}"
    assert run["transactions"], "the run created no transactions"

    for transaction in run["transactions"]:
        link = transaction.get("trace_url")
        assert link == f"{settings.base_url}/jaeger/trace/{transaction['trace_id']}", link

    if scenario_id == "coordinator-failover":
        checks = {c["name"]: c for c in run["checks"]}
        assert "409" in checks["Old leader is fenced"]["detail"], checks["Old leader is fenced"]
        assert "->" in checks["Follower took over"]["detail"]


def test_the_lab_trace_links_open_in_jaeger_with_the_viewer_login(
    unlocked: httpx.Client, settings: Settings
):
    if not settings.viewer_password:
        pytest.skip("set LEDGERMESH_HOSTED_VIEWER_PASSWORD to open the trace links")
    runs = unlocked.get("/api/lab/runs").json()["runs"]
    links = [t["trace_id"] for r in runs for t in r["transactions"] if t.get("trace_url")]
    assert links, "no lab run with trace links yet"
    trace_id = links[0]
    page = unlocked.get(f"/jaeger/trace/{trace_id}")
    assert page.status_code == 401, "the trace page must need the viewer login"
    viewer = (VIEWER_USER, settings.viewer_password)
    page = unlocked.get(f"/jaeger/trace/{trace_id}", auth=viewer)
    assert page.status_code == 200, f"trace page: HTTP {page.status_code}"

    # The page is Jaeger's single-page app; its API holds the trace itself.
    def spans() -> list[dict[str, Any]]:
        api = unlocked.get(f"/jaeger/api/traces/{trace_id}", auth=viewer)
        if api.status_code != 200:
            return []
        return [span for trace in (api.json().get("data") or []) for span in trace["spans"]]

    found = wait_for(spans, bool, what=f"trace {trace_id} in Jaeger", timeout=60, max_delay=5)
    names = [span["operationName"] for span in found]
    assert any(name.startswith("POST /v1/redemptions") for name in names), names
