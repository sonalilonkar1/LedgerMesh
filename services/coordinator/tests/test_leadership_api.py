from fastapi.testclient import TestClient

from services.coordinator.app.main import app, get_coordinator_leadership, get_coordinator_service
from services.coordinator.app.service import CoordinatorService
from services.coordinator.tests.test_core_api import (
    FakeCoordinatorRepository,
    request_payload,
)


class FakeLeadership:
    is_leader = False
    fencing_token = None


def test_nonleader_cannot_create_a_redemption(monkeypatch) -> None:
    repository = FakeCoordinatorRepository()
    leadership = FakeLeadership()
    app.dependency_overrides[get_coordinator_service] = lambda: CoordinatorService(repository)
    app.dependency_overrides[get_coordinator_leadership] = lambda: leadership
    monkeypatch.setenv("COORDINATOR_LEADERSHIP_ENABLED", "true")
    client = TestClient(app)
    try:
        response = client.post(
            "/v1/redemptions",
            headers={"Idempotency-Key": "nonleader"},
            json=request_payload(),
        )
        assert response.status_code == 503
        assert repository.redemptions == {}
    finally:
        app.dependency_overrides.clear()


def test_leader_can_create_a_redemption(monkeypatch) -> None:
    repository = FakeCoordinatorRepository()
    leadership = FakeLeadership()
    leadership.is_leader = True
    leadership.fencing_token = 17
    app.dependency_overrides[get_coordinator_service] = lambda: CoordinatorService(repository)
    app.dependency_overrides[get_coordinator_leadership] = lambda: leadership
    monkeypatch.setenv("COORDINATOR_LEADERSHIP_ENABLED", "true")
    client = TestClient(app)
    try:
        response = client.post(
            "/v1/redemptions",
            headers={"Idempotency-Key": "leader"},
            json=request_payload(),
        )
        assert response.status_code == 202
        assert len(repository.redemptions) == 1
        assert repository.fencing_tokens == [17]
    finally:
        app.dependency_overrides.clear()


def test_metrics_endpoint_includes_shared_and_leadership_metrics() -> None:
    # LM-034 application metrics and LM-038 leadership gauges must be served
    # from the same Prometheus registry/route.
    response = TestClient(app).get("/metrics")

    assert response.status_code == 200
    assert "ledgermesh_transitions_total" in response.text
    assert "ledgermesh_coordinator_leader" in response.text
    assert "ledgermesh_etcd_quorum_available" in response.text


# ---- LM-058: leadership status and operator step-down --------------------------------


class SteppingLeadership(FakeLeadership):
    def __init__(self, *, leader: bool, token: int | None) -> None:
        self.is_leader = leader
        self.fencing_token = token
        self.holds: list[float] = []

    def step_down(self, hold_seconds: float) -> int | None:
        self.holds.append(hold_seconds)
        token, self.is_leader, self.fencing_token = self.fencing_token, False, None
        return token


def leadership_client(leadership) -> TestClient:
    app.dependency_overrides[get_coordinator_leadership] = lambda: leadership
    return TestClient(app)


def test_leadership_status_is_200_for_the_leader(monkeypatch) -> None:
    monkeypatch.setenv("COORDINATOR_LEADERSHIP_ENABLED", "true")
    try:
        response = leadership_client(SteppingLeadership(leader=True, token=22)).get("/leadership")
        assert response.status_code == 200
        assert response.json() == {"enabled": True, "leader": True, "fencing_token": 22}
    finally:
        app.dependency_overrides.clear()


def test_leadership_status_is_503_for_a_follower(monkeypatch) -> None:
    monkeypatch.setenv("COORDINATOR_LEADERSHIP_ENABLED", "true")
    try:
        response = leadership_client(SteppingLeadership(leader=False, token=None)).get(
            "/leadership"
        )
        assert response.status_code == 503
        assert response.json() == {"enabled": True, "leader": False, "fencing_token": None}
    finally:
        app.dependency_overrides.clear()


def test_leadership_status_without_leadership_always_leads(monkeypatch) -> None:
    monkeypatch.delenv("COORDINATOR_LEADERSHIP_ENABLED", raising=False)
    response = TestClient(app).get("/leadership")
    assert response.status_code == 200
    assert response.json() == {"enabled": False, "leader": True, "fencing_token": 0}


def test_leader_steps_down_on_operator_request(monkeypatch) -> None:
    monkeypatch.setenv("COORDINATOR_LEADERSHIP_ENABLED", "true")
    monkeypatch.setenv("LEDGERMESH_ENV", "test")
    leadership = SteppingLeadership(leader=True, token=22)
    try:
        response = leadership_client(leadership).post(
            "/internal/v1/leadership/step-down", json={"hold_seconds": 30}
        )
        assert response.status_code == 200
        assert response.json() == {"stepped_down": True, "fencing_token": 22, "hold_seconds": 30}
        assert leadership.holds == [30]
    finally:
        app.dependency_overrides.clear()


def test_follower_cannot_step_down(monkeypatch) -> None:
    monkeypatch.setenv("COORDINATOR_LEADERSHIP_ENABLED", "true")
    monkeypatch.setenv("LEDGERMESH_ENV", "test")
    leadership = SteppingLeadership(leader=False, token=None)
    try:
        response = leadership_client(leadership).post(
            "/internal/v1/leadership/step-down", json={"hold_seconds": 30}
        )
        assert response.status_code == 409
        assert leadership.holds == []
    finally:
        app.dependency_overrides.clear()


def test_step_down_hold_is_bounded(monkeypatch) -> None:
    monkeypatch.setenv("COORDINATOR_LEADERSHIP_ENABLED", "true")
    monkeypatch.setenv("LEDGERMESH_ENV", "test")
    leadership = SteppingLeadership(leader=True, token=22)
    try:
        client = leadership_client(leadership)
        for hold in (0, 61, 3600):
            response = client.post("/internal/v1/leadership/step-down", json={"hold_seconds": hold})
            assert response.status_code == 422
        assert leadership.holds == []
    finally:
        app.dependency_overrides.clear()


def test_step_down_is_closed_in_staging_without_the_operator_token(monkeypatch) -> None:
    monkeypatch.setenv("COORDINATOR_LEADERSHIP_ENABLED", "true")
    monkeypatch.setenv("LEDGERMESH_ENV", "staging")
    monkeypatch.delenv("LEDGERMESH_OPERATOR_TOKEN", raising=False)
    leadership = SteppingLeadership(leader=True, token=22)
    try:
        response = leadership_client(leadership).post(
            "/internal/v1/leadership/step-down", json={"hold_seconds": 30}
        )
        assert response.status_code == 404
        assert leadership.holds == []
    finally:
        app.dependency_overrides.clear()


def test_step_down_works_in_staging_with_the_operator_token(monkeypatch) -> None:
    token = "o" * 40
    monkeypatch.setenv("COORDINATOR_LEADERSHIP_ENABLED", "true")
    monkeypatch.setenv("LEDGERMESH_ENV", "staging")
    monkeypatch.setenv("LEDGERMESH_OPERATOR_TOKEN", token)
    leadership = SteppingLeadership(leader=True, token=22)
    try:
        response = leadership_client(leadership).post(
            "/internal/v1/leadership/step-down",
            json={"hold_seconds": 30},
            headers={"X-LedgerMesh-Operator-Token": token},
        )
        assert response.status_code == 200
        assert leadership.holds == [30]
    finally:
        app.dependency_overrides.clear()
