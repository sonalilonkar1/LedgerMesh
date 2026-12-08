import asyncio
import os
from contextlib import asynccontextmanager
from functools import lru_cache
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Request, status
from fastapi.responses import JSONResponse, Response
from ledgermesh_messaging import (
    CorrelationMiddleware,
    MetricsMiddleware,
    configure_logging,
    configure_tracing,
    instrument_fastapi,
    instrument_httpx,
    render_metrics,
)
from ledgermesh_messaging.safeguards import (
    OPERATOR_TOKEN_HEADER,
    install_safeguards,
    restricted_access_allowed,
)
from pydantic import BaseModel, ConfigDict, Field

from services.coordinator.app.errors import CoordinatorError
from services.coordinator.app.leadership import (
    EtcdLeadership,
    leadership_enabled,
)
from services.coordinator.app.models import (
    CreateRedemptionRequest,
    InDoubtTransactionView,
    Problem,
    RecoveryRunResponse,
    RedemptionResponse,
    TransitionView,
)
from services.coordinator.app.recovery import (
    RecoveryWorker,
    TwoPhaseCommitRecovery,
    recovery_enabled,
)
from services.coordinator.app.repository import (
    PostgresCoordinatorRepository,
    database_url,
    get_engine,
)
from services.coordinator.app.service import CoordinatorService
from services.coordinator.app.two_phase_commit import TwoPhaseCommitWorkflow, default_workflow

SERVICE_NAME = "coordinator"
configure_logging(SERVICE_NAME)  # LM-032: JSON logs with shared field names
configure_tracing(SERVICE_NAME)  # LM-033: OpenTelemetry traces (OTLP to Jaeger)
instrument_httpx()  # LM-033: participant and quote calls send traceparent


@asynccontextmanager
async def lifespan(_app: FastAPI):
    worker: RecoveryWorker | None = None
    leadership: EtcdLeadership | None = None
    saga_stop: asyncio.Event | None = None
    saga_task: asyncio.Task | None = None
    if leadership_enabled():
        leadership = get_coordinator_leadership()
        leadership.start()
        # Reuse the API's lease identity: a separate worker process would
        # compete for the same lease and could make the API step down.
        from services.coordinator.app.saga_worker import run as run_saga_worker

        saga_stop = asyncio.Event()
        saga_task = asyncio.create_task(
            run_saga_worker(saga_stop, leadership=leadership, serve_metrics=False),
            name="coordinator-saga-worker",
        )
    if recovery_enabled():
        interval = float(os.environ.get("COORDINATOR_RECOVERY_INTERVAL_SECONDS", "5"))
        worker = RecoveryWorker(
            get_two_phase_commit_recovery(),
            interval,
            is_leader=(lambda: leadership.is_leader) if leadership else (lambda: True),
        )
        worker.start()
    try:
        yield
    finally:
        if worker:
            worker.stop()
        if saga_stop:
            saga_stop.set()
        if saga_task:
            await saga_task
        if leadership:
            leadership.stop()


app = FastAPI(title="LedgerMesh Redemption Coordinator", version="0.1.0", lifespan=lifespan)
app.add_middleware(MetricsMiddleware, service=SERVICE_NAME)
instrument_fastapi(app)
app.add_middleware(CorrelationMiddleware)

# LM-042: internal routes and docs closed outside local/test, safe error bodies.
install_safeguards(app, SERVICE_NAME, database_url=database_url)


@app.get("/metrics", include_in_schema=False)
def metrics() -> Response:
    """Prometheus scrape endpoint (LM-034)."""
    body, content_type = render_metrics()
    return Response(body, media_type=content_type)


@lru_cache
def get_coordinator_service() -> CoordinatorService:
    return CoordinatorService(PostgresCoordinatorRepository(get_engine()))


CoordinatorServiceDependency = Annotated[CoordinatorService, Depends(get_coordinator_service)]


@lru_cache
def get_coordinator_leadership() -> EtcdLeadership:
    return EtcdLeadership()


CoordinatorLeadershipDependency = Annotated[EtcdLeadership, Depends(get_coordinator_leadership)]


def require_leadership(leadership: CoordinatorLeadershipDependency) -> int:
    if not leadership_enabled():
        return 0
    token = leadership.fencing_token
    if not leadership.is_leader or token is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Coordinator is not the active leader; retry the request.",
            headers={"Retry-After": "2"},
        )
    return token


LeadershipGuard = Annotated[int, Depends(require_leadership)]


@lru_cache
def get_two_phase_commit_workflow() -> TwoPhaseCommitWorkflow:
    leadership = get_coordinator_leadership() if leadership_enabled() else None
    token = (
        (lambda: leadership.fencing_token if leadership.is_leader else None) if leadership else None
    )
    return default_workflow(
        PostgresCoordinatorRepository(get_engine()), current_fencing_token=token
    )


TwoPhaseCommitDependency = Annotated[TwoPhaseCommitWorkflow, Depends(get_two_phase_commit_workflow)]


@lru_cache
def get_two_phase_commit_recovery() -> TwoPhaseCommitRecovery:
    repository = PostgresCoordinatorRepository(get_engine())
    leadership = get_coordinator_leadership() if leadership_enabled() else None
    return TwoPhaseCommitRecovery(
        repository,
        get_two_phase_commit_workflow(),
        is_leader=(lambda: leadership.is_leader) if leadership else (lambda: True),
    )


TwoPhaseCommitRecoveryDependency = Annotated[
    TwoPhaseCommitRecovery, Depends(get_two_phase_commit_recovery)
]
IdempotencyKey = Annotated[
    str,
    Header(alias="Idempotency-Key", min_length=1, max_length=128),
]


def require_internal_access(request: Request) -> None:
    # SafeguardMiddleware already closes /internal; this keeps each route explicit.
    if not restricted_access_allowed(request.headers.get(OPERATOR_TOKEN_HEADER)):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)


InternalRouteDependency = Annotated[None, Depends(require_internal_access)]


@app.exception_handler(CoordinatorError)
async def coordinator_error_handler(_request: Request, error: CoordinatorError) -> JSONResponse:
    problem = Problem(
        type=error.problem_type,
        title=error.title,
        status=error.status,
        detail=error.detail,
        transaction_id=error.transaction_id,
    )
    return JSONResponse(
        status_code=error.status,
        content=problem.model_dump(mode="json"),
        media_type="application/problem+json",
    )


@app.get("/health", tags=["health"])
async def health() -> dict[str, str]:
    return {"status": "ok", "service": SERVICE_NAME}


@app.get("/leadership", tags=["health"])
def leadership_status(leadership: CoordinatorLeadershipDependency) -> JSONResponse:
    """Whether this Coordinator is the leader: 200 if it is, 503 if not (LM-058).

    The gateway health-checks this path to send traffic only to the leader, and
    the failure scenario lab reads the fencing token from it. With leadership
    disabled there is a single Coordinator, which always leads with token 0.
    """
    if not leadership_enabled():
        return JSONResponse({"enabled": False, "leader": True, "fencing_token": 0})
    leader = leadership.is_leader
    token = leadership.fencing_token if leader else None
    return JSONResponse(
        {"enabled": True, "leader": leader, "fencing_token": token},
        status_code=status.HTTP_200_OK if leader else status.HTTP_503_SERVICE_UNAVAILABLE,
    )


class StepDownRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # Bounded so a step-down can never keep a member out of the election for long.
    hold_seconds: int = Field(ge=1, le=60)


@app.post("/internal/v1/leadership/step-down", tags=["internal"])
def step_down(
    request: StepDownRequest,
    _internal: InternalRouteDependency,
    leadership: CoordinatorLeadershipDependency,
) -> dict[str, object]:
    """Hand leadership to a follower on purpose (operator only, LM-058).

    The leader revokes its etcd lease and stays out of the election for
    ``hold_seconds``, so a follower takes over with a larger fencing token.
    Used by the failure scenario lab; closed without the operator token.
    """
    if not leadership_enabled():
        raise HTTPException(status.HTTP_409_CONFLICT, "Leadership is not enabled.")
    if not leadership.is_leader:
        raise HTTPException(status.HTTP_409_CONFLICT, "This Coordinator is not the leader.")
    token = leadership.step_down(request.hold_seconds)
    return {"stepped_down": True, "fencing_token": token, "hold_seconds": request.hold_seconds}


@app.post(
    "/v1/redemptions",
    response_model=RedemptionResponse,
    status_code=status.HTTP_202_ACCEPTED,
    responses={409: {"model": Problem}},
    tags=["redemptions"],
)
def create_redemption(
    request: CreateRedemptionRequest,
    idempotency_key: IdempotencyKey,
    service: CoordinatorServiceDependency,
    fencing_token: LeadershipGuard,
) -> RedemptionResponse:
    return service.create(idempotency_key, request, fencing_token=fencing_token)


@app.get(
    "/v1/redemptions/{transaction_id}",
    response_model=RedemptionResponse,
    responses={404: {"model": Problem}},
    tags=["redemptions"],
)
def get_redemption(
    transaction_id: UUID, service: CoordinatorServiceDependency
) -> RedemptionResponse:
    return service.get(transaction_id)


@app.get(
    "/v1/redemptions/{transaction_id}/transitions",
    response_model=list[TransitionView],
    responses={404: {"model": Problem}},
    tags=["redemptions"],
)
def get_redemption_timeline(
    transaction_id: UUID, service: CoordinatorServiceDependency
) -> list[TransitionView]:
    """Read-only transition history for the web app's status timeline (LM-051).

    The web app calls it over the private network; the public gateway does not
    route it. Writes stay on the restricted ``/internal`` route.
    """
    return service.list_transitions(transaction_id)


@app.get(
    "/internal/v1/redemptions/{transaction_id}/transitions",
    response_model=list[TransitionView],
    responses={404: {"model": Problem}},
    tags=["internal"],
)
def list_redemption_transitions(
    transaction_id: UUID,
    service: CoordinatorServiceDependency,
    _internal: InternalRouteDependency,
) -> list[TransitionView]:
    return service.list_transitions(transaction_id)


@app.post(
    "/internal/v1/redemptions/{transaction_id}/execute-2pc",
    response_model=RedemptionResponse,
    responses={404: {"model": Problem}, 409: {"model": Problem}},
    tags=["internal"],
)
def execute_two_phase_commit(
    transaction_id: UUID,
    workflow: TwoPhaseCommitDependency,
    _internal: InternalRouteDependency,
    _leader: LeadershipGuard,
) -> RedemptionResponse:
    return RedemptionResponse.model_validate(workflow.execute(transaction_id), from_attributes=True)


@app.get(
    "/internal/v1/2pc/in-doubt",
    response_model=list[InDoubtTransactionView],
    tags=["internal"],
)
def list_in_doubt_transactions(
    recovery: TwoPhaseCommitRecoveryDependency,
    _internal: InternalRouteDependency,
) -> list[InDoubtTransactionView]:
    return recovery.in_doubt()


@app.post(
    "/internal/v1/2pc/recovery/run",
    response_model=RecoveryRunResponse,
    tags=["internal"],
)
def run_two_phase_commit_recovery(
    recovery: TwoPhaseCommitRecoveryDependency,
    _internal: InternalRouteDependency,
    _leader: LeadershipGuard,
) -> RecoveryRunResponse:
    return recovery.run_once()
