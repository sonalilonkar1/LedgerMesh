"""Failure scenario lab: runs allow-listed faults against the stack (LM-058).

An internal service. Only the web app calls it (the public gateway has no
route to it), and the web app only lets a visitor with the lab access code
start a run. Its API:

    GET  /health
    GET  /v1/scenarios            the fixed scenarios and their bounds
    POST /v1/runs                 {"scenario_id": "<id>"} -> 202 with the run
    GET  /v1/runs                 recent runs, newest first
    GET  /v1/runs/{run_id}        one run, polled by the page until it ends

Only one run at a time on the whole stack, with a cooldown after each (429 with
Retry-After otherwise). Runs execute in a background thread and always end:
``passed``, ``failed`` or ``error``.
"""

from __future__ import annotations

import logging
import threading
from functools import lru_cache
from typing import Annotated, Any

from fastapi import Depends, FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from services.lab.app.registry import SCENARIOS
from services.lab.app.runs import Busy, RunStore
from services.lab.app.scenarios import Lab, execute

SERVICE_NAME = "lab"
logger = logging.getLogger(__name__)

app = FastAPI(title="LedgerMesh Failure Lab", version="0.1.0")


@lru_cache
def get_store() -> RunStore:
    return RunStore()


@lru_cache
def get_lab() -> Lab:
    return Lab.from_environment()


def start_in_background(target, *args) -> None:
    threading.Thread(target=target, args=args, name="lab-run", daemon=True).start()


def get_starter():
    return start_in_background


Store = Annotated[RunStore, Depends(get_store)]
LabDependency = Annotated[Lab, Depends(get_lab)]
Starter = Annotated[Any, Depends(get_starter)]


def _problem(status: int, title: str, detail: str, headers: dict | None = None) -> JSONResponse:
    return JSONResponse(
        status_code=status, content={"title": title, "detail": detail}, headers=headers
    )


@app.get("/health", tags=["health"])
async def health() -> dict[str, str]:
    return {"status": "ok", "service": SERVICE_NAME}


@app.get("/v1/scenarios")
def scenarios(store: Store) -> dict[str, Any]:
    active = store.active
    return {
        "scenarios": [scenario.view() for scenario in SCENARIOS.values()],
        "active_run_id": active.run_id if active else None,
        "cooldown_seconds": store.cooldown_seconds,
    }


class StartRun(BaseModel):
    model_config = ConfigDict(extra="forbid")

    scenario_id: str = Field(min_length=1, max_length=64)


def _run_and_release(store: RunStore, run, lab: Lab) -> None:
    try:
        execute(run, lab)
    finally:
        store.finished(run)


@app.post("/v1/runs", status_code=202, response_model=None)
def start_run(body: StartRun, store: Store, lab: LabDependency, starter: Starter):
    scenario = SCENARIOS.get(body.scenario_id)
    if scenario is None:
        return _problem(404, "Unknown scenario", "Choose one of the listed scenarios.")
    try:
        run = store.start(scenario)
    except Busy as busy:
        return _problem(
            429, "Lab is busy", busy.detail, headers={"Retry-After": str(busy.retry_after)}
        )
    logger.info("lab run %s started", run.run_id)
    starter(_run_and_release, store, run, lab)
    return run.view()


@app.get("/v1/runs")
def recent_runs(store: Store) -> dict[str, Any]:
    return {"runs": [run.view() for run in store.recent()]}


@app.get("/v1/runs/{run_id}", response_model=None)
def get_run(run_id: str, store: Store):
    run = store.get(run_id)
    if run is None:
        return _problem(404, "Run not found", "This run is unknown or too old to keep.")
    return run.view()
