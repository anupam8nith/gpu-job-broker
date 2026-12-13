"""HTTP API (FastAPI). Thin layer: validate input, call the Broker, shape output.

Run:  uvicorn broker.api:app --port 8000      (docs at /docs)
"""

import asyncio
import contextlib
import logging
import time
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .breaker import Breaker
from .clock import iso, parse_ts
from .config import load_settings
from .core import Broker, InvalidJob, KeyConflict, NotFound
from .models import NODE_TYPES, QUEUED, READY, RUNNING
from .service import build_broker, report

TICK_INTERVAL_S = 5  # wall-clock mode only
TICK_STALE_S = 60  # wall mode: not ready if the loop has not ticked for this long
MAX_MINUTES = 60 * 24 * 30  # a job can run for days, but not for more than 30 of them

log = logging.getLogger("broker")


class SubmitRequest(BaseModel):
    team: str = Field(min_length=1, max_length=64)
    gpus: int
    estimated_minutes: float = Field(gt=0, le=MAX_MINUTES, allow_inf_nan=False)
    priority: str = "normal"
    # Simulation only: how long the job "really" runs. Default: its estimate.
    simulated_minutes: float | None = Field(default=None, gt=0, le=MAX_MINUTES, allow_inf_nan=False)


class CompleteRequest(BaseModel):
    outcome: Literal["succeeded", "failed"] = "succeeded"


class AdvanceRequest(BaseModel):
    minutes: float = Field(gt=0, le=60 * 24 * 14)


def job_view(job) -> dict:
    return {
        "id": job.id,
        "team": job.team,
        "gpus": job.gpus,
        "estimated_minutes": job.estimated_minutes,
        "priority": job.priority,
        "state": job.state,
        "submitted_at": iso(job.submitted_at),
        "started_at": iso(job.started_at),
        "ended_at": iso(job.ended_at),
        "node_id": job.node_id,
        "attempts": job.attempts,
    }


def node_view(broker: Broker, node) -> dict:
    return {
        "id": node.id,
        "team": node.team,
        "type": node.type,
        "state": node.state,
        "gpus": node.gpus,
        "free_gpus": broker.free_gpus(node) if node.alive else None,
        "draining": node.draining,
        "provider_id": node.provider_id,
        "launched_at": iso(node.launched_at),
        "ready_at": iso(node.ready_at),
        "ended_at": iso(node.ended_at),
    }


def create_app(broker: Broker | None = None) -> FastAPI:
    settings = broker.s if broker else load_settings()
    logging.basicConfig(level=settings.log_level, format="%(message)s")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.broker = broker or build_broker(settings)
        ticker = None
        app.state.last_tick = time.monotonic()
        if settings.clock_mode == "wall":
            ticker = asyncio.create_task(_tick_forever(app))
        yield
        if ticker:
            ticker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await ticker

    app = FastAPI(title="GPU Job Broker", version="0.1.0", lifespan=lifespan)

    def b() -> Broker:
        return app.state.broker

    @app.exception_handler(RequestValidationError)
    async def bad_request(request: Request, exc: RequestValidationError):
        # Leave out the rejected input: it may not even be valid JSON (1e309 is inf).
        errors = [{"loc": e["loc"], "msg": e["msg"]} for e in exc.errors()]
        return JSONResponse({"detail": errors}, status_code=422)

    @app.post("/jobs", status_code=201)
    def submit(
        req: SubmitRequest,
        response: Response,
        idempotency_key: str | None = Header(default=None, max_length=255),
    ):
        try:
            job, created = b().submit(
                req.team,
                req.gpus,
                req.estimated_minutes,
                req.priority,
                key=idempotency_key,
                run_minutes=req.simulated_minutes,
            )
        except InvalidJob as e:
            raise HTTPException(422, str(e)) from e
        except KeyConflict as e:
            raise HTTPException(409, str(e)) from e
        if not created:
            response.status_code = 200  # replay of an earlier request
        with b().lock:
            return job_view(job)

    @app.get("/jobs/{job_id}")
    def get_job(job_id: str):
        try:
            with b().lock:  # the views read live objects: hold the lock
                return job_view(b().get(job_id))
        except NotFound as e:
            raise HTTPException(404, "job not found") from e

    @app.post("/jobs/{job_id}/cancel")
    def cancel(job_id: str):
        try:
            with b().lock:
                return job_view(b().cancel(job_id))
        except NotFound as e:
            raise HTTPException(404, "job not found") from e

    @app.post("/jobs/{job_id}/complete")
    def complete(job_id: str, req: CompleteRequest):
        try:
            with b().lock:
                return job_view(b().complete(job_id, req.outcome))
        except NotFound as e:
            raise HTTPException(404, "job not found") from e
        except InvalidJob as e:
            raise HTTPException(409, str(e)) from e

    @app.get("/queue")
    def queue():
        with b().lock:
            return [job_view(j) for j in b().queue()]

    @app.get("/nodes")
    def nodes(include_ended: bool = False):
        with b().lock:
            return [node_view(b(), n) for n in b().node_list() if include_ended or n.alive]

    @app.get("/reports/cost")
    def cost(
        start: str = Query(alias="from", description="ISO 8601, e.g. 2025-03-03T00:00:00Z"),
        end: str = Query(alias="to"),
    ):
        try:
            t0, t1 = parse_ts(start), parse_ts(end)
        except ValueError as e:
            raise HTTPException(422, "from/to must be ISO 8601 timestamps") from e
        if t1 <= t0:
            raise HTTPException(422, "to must be after from")
        return {"from": iso(t0), "to": iso(t1), "teams": report(b(), t0, t1)}

    @app.get("/sim/time")
    def sim_time():
        return {"now": iso(b().clock.now()), "clock_mode": settings.clock_mode}

    @app.post("/sim/advance")
    def advance(req: AdvanceRequest):
        if settings.clock_mode != "sim":
            raise HTTPException(409, "clock is in wall mode")
        broker_ = b()
        broker_.advance_to(broker_.clock.now() + req.minutes * 60)
        return {"now": iso(broker_.clock.now())}

    @app.get("/healthz")
    def healthz():
        return {"status": "ok"}  # the process is up and serving

    @app.get("/readyz")
    def readyz():
        broker_ = b()
        try:
            broker_.store.db.execute("SELECT 1").fetchone()
        except Exception as e:  # noqa: BLE001 - any database error means not ready
            raise HTTPException(503, f"database not available: {e}") from e
        if not broker_.ready_checked:
            raise HTTPException(503, "start-up reconcile not finished")
        if settings.clock_mode == "wall" and time.monotonic() - app.state.last_tick > TICK_STALE_S:
            raise HTTPException(503, "control loop has not ticked recently")
        return {"status": "ready"}

    @app.get("/metrics")
    def metrics():
        return Response(render_metrics(b()), media_type="text/plain; version=0.0.4")

    return app


async def _tick_forever(app: FastAPI) -> None:
    """Wall mode: run the control loop every few seconds. One failed tick (say, a
    full disk) is logged and retried; /readyz turns red if ticks keep failing."""
    while True:
        try:
            await asyncio.to_thread(app.state.broker.tick)
            app.state.last_tick = time.monotonic()
        except Exception:
            log.exception("tick failed")
        await asyncio.sleep(TICK_INTERVAL_S)


def render_metrics(broker: Broker) -> str:
    """Prometheus text format, written by hand to avoid another dependency."""
    lines = []
    with broker.lock:
        now = broker.clock.now()
        queued, running = {}, {}
        for j in broker.jobs.values():
            if j.state == QUEUED:
                queued[j.team] = queued.get(j.team, 0) + 1
            elif j.state == RUNNING:
                running[j.team] = running.get(j.team, 0) + 1
        lines.append("# TYPE broker_jobs_queued gauge")
        lines += [f'broker_jobs_queued{{team="{t}"}} {n}' for t, n in sorted(queued.items())]
        lines.append("# TYPE broker_jobs_running gauge")
        lines += [f'broker_jobs_running{{team="{t}"}} {n}' for t, n in sorted(running.items())]
        if queued:
            oldest = min(j.submitted_at for j in broker.jobs.values() if j.state == QUEUED)
            lines.append("# TYPE broker_oldest_queued_job_age_seconds gauge")
            lines.append(f"broker_oldest_queued_job_age_seconds {now - oldest:.0f}")
        alive = [n for n in broker.nodes.values() if n.alive]
        lines.append("# TYPE broker_nodes_alive gauge")
        for t in NODE_TYPES:
            for state in ("booting", READY):
                count = sum(1 for n in alive if n.type == t and n.state == state)
                lines.append(f'broker_nodes_alive{{type="{t}",state="{state}"}} {count}')
        idle = sum(1 for n in alive if n.state == READY and not broker._jobs_on(n))
        lines.append("# TYPE broker_max_nodes gauge")
        lines.append(f"broker_max_nodes {broker.s.max_nodes}")
        lines.append("# TYPE broker_nodes_idle gauge")
        lines.append(f"broker_nodes_idle {idle}")
        lines.append("# TYPE broker_breaker_open gauge")
        br: Breaker = broker.breaker
        for t in NODE_TYPES:
            lines.append(f'broker_breaker_open{{type="{t}"}} {int(not br.allows(t, now))}')
        lines.append("# TYPE broker_provider_bill_total counter")
        lines.append(f"broker_provider_bill_total {broker.provider.bill():.4f}")
    return "\n".join(lines) + "\n"


# Module-level app for `uvicorn broker.api:app`. Settings come from the environment.
app = create_app()
