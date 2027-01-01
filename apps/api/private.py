"""Optional trusted operator API. Never mounted by the inspector application."""

import hmac
import os
from contextlib import asynccontextmanager
from importlib import import_module
from uuid import UUID

import asyncpg
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from engine import Conflict, Queue, TooLarge
from engine.retention import replay


@asynccontextmanager
async def lifespan(app):
    token = os.environ["ENGINE_API_TOKEN"]
    if not token.strip():
        raise RuntimeError("Configure the private API token")
    app.state.bearer = ("Bearer " + token).encode()
    app.state.queue = Queue(import_module(os.environ["ENGINE_APP"]).registry)
    async with asyncpg.create_pool(
        os.environ["ENGINE_DATABASE_URL"], min_size=1, max_size=6
    ) as pool:
        app.state.pool = pool
        yield


async def authorize(request: Request):
    if not hmac.compare_digest(
        request.headers.get("authorization", "").encode(), app.state.bearer
    ):
        raise HTTPException(401, "Unauthorized", headers={"WWW-Authenticate": "Bearer"})


app = FastAPI(
    lifespan=lifespan,
    dependencies=[Depends(authorize)],
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
)


class Job(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task: str
    payload: object
    idempotency_key: str | None = Field(None, min_length=1, max_length=256)
    max_attempts: int | None = Field(None, ge=1, le=100)
    priority: int = Field(0, ge=-1000, le=1000)


class Node(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(min_length=1, max_length=128)
    task: str
    payload: object


class Workflow(BaseModel):
    model_config = ConfigDict(extra="forbid")
    nodes: list[Node] = Field(min_length=1, max_length=50)
    edges: list[tuple[str, str]] = Field(max_length=200)
    idempotency_key: str = Field(min_length=1, max_length=256)


async def submit(body, response):
    queue = app.state.queue
    async with app.state.pool.acquire() as conn, conn.transaction():
        key = body.idempotency_key
        flow = isinstance(body, Workflow)
        previous = None
        if key:
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", key
            )
            query = (
                "SELECT id FROM workflows WHERE scope=$1 AND key=$2"
                if flow
                else "SELECT id FROM jobs WHERE queue=$1 AND idempotency_key=$2"
            )
            previous = await conn.fetchval(query, queue.name, key)
        try:
            method = queue.submit_workflow if flow else queue.enqueue
            item = await method(conn, **body.model_dump(exclude_unset=True))
        except Conflict as exc:
            raise HTTPException(409, "Submission key conflict") from exc
        except TooLarge as exc:
            raise HTTPException(413, "Payload too large") from exc
        except (KeyError, ValueError) as exc:
            raise HTTPException(422, "Invalid task or request") from exc
        response.status_code = 200 if previous == item else 202
        return {"id": item}


@app.post("/v1/jobs")
async def enqueue(body: Job, response: Response):
    return await submit(body, response)


@app.post("/v1/workflows")
async def workflow(body: Workflow, response: Response):
    return await submit(body, response)


@app.post("/v1/jobs/{job_id}/replay")
async def replay_job(job_id: UUID, response: Response):
    async with app.state.pool.acquire() as c, c.transaction(isolation="read_committed"):
        await c.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", str(job_id)
        )
        previous = await c.fetchval(
            "SELECT id FROM jobs WHERE replay_of_job_id=$1", job_id
        )
        try:
            child = await replay(c, job_id, app.state.queue.registry)
        except KeyError as exc:
            raise HTTPException(409, "Task is unavailable") from exc
        except LookupError as exc:
            raise HTTPException(404, "Missing job") from exc
        except ValueError as exc:
            raise HTTPException(409, "Ineligible job") from exc
        response.status_code = 200 if previous else 202
        return {"id": child}


async def snapshot(item, flow=False):
    query = """SELECT j.id,j.node_name,j.task,j.status,j.attempts,j.max_attempts,j.locked_by,j.lease_expires_at,
        j.heartbeat_count,j.workflow_id,j.replay_of_job_id,j.last_error,j.finished_at,
        (SELECT id FROM jobs s WHERE s.replay_of_job_id=j.id) successor
        FROM jobs j WHERE """ + ("j.workflow_id=$1" if flow else "j.id=$1")
    async with (
        app.state.pool.acquire() as c,
        c.transaction(isolation="repeatable_read", readonly=True),
    ):
        rows = [dict(row) for row in await c.fetch(query, item)]
        if not rows:
            raise HTTPException(404, "Not found")
        events = [
            dict(e)
            for e in await c.fetch(
                "SELECT * FROM job_events WHERE job_id=ANY($1::uuid[]) ORDER BY id",
                [j["id"] for j in rows],
            )
        ]
        if not flow:
            return rows[0] | {"events": events}
        source = await c.fetchval(
            "SELECT replay_of_workflow_id FROM workflows WHERE id=$1", item
        )
        edges = await c.fetch(
            "SELECT parent,child FROM job_dependencies WHERE workflow_id=$1", item
        )
        states = {j["status"] for j in rows}
        status = (
            "failed"
            if "dead" in states
            else "completed"
            if states == {"completed"}
            else "running"
        )
        return dict(
            id=item,
            status=status,
            jobs=rows,
            edges=[dict(e) for e in edges],
            events=events,
            replay_of=source,
        )


@app.get("/v1/jobs/{job_id}")
async def job(job_id: UUID):
    return await snapshot(job_id)


@app.get("/v1/workflows/{run_id}")
async def graph(run_id: UUID):
    return await snapshot(run_id, True)


@app.get("/v1/workers")
async def workers():
    return [
        dict(w)
        for w in await app.state.pool.fetch(
            "SELECT *,last_heartbeat>now()-interval '15 seconds' AS fresh FROM workers ORDER BY last_heartbeat DESC"
        )
    ]


@app.get("/v1/stats")
async def stats():
    return dict(
        await app.state.pool.fetchrow("""
        SELECT count(*) FILTER(WHERE status='queued') AS queued,
          count(*) FILTER(WHERE status='running') AS running,
          min(run_at) FILTER(WHERE status='queued' AND run_at<=now()) AS oldest_ready,
          percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at-started_at))
            FILTER(WHERE status='completed') AS p95_attempt_seconds,
          (SELECT count(*) FROM job_events WHERE event_type='retry_scheduled') AS retries,
          (SELECT count(*) FROM job_events WHERE event_type='lease_expired') AS expiries
        FROM jobs
    """)
    )
