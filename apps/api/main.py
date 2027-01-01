"""Serve the browser demo. Private endpoints live in a separate ASGI app."""

import asyncio
import hmac
import logging
import os
import secrets
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Literal
from uuid import UUID

import asyncpg
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict

from engine.store.migrate import migrate

from . import store


async def janitor(pool):
    while True:
        try:
            async with pool.acquire() as conn:
                await store.maintain(conn)
        except (asyncpg.PostgresError, OSError):
            logging.exception("Demo maintenance failed")
        await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(app):
    async with asyncpg.create_pool(
        os.environ["ENGINE_DATABASE_URL"], min_size=2, max_size=10
    ) as pool:
        async with pool.acquire() as c:
            for package in ("engine", "apps.demo", "apps.api"):
                await migrate(c, package=package)
            await store.maintain(c)
            app.state.key = (
                await c.fetchval("SELECT signing_key FROM demo_config")
            ).encode()
        app.state.pool = pool
        task = asyncio.create_task(janitor(pool))
        try:
            yield
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)


@app.middleware("http")
async def headers(request: Request, call_next):
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store"
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; frame-ancestors 'none'; style-src 'self' 'unsafe-inline'; base-uri 'none'"
    )
    response.headers["X-Content-Type-Options"] = "nosniff"
    return response


class NewRun(BaseModel):
    model_config = ConfigDict(extra="forbid")
    preset: Literal["normal", "retry", "fail", "pause", "crash"] = "normal"


class Action(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["pause", "crash", "retry", "fail"]


def sign(value):
    return hmac.digest(app.state.key, value.encode(), "sha256").hex()


def session(req: Request, res: Response | None = None):
    sid, _, mac = req.cookies.get("relay", "").partition(".")
    if not (len(sid) == 48 and hmac.compare_digest(mac.encode(), sign(sid).encode())):
        if res is None:
            raise HTTPException(403, "Refresh to open a session.")
        sid = secrets.token_hex(24)
        res.set_cookie(
            "relay",
            sid + "." + sign(sid),
            httponly=True,
            samesite="strict",
            secure=req.url.scheme == "https",
            max_age=86400,
        )
    if req.method == "POST":
        origin = req.headers.get("origin")
        if (
            origin and origin != str(req.base_url).rstrip("/")
        ) or not hmac.compare_digest(
            sign("csrf" + sid).encode(), req.headers.get("x-relay-csrf", "").encode()
        ):
            raise HTTPException(403, "Refresh to renew your session.")
    return sid


@app.get("/demo")
async def dashboard(request: Request, response: Response, run: UUID | None = None):
    sid = session(request, response)
    async with (
        app.state.pool.acquire() as c,
        c.transaction(isolation="repeatable_read", readonly=True),
    ):
        runs = await store.summary(c, sid)
        if run:
            await store.own(c, sid, run)
        elif runs:
            run = runs[0]["id"]
        workers = await c.fetch(
            """
            SELECT DISTINCT ON(w.name) w.name,w.last_heartbeat,
                w.last_heartbeat>now()-interval '5 seconds' AND NOT w.draining AS online,
                (SELECT j.node_name FROM jobs j JOIN demo_runs d USING(workflow_id)
                  WHERE d.session_id=$1 AND j.locked_by=w.id LIMIT 1) AS current
            FROM workers w WHERE 'inspector'=ANY(w.queues) ORDER BY w.name,w.last_heartbeat DESC
        """,
            sid,
        )
        return dict(
            csrf=sign("csrf" + sid),
            now=await c.fetchval("SELECT now()"),
            workers=[dict(r) for r in workers],
            runs=runs,
            selected=run,
            graph=await store.graph(c, run) if run else None,
            readonly=os.getenv("RELAY_READ_ONLY") == "1",
        )


@app.get("/demo/runs/{run}")
async def read_run(request: Request, run: UUID):
    sid = session(request)
    async with (
        app.state.pool.acquire() as c,
        c.transaction(isolation="repeatable_read", readonly=True),
    ):
        await store.own(c, sid, run)
        return await store.graph(c, run)


@app.post("/demo/runs", status_code=202)
async def start(request: Request, body: NewRun):
    sid = session(request)
    if os.getenv("RELAY_READ_ONLY") == "1":
        raise HTTPException(429, "Demo is currently read-only.")
    async with app.state.pool.acquire() as c, c.transaction():
        return {
            "id": await store.create(
                c, sid, sign("ip" + request.client.host), body.preset
            )
        }


@app.post("/demo/runs/{run}/actions")
async def action(request: Request, run: UUID, body: Action):
    sid = session(request)
    if os.getenv("RELAY_READ_ONLY") == "1":
        raise HTTPException(403, "Read-only demo.")
    async with app.state.pool.acquire() as c, c.transaction():
        await store.simulate(c, sid, run, body.action)
    return {"ok": True}


dist = Path(__file__).resolve().parents[1] / "inspector" / "dist"
if dist.exists():
    app.mount("/", StaticFiles(directory=dist, html=True))
