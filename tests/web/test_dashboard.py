import os
from urllib.parse import urlsplit
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient

pytest.importorskip("fastapi")
from apps.api import main, private, store
from engine.transitions import claim, fail


@pytest.fixture
async def demo(db, monkeypatch):
    url = urlsplit(os.environ["ENGINE_TEST_URL"])._replace(path="/" + db).geturl()
    monkeypatch.setenv("ENGINE_DATABASE_URL", url)
    monkeypatch.delenv("RELAY_READ_ONLY", raising=False)
    async with main.lifespan(main.app):
        yield main.app


def browser(app):
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://localhost")


async def login(c):
    response = await c.get("/demo")
    c.headers["x-relay-csrf"] = response.json()["csrf"]
    return response.json()


async def test_isolation(demo, conn):
    async with browser(demo) as a, browser(demo) as b:
        assert (await a.post("/demo/runs", json={})).status_code == 403
        await login(a)
        assert (
            await a.post(
                "/demo/runs", headers={"origin": "https://other.invalid"}, json={}
            )
        ).status_code == 403
        assert (await a.post("/demo/runs", json={"task": "unknown"})).status_code == 422
        run = (await a.post("/demo/runs", json={})).json()["id"]
        assert (await a.post("/demo/runs", json={})).status_code == 409
        assert not (await login(b))["runs"]
        assert (await b.get("/demo?run=" + run)).status_code == 404
        assert (await b.get("/demo/runs/" + run)).status_code == 404
        action = "/demo/runs/" + run + "/actions"
        assert (await b.post(action, json={"action": "crash"})).status_code == 404
        assert (
            await a.post(action, json={"action": "pause", "worker": "worker-a"})
        ).status_code == 422
        assert (await a.post(action, json={"action": "pause"})).status_code == 409
        assert (await a.get("/v1/workers")).status_code == 404
        data = (await a.get("/demo?run=" + run)).json()
        assert len(data["graph"]["jobs"]) == 4
        assert "payload" not in data["graph"]["jobs"][0]
        assert data["selected"] == run


async def test_limits(demo, conn, monkeypatch):
    async with browser(demo) as a, browser(demo) as b, browser(demo) as c:
        for client in [a, b, c]:
            await login(client)
        for client in [a, b]:
            assert (await client.post("/demo/runs", json={})).status_code == 202
        assert (await c.post("/demo/runs", json={})).status_code == 429
        await conn.execute(
            "UPDATE demo_runs SET created_at=now()-interval '61 seconds'"
        )
        await store.maintain(conn)
        assert (await a.get("/demo")).json()["runs"][0]["status"] == "timeout"
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM job_events WHERE event_type='cancelled'"
            )
            == 8
        )
        await conn.execute("UPDATE demo_runs SET created_at=now()-interval '25 hours'")
        await store.maintain(conn)
        for table in (
            "job_events",
            "job_dependencies",
            "jobs",
            "workflows",
            "demo_runs",
        ):
            assert not await conn.fetchval(f"SELECT count(*) FROM {table}")
        monkeypatch.setenv("RELAY_READ_ONLY", "1")
        assert (await a.get("/demo")).json()["readonly"]
        assert (await a.post("/demo/runs", json={})).status_code == 429


@pytest.mark.parametrize(
    "scope,limit", [("session", 20), ("client", 60), ("global", 200)]
)
async def test_hourly_limits(demo, conn, scope, limit):
    async with browser(demo) as client:
        await login(client)
        sid = client.cookies["relay"].split(".")[0]
        # Seed only the admission records. No active workflow should mask an hourly limit.
        await conn.execute(
            """
            WITH fixtures AS (
                INSERT INTO workflows(scope,key,fingerprint,specification)
                SELECT 'inspector', i::text, 'fixture', '{}' FROM generate_series(1,$1::int) i
                RETURNING id
            )
            INSERT INTO demo_runs(workflow_id, session_id, client, preset)
            SELECT id,$2,$3,'normal' FROM fixtures
            """,
            limit,
            sid if scope == "session" else "other",
            main.sign("ip127.0.0.1") if scope == "client" else "other",
        )
        assert (await client.post("/demo/runs", json={})).status_code == 429
        await conn.execute(
            "UPDATE demo_runs SET created_at=now()-interval '61 minutes'"
        )
        assert (await client.post("/demo/runs", json={})).status_code == 202


async def test_operator(db, conn, monkeypatch):
    token = uuid4().hex
    url = urlsplit(os.environ["ENGINE_TEST_URL"])._replace(path="/" + db).geturl()
    monkeypatch.setenv("ENGINE_DATABASE_URL", url)
    monkeypatch.setenv("ENGINE_APP", "apps.demo.tasks")
    monkeypatch.setenv("ENGINE_API_TOKEN", token)
    async with private.lifespan(private.app), browser(private.app) as client:
        assert (await client.get("/v1/stats")).status_code == 401
        client.headers["authorization"] = "Bearer " + token
        payload = {"task": "echo", "payload": 1, "idempotency_key": "hello"}
        job = await client.post("/v1/jobs", json=payload)
        assert job.status_code == 202
        assert (await client.post("/v1/jobs", json=payload)).status_code == 200
        assert (
            await client.post("/v1/jobs", json=payload | {"payload": 2})
        ).status_code == 409
        path = "/v1/jobs/" + job.json()["id"]
        assert (await client.get(path)).json()["status"] == "queued"
        assert (await client.post(path + "/replay")).status_code == 409
        await fail(conn, await claim(conn, "default", uuid4()), "Error", permanent=True)
        assert (await client.post(path + "/replay")).status_code == 202
        assert (await client.post(path + "/replay")).status_code == 200
        assert (await client.get("/v1/stats")).json()["queued"] == 1
        assert (await client.get("/v1/workers")).status_code == 200
        spec = {
            "nodes": [{"name": "n", "task": "echo", "payload": 1}],
            "edges": [],
            "idempotency_key": "flow",
        }
        flow = await client.post("/v1/workflows", json=spec)
        assert flow.status_code == 202
        assert (await client.post("/v1/workflows", json=spec)).status_code == 200
        assert (await client.get("/v1/workflows/" + flow.json()["id"])).json()["jobs"][
            0
        ]["node_name"] == "n"
