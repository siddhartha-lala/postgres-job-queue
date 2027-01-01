import asyncio
import os
from urllib.parse import urlsplit
from uuid import uuid4

import asyncpg
import pytest

import engine.worker as worker_mod
from engine import PermanentError
from engine.leases import heartbeat, reap
from engine.transitions import backoff, claim, fail, finish
from engine.worker import Worker
from tests.support import connect


def test_backoff():
    assert [backoff(i, max) for i in (1, 2, 3, 10, 1000)] == [1, 2, 4, 300, 300]
    assert backoff(4, min) == 0


async def test_reap(db, conn, queue):
    await queue.enqueue(conn, task="echo", payload={}, max_attempts=2)
    first = await claim(conn, queue.name, uuid4())
    assert await heartbeat(conn, first, 30)

    async def stale():
        assert not await heartbeat(conn, first, 30)
        assert not await finish(conn, first)
        assert not await fail(conn, first, "Exception")

    expire = "UPDATE jobs SET lease_expires_at=clock_timestamp()"
    await conn.execute(expire)
    await stale()
    async with connect(db) as other:
        assert (
            sum(await asyncio.gather(reap(conn, queue.name), reap(other, queue.name)))
            == 1
        )
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM job_events WHERE event_type='lease_expired'"
        )
        == 1
    )
    await conn.execute("UPDATE jobs SET run_at=clock_timestamp()")
    second = await claim(conn, queue.name, first["locked_by"])
    assert second["attempts"] == 2
    await stale()
    await conn.execute(expire)
    assert await reap(conn, queue.name) == 1
    assert await conn.fetchval("SELECT status FROM jobs") == "dead"


async def test_errors(conn, queue):
    @queue.registry.task("fail", max_attempts=2, replay_safe=True, timeout=0.05)
    async def handler(ctx, permanent):
        if permanent:
            raise PermanentError("secret")
        await asyncio.sleep(5)

    for fatal, status in [(True, "dead"), (False, "queued")]:
        job = await queue.enqueue(conn, task="fail", payload=fatal)
        await Worker(queue).once(conn)
        assert await conn.fetchval("SELECT status FROM jobs WHERE id=$1", job) == status
    assert not await conn.fetchval(
        "SELECT count(*) FROM job_events WHERE detail::text LIKE '%secret%'"
    )


async def test_heartbeat_reconnect(db, conn, queue, monkeypatch):
    """Terminating the dedicated heartbeat backend should reconnect and preserve ownership."""
    url = urlsplit(os.environ["ENGINE_TEST_URL"])._replace(path="/" + db).geturl()
    started = asyncio.Event()
    release = asyncio.Event()
    real_heartbeat = worker_mod.heartbeat
    hb_pids = []

    async def recording_heartbeat(hb_conn, job, lease):
        pid = hb_conn.get_server_pid()
        if pid not in hb_pids:
            hb_pids.append(pid)
        return await real_heartbeat(hb_conn, job, lease)

    monkeypatch.setattr(worker_mod, "heartbeat", recording_heartbeat)

    @queue.registry.task("slow_hb", max_attempts=2, replay_safe=True, timeout=15)
    async def slow_hb(ctx, payload):
        started.set()
        await release.wait()
        return ctx.attempt

    job = await queue.enqueue(conn, task="slow_hb", payload={})
    worker = Worker(queue, lease=3, interval=0.25, reaper=0.2, slots=1, drain=5)
    task = asyncio.create_task(worker.run(url))
    try:
        await asyncio.wait_for(started.wait(), 5)
        async with asyncio.timeout(5):
            while (
                await conn.fetchval(
                    "SELECT heartbeat_count FROM jobs WHERE id=$1", job
                )
                < 1
                or not hb_pids
            ):
                await asyncio.sleep(0.05)

        await conn.execute("SELECT pg_terminate_backend($1)", hb_pids[0])
        before = await conn.fetchval(
            "SELECT heartbeat_count FROM jobs WHERE id=$1", job
        )
        # Wait for renewals to resume on a new backend connection after termination.
        async with asyncio.timeout(5):
            while (
                await conn.fetchval(
                    "SELECT heartbeat_count FROM jobs WHERE id=$1", job
                )
                < before + 2
                or len(hb_pids) < 2
            ):
                await asyncio.sleep(0.05)
        release.set()
        async with asyncio.timeout(5):
            while (
                await conn.fetchval("SELECT status FROM jobs WHERE id=$1", job)
                != "completed"
            ):
                await asyncio.sleep(0.05)
        assert (
            await conn.fetchval("SELECT result::text FROM jobs WHERE id=$1", job) == "1"
        )
    finally:
        release.set()
        worker.stop.set()
        await asyncio.wait_for(task, 5)


async def test_heartbeat_cancel_does_not_poison_shared_conn(
    db, conn, queue, monkeypatch
):
    """Cancelling one slot's renewal mid-query must not break a sibling slot's renewal."""
    url = urlsplit(os.environ["ENGINE_TEST_URL"])._replace(path="/" + db).geturl()
    first_in_hb = asyncio.Event()
    first_release = asyncio.Event()
    real_heartbeat = worker_mod.heartbeat
    seen_first = False
    first_job = await queue.enqueue(conn, task="echo", payload="first")
    second_job = await queue.enqueue(conn, task="echo", payload="second")

    async def gated_heartbeat(hb_conn, job, lease):
        nonlocal seen_first
        if job["id"] == first_job and not seen_first:
            seen_first = True
            first_in_hb.set()
            await hb_conn.execute("SELECT pg_sleep(0.3)")
            first_release.set()
        return await real_heartbeat(hb_conn, job, lease)

    monkeypatch.setattr(worker_mod, "heartbeat", gated_heartbeat)
    worker = Worker(queue, lease=3, interval=0.1, reaper=0.2, slots=2, drain=5)
    async with asyncpg.create_pool(url, min_size=2, max_size=4) as pool:
        hb_conn = await asyncpg.connect(url)
        try:
            async with pool.acquire() as c:
                j1 = await claim(c, queue.name, worker.id, 3)
                j2 = await claim(c, queue.name, worker.id, 3)
            import time

            now = time.monotonic()
            t1 = asyncio.create_task(worker.renew(hb_conn, j1, now))
            await asyncio.wait_for(first_in_hb.wait(), 5)
            t1.cancel()
            with pytest.raises(asyncio.CancelledError):
                await t1
            # Sibling slot must still be able to renew cleanly on the shared connection.
            t2 = asyncio.create_task(worker.renew(hb_conn, j2, now))
            async with asyncio.timeout(5):
                while (
                    await conn.fetchval(
                        "SELECT heartbeat_count FROM jobs WHERE id=$1", j2["id"]
                    )
                    < 1
                ):
                    await asyncio.sleep(0.05)
            t2.cancel()
            with pytest.raises(asyncio.CancelledError):
                await t2
            assert j1["id"] != j2["id"]
            assert first_job in {j1["id"], j2["id"]}
            assert second_job in {j1["id"], j2["id"]}
        finally:
            await hb_conn.close()


async def test_maintenance_transient_retry_and_fatal(db, conn, queue, monkeypatch):
    url = urlsplit(os.environ["ENGINE_TEST_URL"])._replace(path="/" + db).geturl()
    # 1. Transient errors recover within the retry budget.
    calls = 0

    async def flaky_reap(c, q):
        nonlocal calls
        calls += 1
        if calls <= 2:
            raise asyncpg.ConnectionDoesNotExistError("dropped")
        worker.stop.set()
        return 0

    monkeypatch.setattr(worker_mod, "reap", flaky_reap)
    worker = Worker(queue, lease=3, interval=0.3, reaper=0.05, slots=1, drain=2)
    async with asyncpg.create_pool(url, min_size=1, max_size=2) as pool:
        await asyncio.wait_for(worker.maintenance(pool), 5)
    assert calls == 3

    # 2. Persistent transient errors stop loudly once the bound is exceeded.
    fail_calls = 0

    async def always_down(c, q):
        nonlocal fail_calls
        fail_calls += 1
        raise asyncpg.ConnectionDoesNotExistError("still down")

    monkeypatch.setattr(worker_mod, "reap", always_down)
    worker2 = Worker(queue, lease=3, interval=0.3, reaper=0.05, slots=1, drain=2)
    async with asyncpg.create_pool(url, min_size=1, max_size=2) as pool:
        with pytest.raises(asyncpg.ConnectionDoesNotExistError):
            await asyncio.wait_for(worker2.maintenance(pool), 10)
    assert fail_calls > 1

    # 3. Fatal errors propagate immediately without retrying.
    fatal_calls = 0

    async def fatal_error(c, q):
        nonlocal fatal_calls
        fatal_calls += 1
        raise asyncpg.UndefinedTableError("missing table")

    monkeypatch.setattr(worker_mod, "reap", fatal_error)
    worker3 = Worker(queue, lease=3, interval=0.3, reaper=0.05, slots=1, drain=2)
    async with asyncpg.create_pool(url, min_size=1, max_size=2) as pool:
        with pytest.raises(asyncpg.UndefinedTableError):
            await asyncio.wait_for(worker3.maintenance(pool), 5)
    assert fatal_calls == 1
