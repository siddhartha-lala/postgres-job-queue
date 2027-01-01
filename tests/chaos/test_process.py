import asyncio
import os
import signal
import sys
import time
from contextlib import asynccontextmanager
from urllib.parse import urlsplit

import pytest

from engine import Queue
from tests.chaos.tasks import registry

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Unix worker signals")
queue = Queue(registry)


@asynccontextmanager
async def process(db, lease=1, heartbeat=0.2, reaper=0.1):
    url = urlsplit(os.environ["ENGINE_TEST_URL"])._replace(path="/" + db).geturl()
    proc = await asyncio.create_subprocess_exec(
        "engine",
        "worker",
        "--slots",
        "1",
        "--lease",
        str(lease),
        "--heartbeat",
        str(heartbeat),
        "--reaper",
        str(reaper),
        env={
            **os.environ,
            "PYTHONPATH": os.getcwd(),
            "ENGINE_DATABASE_URL": url,
            "ENGINE_APP": "tests.chaos.tasks",
        },
    )
    try:
        yield proc
    finally:
        if proc.returncode is None:
            proc.kill()
        await proc.wait()


async def wait_for(conn, sql, *args):
    async with asyncio.timeout(25):
        while not await conn.fetchval(sql, *args):
            await asyncio.sleep(0.025)


async def recovery(db, conn, pause=False, demo=False):
    job = await queue.enqueue(conn, task="slow", payload=30)
    settings = (8, 2, 1) if demo else ()
    async with process(db, *settings) as first:
        await wait_for(conn, "SELECT status='running' FROM jobs WHERE id=$1", job)
        prior = await conn.fetchval("SELECT count(*) FROM workers")
        async with process(db, *settings):
            await wait_for(conn, "SELECT count(*)>$1 FROM workers", prior)
            start = time.monotonic()
            first.send_signal(signal.SIGSTOP if pause else signal.SIGKILL)
            await wait_for(conn, "SELECT attempts=2 FROM jobs WHERE id=$1", job)
            elapsed = time.monotonic() - start
            await wait_for(conn, "SELECT status='completed' FROM jobs WHERE id=$1", job)
            if pause:
                first.send_signal(signal.SIGCONT)
                await asyncio.sleep(0.5)
            assert (
                await conn.fetchval("SELECT result::text FROM jobs WHERE id=$1", job)
                == "2"
            )
            assert (
                await conn.fetchval(
                    "SELECT count(*) FROM job_events WHERE job_id=$1 AND event_type='completed'",
                    job,
                )
                == 1
            )
            return elapsed


@pytest.mark.parametrize("pause", [False, True])
async def test_process(db, conn, pause):
    await recovery(db, conn, pause)


async def test_drain(db, conn):
    for _ in range(2):
        await queue.enqueue(conn, task="slow", payload=1.2)
    async with process(db) as worker:
        await wait_for(conn, "SELECT count(*) FROM jobs WHERE heartbeat_count>0")
        worker.terminate()
        assert await asyncio.wait_for(worker.wait(), 6) == 0
    assert (
        await conn.fetchval("SELECT count(*) FROM jobs WHERE status='completed'") == 1
    )
    assert await conn.fetchval("SELECT count(*) FROM jobs WHERE attempts=0") == 1


async def test_blocked_loop(db, conn):
    await queue.enqueue(conn, task="slow", payload=-1.5)
    async with process(db):
        await wait_for(conn, "SELECT status='completed' FROM jobs")
    assert await conn.fetchval("SELECT result::text FROM jobs") == "2"


@pytest.mark.skipif(not os.getenv("ENGINE_TIMING"), reason="Opt-in ten kill trials")
async def test_timing(db, conn):
    for i in range(10):
        print("reclaim", i + 1, await recovery(db, conn, demo=True), flush=True)


async def test_crash_after_receipt(db, conn):
    from engine.store.migrate import migrate

    await migrate(conn, package="apps.demo")
    await queue.enqueue(conn, task="send", payload="delivery:123")
    async with process(db) as first:
        assert await asyncio.wait_for(first.wait(), 10) == 23
    async with process(db):
        await wait_for(conn, "SELECT status='completed' FROM jobs")
    assert await conn.fetchval("SELECT count(*) FROM provider_calls") == 2
    assert await conn.fetchval("SELECT count(*) FROM receipts") == 1
