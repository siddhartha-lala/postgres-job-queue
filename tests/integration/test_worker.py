import asyncio
from uuid import uuid4

import asyncpg
import pytest

from engine.transitions import claim, finish
from engine.worker import Worker
from tests.support import connect, wait_until_blocked


async def test_event_atomic(conn, queue):
    await queue.enqueue(conn, task="echo", payload={})
    await conn.execute("ALTER TABLE job_events ADD CHECK(event_type <> 'claimed')")
    with pytest.raises(asyncpg.CheckViolationError):
        await claim(conn, queue.name, uuid4())
    assert tuple(await conn.fetchrow("SELECT status,attempts FROM jobs")) == (
        "queued",
        0,
    )


async def test_eight_workers(db, conn, queue):
    for i in range(500):
        await queue.enqueue(conn, task="echo", payload={"i": i})

    async def drain():
        worker = Worker(queue)
        async with connect(db) as c:
            while await worker.once(c):
                pass

    await asyncio.gather(*(drain() for _ in range(8)))
    assert (
        await conn.fetchval("""
        SELECT count(*) FROM jobs j WHERE status='completed' AND attempts=1 AND result=payload
        AND (SELECT array_agg(event_type ORDER BY id) FROM job_events WHERE job_id=j.id)
        = ARRAY['enqueued','claimed','completed']
    """)
        == 500
    )


async def test_guard(conn, queue):
    await queue.enqueue(conn, task="echo", payload={})
    job = dict(await claim(conn, queue.name, uuid4()))
    assert not await finish(conn, job | {"locked_by": uuid4()})
    assert not await finish(conn, job | {"attempts": 0})
    assert await finish(conn, job, {"winner": True})
    assert not await finish(conn, job)
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM job_events WHERE event_type='rejected'"
        )
        == 3
    )


async def test_lock_wait_expiry(conn, db, queue):
    await queue.enqueue(conn, task="echo", payload={})
    job = await claim(conn, queue.name, uuid4())
    async with connect(db) as a, connect(db) as b:
        async with a.transaction():
            await a.execute("UPDATE jobs SET lease_expires_at=clock_timestamp()")
            pending = asyncio.create_task(finish(b, job))
            await wait_until_blocked(conn, b, a)
        assert not await pending
    assert await conn.fetchval("SELECT status FROM jobs") == "running"


async def test_result_boundary(conn, queue):
    @queue.registry.task("big")
    async def big(ctx, n):
        return "x" * n

    for size in (65534, 65535):
        await queue.enqueue(conn, task="big", payload=size)
        await Worker(queue).once(conn)
    assert [
        tuple(row)
        for row in await conn.fetch(
            "SELECT status,last_error FROM jobs ORDER BY created_at"
        )
    ] == [("completed", None), ("dead", "TooLarge")]
