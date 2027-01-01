import asyncio
from uuid import uuid4

import pytest

from engine.retention import cleanup, replay
from engine.transitions import Result, claim, fail, finish
from engine.worker import Worker
from tests.support import connect, wait_until_blocked


async def dead(conn, queue):
    job = await queue.enqueue(conn, task="echo", payload=1)
    await fail(conn, await claim(conn, queue.name, uuid4()), "Invalid", permanent=True)
    return job


async def test_replay(db, conn, queue):
    job = await dead(conn, queue)
    async with connect(db) as other:
        a, b = await asyncio.gather(
            *(replay(c, job, queue.registry) for c in (conn, other))
        )
    assert a == b
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM job_events WHERE event_type='replayed'"
        )
        == 1
    )
    await conn.execute(
        "UPDATE jobs SET finished_at=now()-interval '31 days' WHERE status='dead'"
    )
    assert await cleanup(conn) == 0
    await Worker(queue).once(conn)
    await conn.execute("UPDATE jobs SET finished_at=now()-interval '29 days'")
    assert await cleanup(conn) == 0
    await conn.execute("UPDATE jobs SET finished_at=now()-interval '31 days'")
    assert await cleanup(conn) == 2


@pytest.mark.parametrize("cleanup_first", [True, False])
async def test_cleanup_race(db, conn, queue, cleanup_first):
    job = await dead(conn, queue)
    await conn.execute("UPDATE jobs SET finished_at=now()-interval '31 days'")
    async with connect(db) as a, connect(db) as b:
        async with a.transaction(isolation="read_committed"):
            if cleanup_first:
                assert await cleanup(a) == 1
                task = asyncio.create_task(replay(b, job, queue.registry))
            else:
                await replay(a, job, queue.registry)
                task = asyncio.create_task(cleanup(b))
            await wait_until_blocked(conn, b, a)
        if cleanup_first:
            with pytest.raises(LookupError):
                await task
        else:
            assert await task == 0
            assert await conn.fetchval("SELECT count(*) FROM jobs") == 2


async def test_effect(conn, queue):
    await conn.execute("CREATE TABLE effects(id int)")

    @queue.registry.task("local")
    async def local(ctx, mode):
        async def effect(c):
            await c.execute("INSERT INTO effects VALUES(1)")
            if mode == "error":
                raise RuntimeError()
            if mode == "timeout":
                await asyncio.sleep(5)

        return Result(1, effect)

    for mode in ("error", "timeout", "ok"):
        await queue.enqueue(conn, task="local", payload=mode)
        await Worker(queue).once(conn)
    assert await conn.fetchval("SELECT count(*) FROM effects") == 1
    assert await conn.fetchval("SELECT count(*) FROM jobs WHERE status='dead'") == 2
    await queue.enqueue(conn, task="local", payload="ok")
    job = await claim(conn, queue.name, uuid4())
    await conn.execute(
        "UPDATE jobs SET lease_expires_at=clock_timestamp() WHERE status='running'"
    )
    assert not await finish(conn, job, await local(None, "ok"))
    assert await conn.fetchval("SELECT count(*) FROM effects") == 1
