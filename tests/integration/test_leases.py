import asyncio
from uuid import uuid4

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
