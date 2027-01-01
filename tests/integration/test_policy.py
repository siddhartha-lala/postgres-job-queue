from uuid import uuid4

import pytest

from engine import Registry
from engine.retention import replay
from engine.transitions import claim, fail
from engine.worker import Worker


def test_registration():
    registry = Registry()
    with pytest.raises(TypeError):
        registry.task("sync")(lambda context, payload: None)
    with pytest.raises(ValueError):
        registry.task("unprotected", max_attempts=2)


async def test_unsafe_effect(conn, queue):
    @queue.registry.task("unprotected")
    async def unprotected(ctx, payload):
        return None

    with pytest.raises(ValueError):
        await queue.enqueue(conn, task="unprotected", payload=1, max_attempts=2)
    source = await queue.enqueue(conn, task="unprotected", payload=1)
    await fail(conn, await claim(conn, queue.name, uuid4()), "Exception")
    with pytest.raises(ValueError):
        await replay(conn, source, queue.registry)
    wf = await queue.submit_workflow(
        conn,
        nodes=[{"name": "n", "task": "unprotected", "payload": 1}],
        edges=[],
        idempotency_key="unsafe",
    )
    await Worker(queue).once(conn)
    with pytest.raises(ValueError):
        await queue.submit_workflow(conn, replay_of=wf, idempotency_key="again")
    assert await conn.fetchval("SELECT count(*) FROM jobs") == 2


async def test_scheduling(conn, queue):
    from datetime import timedelta

    for n in [1, 3, 2, 4]:
        await queue.enqueue(
            conn, task="echo", payload=n, priority=n, delay=timedelta(hours=int(n == 4))
        )
    claimed = [await claim(conn, queue.name, uuid4()) for _ in range(3)]
    assert [r["priority"] for r in claimed] == [3, 2, 1]
    assert not await claim(conn, queue.name, uuid4())
