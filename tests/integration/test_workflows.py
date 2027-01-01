import asyncio
from uuid import uuid4

import asyncpg
import pytest

from engine.retention import cleanup
from engine.store.migrate import migrate
from engine.transitions import claim, fail, finish
from engine.worker import Worker
from tests.support import connect, database, wait_until_blocked

nodes = [{"name": name, "task": "echo", "payload": name} for name in "abc"]
edges = [["a", "c"], ["b", "c"]]


async def test_upgrade(queue):
    async with database() as db, connect(db) as conn:
        await migrate(conn, through=2)
        job = await queue.enqueue(conn, task="echo", payload=1)
        await migrate(conn)
        await Worker(queue).once(conn)
        assert (
            await conn.fetchval("SELECT status FROM jobs WHERE id=$1", job)
            == "completed"
        )


async def test_parents(db, conn, queue):
    @queue.registry.task("join", replay_safe=True)
    async def join(ctx, payload):
        return ctx.parent_results

    graph = [*nodes[:2], nodes[2] | {"task": "join"}]
    source = await queue.submit_workflow(
        conn, nodes=graph, edges=edges, idempotency_key="one"
    )
    left, right = [await claim(conn, queue.name, uuid4()) for _ in range(2)]
    held, release = asyncio.Event(), asyncio.Event()

    async def pause(job):
        held.set()
        await release.wait()

    async with connect(db) as a, connect(db) as b:
        first = asyncio.create_task(
            finish(a, left, left["node_name"], before_commit=pause)
        )
        await asyncio.wait_for(held.wait(), 4)
        second = asyncio.create_task(finish(b, right, right["node_name"]))
        blocked = asyncio.create_task(wait_until_blocked(conn, b, a))
        done, _ = await asyncio.wait(
            [blocked, second], return_when=asyncio.FIRST_COMPLETED
        )
        release.set()
        if blocked in done:
            await blocked
        else:
            blocked.cancel()
        assert await first and await second
    assert (
        await conn.fetchval(
            "SELECT count(*) FROM job_events WHERE event_type='unblocked'"
        )
        == 1
    )
    await Worker(queue).once(conn)
    assert await conn.fetchval(
        """SELECT result='{"a":"a","b":"b"}'::jsonb FROM jobs WHERE node_name='c'"""
    )
    a, b = [
        await queue.submit_workflow(conn, idempotency_key="two", replay_of=source)
        for _ in range(2)
    ]
    assert a == b != source
    await conn.execute("UPDATE workflows SET created_at=now()-interval '32 days'")
    await conn.execute(
        "UPDATE jobs SET finished_at=now()-interval '31 days' WHERE finished_at IS NOT NULL"
    )
    assert await cleanup(conn) == 0
    while await Worker(queue).once(conn):
        pass
    await conn.execute("UPDATE jobs SET finished_at=now()-interval '31 days'")
    assert await cleanup(conn) == 6


async def test_validation(conn, queue):
    for graph, links in [
        (nodes, edges + [["c", "a"]]),
        (nodes * 17, edges),
        (nodes, edges * 101),
        (nodes, [["a", "z"]]),
        (nodes * 2, []),
        ([nodes[0] | {"task": "missing"}], []),
    ]:
        with pytest.raises(ValueError):
            await queue.submit_workflow(
                conn, nodes=graph, edges=links, idempotency_key="bad"
            )
    assert not await conn.fetchval("SELECT count(*) FROM workflows")
    for key in ["first", "second"]:
        await queue.submit_workflow(conn, nodes=nodes, edges=edges, idempotency_key=key)
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await conn.execute(
            """INSERT INTO job_dependencies SELECT a.workflow_id,a.id,b.id FROM jobs a,jobs b WHERE a.workflow_id<>b.workflow_id LIMIT 1"""
        )


async def test_failure(conn, queue):
    await queue.submit_workflow(
        conn, nodes=nodes, edges=[["a", "b"], ["b", "c"]], idempotency_key="failed"
    )
    await fail(
        conn, await claim(conn, queue.name, uuid4()), "PermanentError", permanent=True
    )
    assert (
        await conn.fetchval("SELECT count(*) FROM jobs WHERE status='cancelled'") == 2
    )


LEVELS = ["read_committed", "repeatable_read", "serializable"]


@pytest.mark.parametrize("level", LEVELS)
async def test_workflow_business_rollback(conn, queue, level):
    await conn.execute("CREATE TABLE orders(id int)")
    with pytest.raises(RuntimeError, match="rollback"):
        async with conn.transaction(isolation=level):
            await conn.execute("INSERT INTO orders VALUES(1)")
            await queue.submit_workflow(
                conn, nodes=nodes, edges=edges, idempotency_key="rb"
            )
            raise RuntimeError("rollback")
    for table in ("orders", "workflows", "jobs", "job_dependencies", "job_events"):
        assert await conn.fetchval(f"SELECT count(*) FROM {table}") == 0


@pytest.mark.parametrize("level", LEVELS)
async def test_workflow_duplicate(db, conn, queue, level):
    await conn.execute("CREATE TABLE markers(id int)")
    async with connect(db) as a, connect(db) as b:

        async def business():
            async with b.transaction(isolation=level):
                await b.fetchval("SELECT count(*) FROM workflows")
                await b.execute("INSERT INTO markers VALUES(1)")
                return await queue.submit_workflow(
                    b, nodes=nodes, edges=edges, idempotency_key="dup"
                )

        async with a.transaction(isolation=level):
            winner = await queue.submit_workflow(
                a, nodes=nodes, edges=edges, idempotency_key="dup"
            )
            pending = asyncio.create_task(business())
            await wait_until_blocked(conn, b, a)
        if level == "read_committed":
            assert await pending == winner
        else:
            with pytest.raises(asyncpg.SerializationError) as err:
                await pending
            assert err.value.sqlstate == "40001"
            assert not await conn.fetchval("SELECT count(*) FROM markers")
            assert await business() == winner
    for table in ("markers", "workflows"):
        assert await conn.fetchval(f"SELECT count(*) FROM {table}") == 1


@pytest.mark.parametrize("level", LEVELS)
async def test_workflow_duplicate_committed_after_snapshot(db, conn, queue, level):
    await conn.execute("CREATE TABLE markers(id int)")
    async with connect(db) as a, connect(db) as b:
        async with b.transaction(isolation=level):
            await b.fetchval("SELECT count(*) FROM workflows")
            await b.execute("INSERT INTO markers VALUES(1)")
            async with a.transaction(isolation=level):
                winner = await queue.submit_workflow(
                    a, nodes=nodes, edges=edges, idempotency_key="dup-after"
                )
            if level == "read_committed":
                assert (
                    await queue.submit_workflow(
                        b, nodes=nodes, edges=edges, idempotency_key="dup-after"
                    )
                    == winner
                )
            else:
                with pytest.raises(asyncpg.SerializationError) as err:
                    await queue.submit_workflow(
                        b, nodes=nodes, edges=edges, idempotency_key="dup-after"
                    )
                assert err.value.sqlstate == "40001"
        if level != "read_committed":
            assert not await conn.fetchval("SELECT count(*) FROM markers")
            async with b.transaction(isolation=level):
                await b.execute("INSERT INTO markers VALUES(1)")
                assert (
                    await queue.submit_workflow(
                        b, nodes=nodes, edges=edges, idempotency_key="dup-after"
                    )
                    == winner
                )
    for table in ("markers", "workflows"):
        assert await conn.fetchval(f"SELECT count(*) FROM {table}") == 1


async def test_workflow_dedup_concurrent_retention(db, conn, queue):
    """Simulate a conflicting workflow disappearing between ON CONFLICT and SELECT."""
    # Seed a workflow with the target key.
    old_id = await queue.submit_workflow(
        conn, nodes=nodes, edges=edges, idempotency_key="vanish"
    )

    class VanishingConn:
        def __init__(self, real):
            self._real = real
            self._deleted = False

        def __getattr__(self, name):
            return getattr(self._real, name)

        async def fetchrow(self, query, *args, **kwargs):
            if (
                not self._deleted
                and "FROM workflows WHERE scope=$1 AND key=$2" in query
            ):
                self._deleted = True
                # Simulate retention committing removal in another session before SELECT.
                async with connect(db) as reaper:
                    await reaper.execute(
                        "DELETE FROM job_events WHERE job_id IN (SELECT id FROM jobs WHERE workflow_id=$1)",
                        old_id,
                    )
                    await reaper.execute(
                        "DELETE FROM job_dependencies WHERE workflow_id=$1", old_id
                    )
                    await reaper.execute("DELETE FROM jobs WHERE workflow_id=$1", old_id)
                    await reaper.execute("DELETE FROM workflows WHERE id=$1", old_id)
            return await self._real.fetchrow(query, *args, **kwargs)

    async with connect(db) as caller:
        new_id = await queue.submit_workflow(
            VanishingConn(caller), nodes=nodes, edges=edges, idempotency_key="vanish"
        )
    assert new_id != old_id
    assert await conn.fetchval("SELECT count(*) FROM workflows") == 1
    assert await conn.fetchval("SELECT count(*) FROM jobs") == 3
