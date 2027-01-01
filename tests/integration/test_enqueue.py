import asyncio
import json
from datetime import timedelta

import asyncpg
import pytest

from engine import Conflict, TooLarge
from engine.store.migrate import migrate
from tests.support import connect, wait_until_blocked

LEVELS = ["read_committed", "repeatable_read", "serializable"]
REQUEST = dict(task="echo", payload={"a": 1, "b": 2}, idempotency_key="request")


async def test_clean_install(conn):
    await migrate(conn)
    assert await conn.fetchval("SELECT count(*) FROM engine_migrations") == 3
    assert {
        r[0]
        for r in await conn.fetch(
            "SELECT tablename FROM pg_tables WHERE schemaname='public'"
        )
    } == {
        "engine_migrations",
        "jobs",
        "job_events",
        "workers",
        "workflows",
        "job_dependencies",
    }


@pytest.mark.parametrize("level", LEVELS)
async def test_business_rollback(conn, queue, level):
    await conn.execute("CREATE TABLE orders(id int)")
    with pytest.raises(RuntimeError, match="rollback"):
        async with conn.transaction(isolation=level):
            await conn.execute("INSERT INTO orders VALUES(1)")
            await queue.enqueue(conn, **REQUEST)
            raise RuntimeError("rollback")
    for table in ("orders", "jobs", "job_events"):
        assert await conn.fetchval(f"SELECT count(*) FROM {table}") == 0


@pytest.mark.parametrize("level", LEVELS)
async def test_duplicate(db, conn, queue, level):
    await conn.execute("CREATE TABLE markers(id int)")
    async with connect(db) as a, connect(db) as b:

        async def business():
            async with b.transaction(isolation=level):
                await b.fetchval("SELECT count(*) FROM jobs")
                await b.execute("INSERT INTO markers VALUES(1)")
                return await queue.enqueue(b, **REQUEST)

        async with a.transaction(isolation=level):
            winner = await queue.enqueue(a, **REQUEST)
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
    for table in ("markers", "jobs", "job_events"):
        assert await conn.fetchval(f"SELECT count(*) FROM {table}") == 1


@pytest.mark.parametrize("level", LEVELS)
async def test_duplicate_committed_after_snapshot(db, conn, queue, level):
    await conn.execute("CREATE TABLE markers(id int)")
    async with connect(db) as a, connect(db) as b:
        async with b.transaction(isolation=level):
            await b.fetchval("SELECT count(*) FROM jobs")
            await b.execute("INSERT INTO markers VALUES(1)")
            async with a.transaction(isolation=level):
                winner = await queue.enqueue(a, **REQUEST)
            if level == "read_committed":
                assert await queue.enqueue(b, **REQUEST) == winner
            else:
                with pytest.raises(asyncpg.SerializationError) as err:
                    await queue.enqueue(b, **REQUEST)
                assert err.value.sqlstate == "40001"
        if level != "read_committed":
            assert not await conn.fetchval("SELECT count(*) FROM markers")
            async with b.transaction(isolation=level):
                await b.execute("INSERT INTO markers VALUES(1)")
                assert await queue.enqueue(b, **REQUEST) == winner
    for table in ("markers", "jobs", "job_events"):
        assert await conn.fetchval(f"SELECT count(*) FROM {table}") == 1


async def test_fingerprint_and_codec(conn, queue):
    await conn.set_type_codec(
        "jsonb", schema="pg_catalog", encoder=json.dumps, decoder=json.loads
    )
    job = await queue.enqueue(conn, **REQUEST)
    assert await queue.enqueue(conn, **(REQUEST | {"payload": {"b": 2, "a": 1}})) == job
    assert await conn.fetchval("SELECT payload FROM jobs") == REQUEST["payload"]
    for changes in (
        {"delay": timedelta(microseconds=1)},
        {"priority": 0},
        {"payload": {}},
        {"max_attempts": None},
    ):
        with pytest.raises(Conflict):
            await queue.enqueue(conn, **(REQUEST | changes))


async def test_limit(conn, queue):
    payload = "é" * 32767
    await queue.enqueue(conn, task="echo", payload=payload)
    with pytest.raises(TooLarge):
        await queue.enqueue(conn, task="echo", payload=payload + "a")
    assert await conn.fetchval("SELECT count(*) FROM jobs") == 1
