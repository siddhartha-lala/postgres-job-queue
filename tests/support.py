import asyncio
import os
from contextlib import asynccontextmanager
from uuid import uuid4

import asyncpg


@asynccontextmanager
async def database(template="template0"):
    name = "engine_test_" + uuid4().hex
    url = os.environ["ENGINE_TEST_URL"]
    admin = await asyncpg.connect(url)
    try:
        await admin.execute(f'CREATE DATABASE "{name}" TEMPLATE "{template}"')
        try:
            yield name
        finally:
            await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
    finally:
        await admin.close()


@asynccontextmanager
async def connect(name):
    conn = await asyncpg.connect(os.environ["ENGINE_TEST_URL"], database=name)
    try:
        yield conn
    finally:
        await conn.close()


async def wait_until_blocked(observer, waiter, blocker):
    for _ in range(500):
        row = await observer.fetchrow(
            """
            SELECT wait_event_type, wait_event, pg_blocking_pids(pid) AS blockers
            FROM pg_stat_activity WHERE pid=$1
        """,
            waiter.get_server_pid(),
        )
        if (
            row
            and row["wait_event_type"] == "Lock"
            and blocker.get_server_pid() in row["blockers"]
        ):
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"Expected a database lock wait, observed {row}")
