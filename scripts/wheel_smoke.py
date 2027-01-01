"""Run with the wheel installed in a fresh environment."""

import asyncio
import os
from uuid import uuid4

import asyncpg

from engine.store.migrate import migrate


async def check():
    name = "wheel_" + uuid4().hex
    url = os.environ["ENGINE_TEST_URL"]
    admin = await asyncpg.connect(url)
    await admin.execute(f"CREATE DATABASE {name}")
    try:
        conn = await asyncpg.connect(url, database=name)
        try:
            await migrate(conn)
            await migrate(conn)
            assert await conn.fetchval("SELECT count(*) FROM engine_migrations") == 3
            assert not await conn.fetchval("SELECT to_regclass('public.receipts')")
        finally:
            await conn.close()
    finally:
        await admin.execute(f"DROP DATABASE {name}")
        await admin.close()


asyncio.run(check())
