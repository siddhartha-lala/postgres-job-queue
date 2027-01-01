import asyncio
import time
from uuid import uuid4

from engine.leases import heartbeat
from engine.store.migrate import migrate
from engine.transitions import claim
from tests.support import connect, database

SAMPLE = """
SELECT n_tup_upd,n_tup_hot_upd,n_dead_tup,autovacuum_count,last_autovacuum,
 pg_table_size(relid) AS heap_bytes,pg_indexes_size(relid) AS index_bytes,
 pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint AS wal
FROM pg_stat_user_tables WHERE relname='jobs'
"""


async def experiment(history, active, minutes, write):
    async with database() as db, connect(db) as conn:
        await migrate(conn)
        await conn.execute(
            """
            INSERT INTO jobs(queue,task,status,payload,fingerprint,max_attempts,finished_at)
            SELECT 'bench','hold','completed','{}','fixture',1,now() FROM generate_series(1,$1::int)
        """,
            history,
        )
        await conn.execute("""
            INSERT INTO jobs(queue,task,status,payload,fingerprint,max_attempts)
            SELECT 'bench','hold','queued','{}','fixture',1 FROM generate_series(1,100)
        """)
        jobs = [await claim(conn, "bench", uuid4(), 30) for _ in range(100)]
        await conn.execute("VACUUM (ANALYZE) jobs")
        started = time.monotonic()
        renewals = 0

        async def sample(minute):
            await conn.execute("SELECT pg_stat_force_next_flush()")
            row = await conn.fetchrow(SAMPLE)
            write(
                dict(
                    kind="heartbeat",
                    history=history,
                    active=active,
                    minute=minute,
                    elapsed=time.monotonic() - started,
                    renewals=renewals,
                    **dict(row),
                )
            )

        await sample(0)
        # Synthetic long-running attempts. No reaper or handler deadline.
        for tick in range(1, minutes * 6 + 1):
            await asyncio.sleep(max(0, started + 10 * tick - time.monotonic()))
            if active:
                for job in jobs:
                    if not await heartbeat(conn, job, 30):
                        raise RuntimeError("Lease lost during heartbeat fixture")
                    renewals += 1
            if tick % 6 == 0:
                await sample(tick // 6)
