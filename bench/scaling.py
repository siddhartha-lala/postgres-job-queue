import asyncio
import json
import sys
import time
from uuid import uuid4

from engine.store.migrate import migrate
from engine.transitions import CLAIM, claim, finish
from tests.support import connect, database


async def noop():
    return None


async def drain(db):
    worker = uuid4()
    samples = []
    async with connect(db) as conn:
        print("ready", flush=True)
        await asyncio.to_thread(sys.stdin.readline)
        while True:
            start = time.perf_counter_ns()
            job = await claim(conn, "bench", worker)
            end = time.perf_counter_ns()
            if not job:
                break
            before = time.perf_counter_ns()
            result = await noop()
            after = time.perf_counter_ns()
            if not await finish(conn, job, result):
                raise RuntimeError("Completion rejected")
            samples.append((end - start, after - before))
    print(json.dumps(samples))


async def run_fixture(total, workers, indexed, mixed, repeat, write):
    async with database() as db, connect(db) as conn:
        await migrate(conn)
        if not indexed:
            await conn.execute("DROP INDEX jobs_ready")
        if mixed:
            await conn.execute("""
                INSERT INTO jobs(queue,task,status,payload,fingerprint,max_attempts,finished_at)
                SELECT 'bench','noop','completed','{}','fixture',1,now() FROM generate_series(1,8000);
                INSERT INTO jobs(queue,task,status,payload,fingerprint,max_attempts,priority,run_at)
                SELECT 'bench','noop','queued','{}','fixture',1,9,now()+interval '7 days' FROM generate_series(1,2000)
            """)
        ready = total - 10000 if mixed else total
        await conn.execute(
            """
            INSERT INTO jobs(queue,task,status,payload,fingerprint,max_attempts)
            SELECT 'bench','noop','queued','{}','fixture',1 FROM generate_series(1,$1::int)
        """,
            ready,
        )
        await conn.execute("VACUUM ANALYZE jobs")
        tx = conn.transaction()
        await tx.start()
        plan = await conn.fetch(
            "EXPLAIN (ANALYZE, BUFFERS) " + CLAIM, "bench", uuid4(), 30
        )
        await tx.rollback()

        async def spawn():
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "bench.scaling",
                db,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
            )
            if await process.stdout.readline() != b"ready\n":
                raise RuntimeError("Worker startup failed")
            return process

        procs = await asyncio.gather(*(spawn() for _ in range(workers)))
        barrier = await conn.fetchval("SELECT clock_timestamp()")
        start = time.monotonic()
        results = await asyncio.gather(*(p.communicate(b"go\n") for p in procs))
        duration = time.monotonic() - start
        samples = [
            pair for stdout, _ in results if stdout for pair in json.loads(stdout)
        ]

        def percentiles(i):
            data = sorted(pair[i] / 1e6 for pair in samples)
            return [data[int((len(data) - 1) * p)] for p in (0.5, 0.95)] if data else []

        summary = await conn.fetchrow(
            """
            SELECT count(*) FILTER (WHERE status='completed') done,
                percentile_cont(array[0.5,0.95]) within group (ORDER BY extract(epoch FROM started_at-$1::timestamptz)*1000) AS wait_ms
            FROM jobs WHERE priority=0 AND (started_at IS NOT NULL OR finished_at IS NULL)
        """,
            barrier,
        )
        write(
            dict(
                kind="index" if mixed else "scale",
                total=total,
                workers=workers,
                repeat=repeat,
                indexed=indexed,
                duration=duration,
                jobs_s=summary["done"] / duration,
                unfinished=ready - summary["done"],
                errors=sum(p.returncode != 0 for p in procs),
                claim_ms=percentiles(0),
                handler_ms=percentiles(1),
                wait_ms=summary["wait_ms"],
                plan=[r[0] for r in plan],
            )
        )


if __name__ == "__main__":
    asyncio.run(drain(sys.argv[1]))
