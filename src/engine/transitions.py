import asyncio
import logging
import random
from collections.abc import Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass

import asyncpg

from .sdk import encode
from .workflows import advance, lock_workflow

CLAIM = """
WITH candidate AS MATERIALIZED (
    SELECT id FROM jobs WHERE queue=$1 AND status='queued'
    AND run_at <= statement_timestamp() AND attempts < max_attempts
    ORDER BY priority DESC, run_at, id FOR UPDATE SKIP LOCKED LIMIT 1
)
UPDATE jobs j SET status='running', locked_by=$2, attempts=j.attempts+1,
    lease_expires_at=clock_timestamp()+make_interval(secs=>$3),
    started_at=clock_timestamp(), updated_at=clock_timestamp()
FROM candidate c WHERE j.id=c.id RETURNING j.*
"""

GUARD = """
WHERE id=$1 AND status='running' AND locked_by=$2
AND attempts=$3 AND lease_expires_at > clock_timestamp()
RETURNING id
"""


async def event(conn, job, kind, **detail):
    await conn.execute(
        """
        INSERT INTO job_events(job_id,attempt,worker_id,event_type,detail)
        VALUES ($1,$2,$3,$4,$5::text::jsonb)
    """,
        job["id"],
        job["attempts"],
        job["locked_by"],
        kind,
        encode(detail),
    )


async def claim(conn, queue, worker_id, lease=30):
    async with connection(conn) as conn, conn.transaction(isolation="read_committed"):
        job = await conn.fetchrow(CLAIM, queue, worker_id, lease)
        if job:
            await event(
                conn,
                job,
                "claimed",
                lease_expires_at=job["lease_expires_at"].isoformat(),
            )
        return job


async def guarded(conn, job, operation, sql, *args):
    # Evaluate wall-clock expiry only after any conflicting row lock is released.
    row = await conn.fetchrow("SELECT * FROM jobs WHERE id=$1 FOR UPDATE", job["id"])
    if not row:
        logging.warning("Missing job %s", job["id"])
        return False
    if await conn.fetchval(
        sql + GUARD, job["id"], job["locked_by"], job["attempts"], *args
    ):
        return True
    reason = next(
        (k for k in ("status", "locked_by", "attempts") if row[k] != job[k]), "expired"
    )
    await event(conn, job, "rejected", operation=operation, reason=reason)
    return False


def backoff(attempt, uniform=random.uniform):
    return uniform(0, min(300, 2 ** min(9, attempt - 1)))


@asynccontextmanager
async def connection(store):
    if isinstance(store, asyncpg.Pool):
        async with store.acquire() as conn:
            yield conn
    else:
        yield store


async def fail(conn, job, error, *, permanent=False, expired=False):
    async with connection(conn) as conn, conn.transaction(isolation="read_committed"):
        await lock_workflow(conn, job)
        dead = permanent or job["attempts"] >= job["max_attempts"]
        delay = 0 if dead else backoff(job["attempts"])
        sql = """
            UPDATE jobs SET status=$4,last_error=$5,locked_by=NULL,lease_expires_at=NULL,
                finished_at=CASE WHEN $4='dead' THEN clock_timestamp() END,
                run_at=clock_timestamp()+make_interval(secs=>$6), updated_at=clock_timestamp()
        """
        args = ("dead" if dead else "queued", error, delay)
        if expired:
            if not await conn.fetchval(
                sql
                + """
                WHERE id=$1 AND locked_by=$2 AND attempts=$3 AND status='running'
                AND lease_expires_at<=clock_timestamp() RETURNING id
            """,
                job["id"],
                job["locked_by"],
                job["attempts"],
                *args,
            ):
                return False
        elif not await guarded(conn, job, "fail", sql, *args):
            return False
        await event(
            conn, job, "lease_expired" if expired else "attempt_failed", error=error
        )
        if dead:
            await advance(conn, job, failed=True)
        await event(conn, job, "dead" if dead else "retry_scheduled", delay=delay)
        return True


@dataclass(frozen=True)
class Result:
    value: object
    effect: Callable | None = None


class EffectFailure(Exception):
    pass


async def finish(conn, job, result=None, *, before_commit=None):
    outcome = result if isinstance(result, Result) else Result(result)
    body = encode(outcome.value)
    async with connection(conn) as conn, conn.transaction(isolation="read_committed"):
        await lock_workflow(conn, job)
        if not await guarded(
            conn,
            job,
            "complete",
            """
            UPDATE jobs SET status='completed', result=$4::text::jsonb,last_error=NULL,
                locked_by=NULL,lease_expires_at=NULL,finished_at=clock_timestamp(),
                updated_at=clock_timestamp()
        """,
            body,
        ):
            return False
        if outcome.effect:
            await conn.execute(
                "SET LOCAL statement_timeout='2s'; SET LOCAL lock_timeout='2s'"
            )
            try:
                async with asyncio.timeout(2):
                    await outcome.effect(conn)
            except Exception as exc:
                raise EffectFailure(type(exc).__name__) from exc
        await event(conn, job, "completed")
        await advance(conn, job)
        if before_commit:
            await before_commit(job)
        return True
