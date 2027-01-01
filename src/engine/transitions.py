import logging

from .sdk import encode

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
    async with conn.transaction(isolation="read_committed"):
        job = await conn.fetchrow(CLAIM, queue, worker_id, lease)
        if job:
            await event(conn, job, "claimed")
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


async def finish(conn, job, result=None, error=None):
    body = encode(result)
    async with conn.transaction(isolation="read_committed"):
        state = "dead" if error else "completed"
        if not await guarded(
            conn,
            job,
            state,
            """
            UPDATE jobs SET status=$4, result=$5::text::jsonb,last_error=$6,
                locked_by=NULL,lease_expires_at=NULL,finished_at=clock_timestamp(),
                updated_at=clock_timestamp()
        """,
            state,
            body,
            error,
        ):
            return False
        await event(conn, job, state)
        return True
