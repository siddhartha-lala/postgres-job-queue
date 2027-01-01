from .transitions import event


async def lock_root(conn, source):
    root = await conn.fetchval(
        """
        WITH RECURSIVE path AS (
          SELECT id,replay_of_job_id FROM jobs WHERE id=$1
          UNION ALL
          SELECT j.id,j.replay_of_job_id FROM jobs j JOIN path p ON j.id=p.replay_of_job_id
        ) SELECT id FROM path WHERE replay_of_job_id IS NULL
    """,
        source,
    )
    return await conn.fetchval("SELECT id FROM jobs WHERE id=$1 FOR UPDATE", root)


async def replay(conn, source, registry):
    async with conn.transaction(isolation="read_committed"):
        if not await lock_root(conn, source):
            raise LookupError("Job missing")
        job = await conn.fetchrow("SELECT * FROM jobs WHERE id=$1 FOR UPDATE", source)
        if (
            job["status"] != "dead"
            or job.get("workflow_id")
            or not registry.tasks[job["task"]].replay_safe
        ):
            raise ValueError("Replay requires a replay-safe dead standalone job")
        existing = await conn.fetchval(
            "SELECT id FROM jobs WHERE replay_of_job_id=$1", source
        )
        if existing:
            return existing
        child = await conn.fetchrow(
            """
            INSERT INTO jobs(queue,task,payload,status,priority,max_attempts,fingerprint,replay_of_job_id)
            SELECT queue,task,payload,'queued',priority,max_attempts,fingerprint,id
            FROM jobs WHERE id=$1 RETURNING *
        """,
            source,
        )
        await event(conn, child, "replayed", source=str(source))
        return child["id"]


async def prune(conn, root):
    if not await conn.fetchval(
        "SELECT id FROM jobs WHERE id=$1 AND replay_of_job_id IS NULL FOR UPDATE", root
    ):
        return 0
    # Fresh statement after the root lock sees a concurrent replay that just committed.
    family = await conn.fetch(
        """
        WITH RECURSIVE family AS (
          SELECT id,finished_at,0 AS depth FROM jobs WHERE id=$1
          UNION ALL
          SELECT j.id,j.finished_at,f.depth+1 FROM jobs j JOIN family f ON j.replay_of_job_id=f.id
        )
        SELECT id,finished_at <= statement_timestamp()-interval '30 days' AS old
        FROM family ORDER BY depth DESC
    """,
        root,
    )
    if not all(row["old"] for row in family):
        return 0
    for row in family:
        await conn.execute("DELETE FROM job_events WHERE job_id=$1", row["id"])
        await conn.execute("DELETE FROM jobs WHERE id=$1", row["id"])
    return len(family)


async def cleanup(conn):
    async with conn.transaction(isolation="read_committed"):
        if not await conn.fetchval("SELECT pg_try_advisory_xact_lock(71426313)"):
            return 0
        roots = await conn.fetch("""
            SELECT id FROM jobs WHERE workflow_id IS NULL AND replay_of_job_id IS NULL AND
            finished_at <= statement_timestamp()-interval '30 days'
            ORDER BY random() LIMIT 100
        """)
        deleted = 0
        for row in roots:
            deleted += await prune(conn, row["id"])
        roots = await conn.fetch(
            "SELECT id FROM workflows WHERE replay_of_workflow_id IS NULL AND created_at<=now()-interval '30 days' ORDER BY random() LIMIT 50"
        )
        for root in roots:
            deleted += await prune_workflows(conn, root["id"])
        return deleted


async def prune_workflows(conn, root):
    if not await conn.fetchval("SELECT id FROM workflows WHERE id=$1 FOR UPDATE", root):
        return 0
    family = await conn.fetch(
        """
        WITH RECURSIVE family AS (
            SELECT id,0 AS depth FROM workflows WHERE id=$1
            UNION ALL
            SELECT w.id,f.depth+1 FROM workflows w JOIN family f ON f.id=w.replay_of_workflow_id
        )
        SELECT f.id, count(*) AS n, bool_and(coalesce(j.finished_at<=now()-interval '30 days',false)) AS old
        FROM family f JOIN jobs j ON j.workflow_id=f.id GROUP BY f.id,f.depth ORDER BY f.depth DESC
    """,
        root,
    )
    if not all(r["old"] for r in family):
        return 0
    for r in family:
        await conn.execute(
            "DELETE FROM job_events WHERE job_id IN (SELECT id FROM jobs WHERE workflow_id=$1)",
            r["id"],
        )
        await conn.execute("DELETE FROM job_dependencies WHERE workflow_id=$1", r["id"])
        await conn.execute("DELETE FROM jobs WHERE workflow_id=$1", r["id"])
        await conn.execute("DELETE FROM workflows WHERE id=$1", r["id"])
    return sum(r["n"] for r in family)
