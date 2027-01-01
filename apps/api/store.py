import json
from uuid import uuid4

from fastapi import HTTPException

from engine import Queue
from engine.transitions import event

from .tasks import registry

queue = Queue(registry, "inspector")
EDGES = [
    ["Validate", "PDF"],
    ["Validate", "Tax"],
    ["PDF", "Invoice"],
    ["Tax", "Invoice"],
]


async def create(conn, sid, client, preset):
    # Serialize admission, including the quota checks, across API processes.
    await conn.execute("SELECT pg_advisory_xact_lock(87522304)")
    counts = await conn.fetchrow(
        """
        WITH recent AS (
            SELECT r.*, EXISTS(SELECT FROM jobs j WHERE j.workflow_id=r.workflow_id
                AND j.finished_at IS NULL) AS active
            FROM demo_runs r WHERE r.created_at>now()-interval '1 hour'
        )
        SELECT count(*) FILTER(WHERE session_id=$1 AND active) AS current,
            count(*) FILTER(WHERE session_id=$1) AS per_session,
            count(*) FILTER(WHERE client=$2) AS per_client,
            count(*) FILTER(WHERE active) AS concurrent, count(*) AS total FROM recent
    """,
        sid,
        client,
    )
    if counts["current"]:
        raise HTTPException(409, "A run is already in progress.")
    if (
        counts["per_session"] >= 20
        or counts["per_client"] >= 60
        or counts["total"] >= 200
        or counts["concurrent"] >= 2
    ):
        raise HTTPException(429, "Demo capacity reached. Showing a read-only example.")
    key = str(uuid4())
    nodes = [
        {"name": name, "task": task, "payload": {"order": key}}
        for name, task in zip(
            ("Validate", "PDF", "Tax", "Invoice"),
            ("validate", "render_pdf", "calculate_tax", "deliver_invoice"),
            strict=True,
        )
    ]
    run = await queue.submit_workflow(
        conn, nodes=nodes, edges=EDGES, idempotency_key=key
    )
    await conn.execute(
        """INSERT INTO demo_runs (workflow_id,session_id,client,preset,fault)
        VALUES($1,$2,$3,$4,$5)""",
        run,
        sid,
        client,
        preset,
        None if preset == "normal" else preset,
    )
    return run


async def own(conn, sid, run, lock=False):
    row = await conn.fetchrow(
        """
        SELECT * FROM demo_runs WHERE workflow_id=$1 AND session_id=$2
        AND created_at>clock_timestamp()-interval '24 hours'
    """
        + (" FOR UPDATE" if lock else ""),
        run,
        sid,
    )
    if not row:
        raise HTTPException(404, "Run not found or expired.")
    return row


async def simulate(conn, sid, run, mode):
    record = await own(conn, sid, run, True)
    job = await conn.fetchrow(
        """
        SELECT * FROM jobs WHERE workflow_id=$1 AND node_name='PDF' AND status='running'
          AND attempts=1 AND lease_expires_at>clock_timestamp() FOR UPDATE
    """,
        run,
    )
    if not job or record["fault"] or record["preset"] != "normal":
        raise HTTPException(409, "This action needs an active first PDF attempt.")
    await conn.execute("UPDATE demo_runs SET fault=$1 WHERE workflow_id=$2", mode, run)
    await event(conn, job, "simulated_fault", action=mode)


async def summary(conn, sid):
    return [
        dict(r)
        for r in await conn.fetch(
            """
        SELECT r.workflow_id AS id,r.created_at,r.preset,r.fault,
          count(*) FILTER(WHERE status='completed') AS completed,
          CASE WHEN bool_or(j.finished_at IS NULL) THEN 'running'
               WHEN bool_or(status='cancelled' AND last_error='RunTimeout') THEN 'timeout'
               WHEN bool_or(status='dead') THEN 'failed' ELSE 'completed' END status,
          CASE WHEN bool_and(j.finished_at IS NOT NULL) THEN max(j.finished_at) END finished_at
        FROM demo_runs r JOIN jobs j USING(workflow_id)
        WHERE r.session_id=$1 AND r.created_at>now()-interval '24 hours'
        GROUP BY r.workflow_id ORDER BY r.created_at DESC
    """,
            sid,
        )
    ]


async def graph(conn, run):
    jobs = await conn.fetch(
        """
        SELECT j.id,j.node_name AS name,j.task,j.status,j.attempts,j.max_attempts,j.heartbeat_count,
               j.lease_expires_at,j.started_at,j.finished_at,j.last_error,
               coalesce(w.name,owner.name) AS worker,j.result::text AS result
        FROM jobs j LEFT JOIN workers w ON w.id=j.locked_by
        LEFT JOIN LATERAL (SELECT w.name FROM job_events e JOIN workers w ON w.id=e.worker_id
            WHERE e.job_id=j.id AND e.event_type='claimed' ORDER BY e.id DESC LIMIT 1) owner ON true
        WHERE j.workflow_id=$1 ORDER BY j.created_at
    """,
        run,
    )
    events = await conn.fetch(
        """
        SELECT e.id,e.job_id,j.node_name AS name,e.event_type AS kind,e.at,e.attempt,w.name AS worker,e.detail::text AS detail
        FROM job_events e JOIN jobs j ON j.id=e.job_id LEFT JOIN workers w ON w.id=e.worker_id
        WHERE j.workflow_id=$1 ORDER BY e.at DESC,e.id DESC
    """,
        run,
    )
    receipt = await conn.fetchval(
        "SELECT id FROM receipts WHERE operation=(SELECT key FROM workflows WHERE id=$1)",
        run,
    )
    return dict(
        jobs=[dict(j) | {"result": json.loads(j["result"] or "null")} for j in jobs],
        events=[dict(e) | {"detail": json.loads(e["detail"])} for e in events],
        receipt=receipt,
    )


async def maintain(conn):
    async with conn.transaction():
        if not await conn.fetchval("SELECT pg_try_advisory_xact_lock(87522305)"):
            return
        stale = await conn.fetch("""
            SELECT r.workflow_id FROM demo_runs r JOIN workflows w ON w.id=r.workflow_id
            WHERE r.created_at<clock_timestamp()-interval '60 seconds'
            AND EXISTS(SELECT FROM jobs j WHERE j.workflow_id=w.id AND j.finished_at IS NULL)
            FOR UPDATE OF w
        """)
        for row in stale:
            await conn.execute(
                """
              WITH expired AS (UPDATE jobs SET status='cancelled',finished_at=clock_timestamp(),
                  locked_by=NULL,lease_expires_at=NULL,updated_at=clock_timestamp(),last_error='RunTimeout'
                  WHERE workflow_id=$1 AND finished_at IS NULL RETURNING id,attempts)
              INSERT INTO job_events(job_id,attempt,event_type) SELECT id,attempts,'cancelled' FROM expired
            """,
                row["workflow_id"],
            )
        old = await conn.fetch("""
            SELECT workflow_id FROM demo_runs WHERE created_at<now()-interval '24 hours' LIMIT 50 FOR UPDATE
        """)
        for row in old:
            run = row["workflow_id"]
            await conn.execute(
                "DELETE FROM receipts WHERE operation=(SELECT key FROM workflows WHERE id=$1)",
                run,
            )
            await conn.execute(
                "DELETE FROM job_events WHERE job_id IN (SELECT id FROM jobs WHERE workflow_id=$1)",
                run,
            )
            for table in ("job_dependencies", "jobs", "demo_runs"):
                await conn.execute(f"DELETE FROM {table} WHERE workflow_id=$1", run)
            await conn.execute("DELETE FROM workflows WHERE id=$1", run)
        await conn.execute(
            "DELETE FROM workers WHERE last_heartbeat<now()-interval '24 hours'"
        )
