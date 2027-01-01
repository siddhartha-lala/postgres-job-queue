from .transitions import fail, guarded


async def heartbeat(conn, job, lease):
    async with conn.transaction(isolation="read_committed"):
        return await guarded(
            conn,
            job,
            "heartbeat",
            """
            UPDATE jobs SET lease_expires_at=clock_timestamp()+make_interval(secs=>$4),
              heartbeat_count=heartbeat_count+1, updated_at=clock_timestamp()
        """,
            lease,
        )


async def reap(conn, queue):
    rows = await conn.fetch(
        """
        SELECT * FROM jobs WHERE status='running' AND lease_expires_at<=statement_timestamp()
        AND queue=$1 ORDER BY lease_expires_at,id LIMIT 100
    """,
        queue,
    )
    count = 0
    for row in rows:
        count += await fail(conn, row, "LeaseExpired", expired=True)
    return count
