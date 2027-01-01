import asyncio
import json
import os
from uuid import uuid4

import asyncpg

from engine import Queue
from engine.transitions import event


def install(worker):
    def selected(job):
        return (
            job["task"] == "summary"
            and job["attempts"] == 1
            and json.loads(job["payload"]).get("pause")
        )

    async def block_renewal(job):
        if selected(job):
            # The slot cancels this wait when the completion attempt returns.
            await asyncio.Event().wait()

    async def pause(job):
        if not selected(job):
            return
        conn = await asyncpg.connect(os.environ["ENGINE_DATABASE_URL"])
        try:
            async with conn.transaction():
                await conn.execute(
                    "INSERT INTO faults(job_id,paused) VALUES($1,true)", job["id"]
                )
                await event(
                    conn, job, "simulated_fault", action="pause handler and renewals"
                )
            async with asyncio.timeout(60):
                while await conn.fetchval(
                    "SELECT paused FROM faults WHERE job_id=$1", job["id"]
                ):
                    await asyncio.sleep(0.1)
        finally:
            await conn.close()

    worker.before_completion = pause
    worker.before_heartbeat = block_renewal


async def demo(conn):
    from .tasks import registry

    queue = Queue(registry)
    order = str(uuid4())
    nodes = [
        {"name": "Validate", "task": "echo", "payload": {"order": order}},
        {"name": "PDF", "task": "summary", "payload": {"order": order, "pause": True}},
        {"name": "Tax", "task": "tax", "payload": {"subtotal_cents": 8500}},
        {"name": "Invoice", "task": "deliver", "payload": {}},
    ]
    edges = [
        ["Validate", "PDF"],
        ["Validate", "Tax"],
        ["PDF", "Invoice"],
        ["Tax", "Invoice"],
    ]
    workflow = await queue.submit_workflow(
        conn, nodes=nodes, edges=edges, idempotency_key=order
    )
    print("Validate -> [PDF, Tax] -> Invoice", workflow)
    seen = set()
    async with asyncio.timeout(55):
        while True:
            rows = await conn.fetch(
                """
                SELECT e.*,j.node_name FROM jobs j JOIN job_events e ON j.id=e.job_id
                WHERE j.workflow_id=$1 ORDER BY e.id
            """,
                workflow,
            )
            for r in rows:
                if r["id"] in seen:
                    continue
                seen.add(r["id"])
                print(
                    r["node_name"],
                    r["event_type"],
                    r["attempt"],
                    r["worker_id"],
                    r["detail"],
                )
                if r["node_name"] == "PDF" and r["event_type"] == "completed":
                    await conn.execute(
                        "UPDATE faults SET paused=false WHERE job_id=$1", r["job_id"]
                    )
            pdf = [r["event_type"] for r in rows if r["node_name"] == "PDF"]
            if "rejected" in pdf and any(
                r["node_name"] == "Invoice" and r["event_type"] == "completed"
                for r in rows
            ):
                receipts = await conn.fetchval(
                    "SELECT count(*) FROM receipts WHERE operation=$1",
                    "invoice:" + order,
                )
                assert (
                    receipts == 1
                    and pdf.count("claimed") == 2
                    and pdf.count("completed") == 1
                )
                print(
                    "Verified two PDF claims, one accepted PDF completion and one receipt"
                )
                return
            await asyncio.sleep(0.2)


async def main():
    conn = await asyncpg.connect(os.environ["ENGINE_DATABASE_URL"])
    try:
        await demo(conn)
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
