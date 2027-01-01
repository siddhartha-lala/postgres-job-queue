"""Synthetic handlers for the isolated inspector database only."""

import asyncio
import os

import asyncpg

from engine import PermanentError, Registry, Result

registry = Registry()


@registry.task("validate", replay_safe=True)
async def validate(ctx, payload):
    await asyncio.sleep(0.5)
    return {"valid": True}


@registry.task("calculate_tax", replay_safe=True)
async def tax(ctx, payload):
    await asyncio.sleep(1.2)
    return {"tax_cents": 850}


async def fault(conn, job_id):
    return await conn.fetchval(
        """
        SELECT r.fault FROM demo_runs r JOIN jobs j ON r.workflow_id=j.workflow_id
        WHERE j.id=$1 AND j.attempts=1 AND j.status='running'
    """,
        job_id,
    )


@registry.task("render_pdf", max_attempts=3, replay_safe=True, timeout=55)
async def pdf(ctx, payload):
    if ctx.attempt == 1:
        c = await asyncpg.connect(os.environ["ENGINE_DATABASE_URL"])
        try:
            for _ in range(120):
                await asyncio.sleep(0.25)
                mode = await fault(c, ctx.job_id)
                if mode == "crash":
                    # End only this disposable attempt. The reaper must recover it.
                    raise asyncio.CancelledError()
                if mode == "pause":
                    break
                if mode == "retry":
                    raise RuntimeError()
                if mode == "fail":
                    raise PermanentError()
        finally:
            await c.close()
    else:
        await asyncio.sleep(2)
    return {"document": "Order summary (text stub)", "attempt": ctx.attempt}


@registry.task("deliver_invoice", replay_safe=True)
async def invoice(ctx, payload):
    await asyncio.sleep(1.2)

    async def receipt(conn):
        await conn.execute(
            "INSERT INTO receipts(operation) VALUES($1) ON CONFLICT DO NOTHING",
            payload["order"],
        )

    return Result(
        {"delivered": True, "tax_cents": ctx.parent_results["Tax"]["tax_cents"]},
        effect=receipt,
    )


def configure_worker(worker):
    async def wait(job, renewal=False):
        if job["task"] != "render_pdf" or job["attempts"] != 1:
            return
        conn = await asyncpg.connect(os.environ["ENGINE_DATABASE_URL"])
        try:
            mode = await fault(conn, job["id"])
            if mode == "crash":
                if renewal:
                    await asyncio.Event().wait()
                raise asyncio.CancelledError()
            if mode != "pause":
                return
            if renewal:
                # The slot cancels renewal after the old completion returns.
                await asyncio.Event().wait()
            for _ in range(80):
                row = await conn.fetchrow(
                    """
                    SELECT j.status,j.attempts,r.fault FROM jobs j JOIN demo_runs r
                    ON r.workflow_id=j.workflow_id WHERE j.id=$1
                """,
                    job["id"],
                )
                if (
                    not row
                    or not row["fault"]
                    or row["status"] in ("completed", "dead", "cancelled")
                ):
                    return
                await asyncio.sleep(0.25)
        finally:
            await conn.close()

    async def heartbeat(job):
        await wait(job, renewal=True)

    worker.before_heartbeat = heartbeat
    worker.before_completion = wait
