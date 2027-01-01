import asyncio
import json
import logging
import random
import signal
import socket
import time
from contextlib import suppress
from dataclasses import dataclass, field
from uuid import UUID, uuid4

import asyncpg

from .leases import heartbeat, reap
from .registry import PermanentError
from .retention import cleanup
from .sdk import TooLarge, encode
from .transitions import EffectFailure, Result, claim, fail, finish
from .workflows import parent_results

log = logging.getLogger(__name__)


@dataclass
class Context:
    job_id: UUID
    attempt: int
    worker_id: UUID
    parent_results: dict = field(default_factory=dict)


async def noop(job):
    pass


class Worker:
    def __init__(self, queue, lease=30, interval=10, reaper=5, slots=4, drain=30):
        if not 0 < interval < lease or slots < 1 or reaper <= 0:
            raise ValueError("Invalid worker settings")
        self.queue = queue
        self.id = uuid4()
        self.lease = lease
        self.interval = interval
        self.reaper = reaper
        self.slots = slots
        self.drain = drain
        self.stop = asyncio.Event()
        self.renew_lock = asyncio.Lock()
        self.before_completion = self.before_heartbeat = self.before_commit = noop

    async def once(self, conn):
        """Single short attempt for integration tests without a renewal loop."""
        job = await claim(conn, self.queue.name, self.id, self.lease)
        if job:
            await self.execute(conn, job)
        return bool(job)

    async def execute(self, store, job):
        ctx = Context(job["id"], job["attempts"], self.id)
        try:
            ctx.parent_results = await parent_results(store, job)
            task = self.queue.registry.tasks[job["task"]]
            async with asyncio.timeout(task.timeout):
                result = await task.handler(ctx, json.loads(job["payload"]))
            encode(result.value if isinstance(result, Result) else result)
        except Exception as exc:
            log.exception("Job %s failed", ctx.job_id)
            return await fail(
                store,
                job,
                type(exc).__name__,
                permanent=isinstance(exc, (PermanentError, TooLarge)),
            )
        await self.before_completion(job)
        try:
            return await finish(store, job, result, before_commit=self.before_commit)
        except EffectFailure as exc:
            log.exception("Local effect rolled back for %s", ctx.job_id)
            return await fail(store, job, exc.args[0])

    async def renew(self, conn, job, started):
        deadline = started + self.lease
        while True:
            await asyncio.sleep(min(self.interval, max(0, deadline - time.monotonic())))
            await self.before_heartbeat(job)
            sent = time.monotonic()
            if sent >= deadline:
                return
            try:
                async with asyncio.timeout(min(self.interval, deadline - sent)):
                    async with self.renew_lock:
                        if not await heartbeat(conn, job, self.lease):
                            return
                deadline = sent + self.lease
            except (
                TimeoutError,
                asyncpg.PostgresError,
                asyncpg.InterfaceError,
                OSError,
            ):
                log.exception("Renewal failed for %s", job["id"])

    async def slot(self, pool, reserved):
        idle = 0.05
        while not self.stop.is_set():
            async with pool.acquire() as conn:
                if self.stop.is_set():
                    return
                started = time.monotonic()
                job = await claim(conn, self.queue.name, self.id, self.lease)
            if not job:
                await asyncio.sleep(random.uniform(0.05, idle))
                idle = min(1, idle * 2)
                continue
            idle = 0.05
            async with asyncio.TaskGroup() as group:
                work = group.create_task(self.execute(pool, job))
                renewal = group.create_task(self.renew(reserved, job, started))
                _, pending = await asyncio.wait(
                    (work, renewal), return_when=asyncio.FIRST_COMPLETED
                )
                for task in pending:
                    task.cancel()

    async def maintenance(self, pool):
        next_cleanup = time.monotonic() + 3600
        while not self.stop.is_set():
            async with pool.acquire() as conn:
                await conn.execute(
                    "UPDATE workers SET last_heartbeat=clock_timestamp() WHERE id=$1",
                    self.id,
                )
                await reap(conn, self.queue.name)
                if time.monotonic() >= next_cleanup:
                    await cleanup(conn)
                    next_cleanup = time.monotonic() + 3600
            await asyncio.sleep(self.reaper)

    async def run(self, url):
        loop = asyncio.get_running_loop()
        with suppress(NotImplementedError):
            loop.add_signal_handler(signal.SIGTERM, self.stop.set)
        size = min(self.slots + 1, 5)
        async with asyncpg.create_pool(url, min_size=size, max_size=size) as pool:
            reserved = await asyncpg.connect(url)
            try:
                await pool.execute(
                    "INSERT INTO workers(id,name,queues) VALUES($1,$2,$3)",
                    self.id,
                    socket.gethostname(),
                    [self.queue.name],
                )
                async with asyncio.TaskGroup() as group:
                    maintenance = group.create_task(self.maintenance(pool))
                    slots = [
                        group.create_task(self.slot(pool, reserved))
                        for _ in range(self.slots)
                    ]
                    await self.stop.wait()
                    maintenance.cancel()
                    await pool.execute(
                        "UPDATE workers SET draining=true WHERE id=$1", self.id
                    )
                    _, pending = await asyncio.wait(slots, timeout=self.drain)
                    for slot in pending:
                        slot.cancel()
            finally:
                await reserved.close()
