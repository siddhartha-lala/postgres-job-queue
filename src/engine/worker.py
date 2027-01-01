import asyncio
import json
import logging
import random
from dataclasses import dataclass, field
from uuid import UUID, uuid4

from .sdk import encode
from .transitions import claim, finish


@dataclass
class Context:
    job_id: UUID
    attempt: int
    worker_id: UUID
    parent_results: dict = field(default_factory=dict)


class Worker:
    def __init__(self, queue, lease=30):
        self.queue = queue
        self.id = uuid4()
        self.lease = lease

    async def once(self, conn):
        job = await claim(conn, self.queue.name, self.id, self.lease)
        if not job:
            return False
        ctx = Context(job["id"], job["attempts"], self.id)
        try:
            task = self.queue.registry.tasks[job["task"]]
            async with asyncio.timeout(task.timeout):
                result = await task.handler(ctx, json.loads(job["payload"]))
            encode(result)
        except Exception as exc:
            logging.exception("Job %s failed", ctx.job_id)
            await finish(conn, job, error=type(exc).__name__)
        else:
            await finish(conn, job, result)
        return True

    async def run(self, conn):
        idle = 0.05
        while True:
            if await self.once(conn):
                idle = 0.05
            else:
                await asyncio.sleep(random.uniform(0.05, idle))
                idle = min(1, idle * 2)
