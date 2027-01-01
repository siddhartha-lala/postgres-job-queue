import argparse
import asyncio
import json
import os
from importlib import import_module
from uuid import UUID

import asyncpg

from .sdk import Queue
from .store.migrate import migrate
from .worker import Worker


async def show(conn, job_id):
    row = await conn.fetchval(
        "SELECT row_to_json(j)::text FROM jobs j WHERE id=$1", job_id
    )
    if not row:
        raise SystemExit("Job not found")
    data = json.loads(row)
    data["events"] = [
        json.loads(r[0])
        for r in await conn.fetch(
            "SELECT row_to_json(e)::text FROM job_events e WHERE job_id=$1 ORDER BY id",
            job_id,
        )
    ]
    print(json.dumps(data, indent=2))


async def execute(args):
    conn = await asyncpg.connect(os.environ["ENGINE_DATABASE_URL"])
    try:
        if args.command == "migrate":
            return await migrate(conn)
        if args.command == "show":
            return await show(conn, args.id)
        registry = import_module(os.environ["ENGINE_APP"]).registry
        queue = Queue(registry, args.queue)
        if args.command == "worker":
            return await Worker(queue).run(conn)
        print(
            await queue.enqueue(
                conn, task=args.task, payload=args.payload, idempotency_key=args.key
            )
        )
    finally:
        await conn.close()


def main():
    parser = argparse.ArgumentParser(prog="engine")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("migrate")
    sub.add_parser("show").add_argument("id", type=UUID)
    worker = sub.add_parser("worker")
    submit = sub.add_parser("submit")
    submit.add_argument("task")
    submit.add_argument("payload", type=json.loads)
    submit.add_argument("--key")
    for p in (worker, submit):
        p.add_argument("--queue", default="default")
    asyncio.run(execute(parser.parse_args()))
