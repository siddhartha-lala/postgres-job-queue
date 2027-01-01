import argparse
import asyncio
import json
import os
from importlib import import_module
from pathlib import Path
from uuid import UUID

import asyncpg

from .retention import cleanup, replay
from .sdk import Queue
from .store.migrate import migrate
from .worker import Worker


async def follow(conn, job_id):
    seen = set()
    while True:
        status = await conn.fetchval("SELECT status FROM jobs WHERE id=$1", job_id)
        if not status:
            raise SystemExit("Job not found")
        for row in await conn.fetch(
            "SELECT * FROM job_events WHERE job_id=$1 ORDER BY id", job_id
        ):
            if row["id"] not in seen:
                print(json.dumps(dict(row), default=str), flush=True)
                seen.add(row["id"])
        if status in {"completed", "dead", "cancelled"}:
            return
        await asyncio.sleep(1)


async def show(conn, job_id):
    row = await conn.fetchval(
        "SELECT row_to_json(j)::text FROM (SELECT jobs.*,workers.name AS worker_name FROM jobs LEFT JOIN workers ON workers.id=jobs.locked_by WHERE jobs.id=$1) j",
        job_id,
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


async def workflow(conn, args):
    if args.action in ("submit", "rerun"):
        queue = Queue(import_module(os.environ["ENGINE_APP"]).registry, args.queue)
        if args.action == "submit":
            spec = json.loads(args.file.read_text(encoding="utf8"))
            return print(
                await queue.submit_workflow(
                    conn,
                    nodes=spec["nodes"],
                    edges=spec["edges"],
                    idempotency_key=args.key,
                )
            )
        return print(
            await queue.submit_workflow(
                conn, idempotency_key=args.key, replay_of=args.id
            )
        )
    seen = set()
    while True:
        rows = await conn.fetch(
            "SELECT node_name,status,attempts,result::text,id FROM jobs WHERE workflow_id=$1 ORDER BY created_at",
            args.id,
        )
        if not rows:
            raise SystemExit("Workflow missing")
        if args.action == "show":
            return print(json.dumps([dict(r) for r in rows], default=str, indent=2))
        events = await conn.fetch(
            "SELECT j.node_name,e.* FROM job_events e JOIN jobs j ON j.id=e.job_id WHERE workflow_id=$1 ORDER BY e.id",
            args.id,
        )
        for e in events:
            if e["id"] not in seen:
                print(json.dumps(dict(e), default=str), flush=True)
                seen.add(e["id"])
        if all(r["status"] in ("completed", "dead", "cancelled") for r in rows):
            return
        await asyncio.sleep(1)


async def execute(args):
    if args.command == "worker":
        module = import_module(os.environ["ENGINE_APP"])
        worker = Worker(
            Queue(module.registry, args.queue),
            args.lease,
            args.heartbeat,
            args.reaper,
            args.slots,
            args.drain,
        )
        if hasattr(module, "configure_worker"):
            module.configure_worker(worker)
        return await worker.run(os.environ["ENGINE_DATABASE_URL"])
    conn = await asyncpg.connect(os.environ["ENGINE_DATABASE_URL"])
    try:
        if args.command == "workflow":
            return await workflow(conn, args)
        if args.command == "migrate":
            await migrate(conn)
            if args.demo:
                await migrate(conn, package="apps.demo")
            return
        if args.command == "cleanup":
            return print(await cleanup(conn))
        if args.command == "follow":
            return await follow(conn, args.id)
        if args.command == "show":
            return await show(conn, args.id)
        registry = import_module(os.environ["ENGINE_APP"]).registry
        if args.command == "replay":
            return print(await replay(conn, args.id, registry))
        queue = Queue(registry, args.queue)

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
    sub.add_parser("migrate").add_argument("--demo", action="store_true")
    sub.add_parser("cleanup")
    flow = sub.add_parser("workflow").add_subparsers(dest="action", required=True)
    for name in ["submit", "show", "follow", "rerun"]:
        action = flow.add_parser(name)
        if name == "submit":
            action.add_argument("file", type=Path)
        else:
            action.add_argument("id", type=UUID)
        if name in ("submit", "rerun"):
            action.add_argument("--key", required=True)
            action.add_argument("--queue", default="default")
    for command in ("follow", "replay"):
        sub.add_parser(command).add_argument("id", type=UUID)
    sub.add_parser("show").add_argument("id", type=UUID)
    worker = sub.add_parser("worker")
    worker.add_argument("--lease", type=float, default=30)
    worker.add_argument("--heartbeat", type=float, default=10)
    worker.add_argument("--reaper", type=float, default=5)
    worker.add_argument("--slots", type=int, default=4)
    worker.add_argument("--drain", type=float, default=30)
    submit = sub.add_parser("submit")
    submit.add_argument("task")
    submit.add_argument("payload", type=json.loads)
    submit.add_argument("--key")
    for p in (worker, submit):
        p.add_argument("--queue", default="default")
    asyncio.run(execute(parser.parse_args()))
