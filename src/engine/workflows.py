import json
from contextlib import nullcontext
from graphlib import TopologicalSorter

from .sdk import Conflict, _check_missing_conflict, encode, fingerprint


def validate(queue, nodes, edges, rerun):
    if not 1 <= len(nodes) <= 50 or len(edges) > 200:
        raise ValueError("Graph size outside limits")
    parents = {}
    for node in nodes:
        if set(node) != {"name", "task", "payload"}:
            raise ValueError("Expected name, task and payload")
        name = node["name"]
        task = queue.registry.tasks.get(node["task"])
        if not task or not isinstance(name, str) or not name or name in parents:
            raise ValueError("Unknown task or invalid node name")
        if rerun and not task.replay_safe:
            raise ValueError("Task cannot be rerun")
        encode(node["payload"])
        parents[name] = set()
    for parent, child in edges:
        if child not in parents or parent not in parents or parent in parents[child]:
            raise ValueError("Invalid edge")
        parents[child].add(parent)
    TopologicalSorter(parents).prepare()
    return parents


async def submit(queue, conn, nodes, edges, key, source):
    from .transitions import event

    if not key:
        raise ValueError("Submission key required")
    async with (
        nullcontext()
        if conn.is_in_transaction()
        else conn.transaction(isolation="read_committed")
    ):
        if source:
            root = await conn.fetchval(
                """
                WITH RECURSIVE path AS (
                   SELECT id,replay_of_workflow_id FROM workflows WHERE id=$1
                   UNION ALL
                   SELECT w.id,w.replay_of_workflow_id FROM workflows w JOIN path p ON w.id=p.replay_of_workflow_id
                ) SELECT id FROM path WHERE replay_of_workflow_id IS NULL
            """,
                source,
            )
            if not await conn.fetchval(
                "SELECT id FROM workflows WHERE id=$1 FOR UPDATE", root
            ):
                raise LookupError("Source missing")
            original = await conn.fetchval(
                """
                SELECT specification FROM workflows WHERE id=$1 AND scope=$2 AND key<>$3
                AND NOT EXISTS(SELECT FROM jobs WHERE workflow_id=$1 AND finished_at IS NULL)
            """,
                source,
                queue.name,
                key,
            )
            if not original:
                raise ValueError("Rerun a finished workflow with a new key")
            spec = json.loads(original)
            if (nodes is not None and nodes != spec["nodes"]) or (
                edges is not None
                and encode(edges, limited=False) != encode(spec["edges"], limited=False)
            ):
                raise ValueError("Rerun must use original graph")
            nodes, edges = spec["nodes"], spec["edges"]
        parents = validate(queue, nodes, edges, source)
        graph = {"nodes": nodes, "edges": edges}
        digest = fingerprint({"graph": graph, "source": str(source)})
        workflow = None
        for _ in range(3):
            workflow = await conn.fetchval(
                """
                INSERT INTO workflows(scope,key,fingerprint,specification,replay_of_workflow_id)
                VALUES($1,$2,$3,$4,$5) ON CONFLICT(scope,key) DO NOTHING RETURNING id
            """,
                queue.name,
                key,
                digest,
                encode(graph, limited=False),
                source,
            )
            if workflow:
                break
            # A new statement sees a concurrent winner at Read Committed.
            existing = await conn.fetchrow(
                "SELECT id,fingerprint FROM workflows WHERE scope=$1 AND key=$2",
                queue.name,
                key,
            )
            if existing:
                if existing["fingerprint"] != digest:
                    raise Conflict("Workflow key already used")
                return existing["id"]
            await _check_missing_conflict(conn)
        if not workflow:
            raise RuntimeError("Workflow submission repeatedly removed during lookup")
        ids = {}
        for node in nodes:
            name = node["name"]
            job = await conn.fetchrow(
                """
                INSERT INTO jobs(workflow_id,node_name,queue,task,payload,status,max_attempts,fingerprint)
                VALUES($1,$2,$3,$4,$5::text::jsonb,$6,$7,$8) RETURNING *
            """,
                workflow,
                name,
                queue.name,
                node["task"],
                encode(node["payload"]),
                "blocked" if parents[name] else "queued",
                queue.registry.tasks[node["task"]].max_attempts,
                fingerprint(node),
            )
            ids[name] = job["id"]
            await event(conn, job, "enqueued")
        await conn.executemany(
            "INSERT INTO job_dependencies(workflow_id,parent,child) VALUES($1,$2,$3)",
            [(workflow, ids[p], ids[c]) for p, c in edges],
        )
        return workflow


async def lock_workflow(conn, job):
    if job.get("workflow_id"):
        await conn.execute(
            "SELECT id FROM workflows WHERE id=$1 FOR UPDATE", job["workflow_id"]
        )


async def advance(conn, job, failed=False):
    from .transitions import event

    if not job.get("workflow_id"):
        return
    if failed:
        rows = await conn.fetch(
            """
            WITH RECURSIVE descendants AS (
                SELECT child FROM job_dependencies WHERE parent=$1
                UNION
                SELECT d.child FROM job_dependencies d JOIN descendants x ON d.parent=x.child
            ) UPDATE jobs SET status='cancelled',finished_at=clock_timestamp(),updated_at=clock_timestamp()
              WHERE status='blocked' AND id IN (SELECT child FROM descendants) RETURNING *
        """,
            job["id"],
        )
    else:
        rows = await conn.fetch(
            """
            UPDATE jobs j SET status='queued',updated_at=clock_timestamp(),run_at=clock_timestamp()
            WHERE j.status='blocked' AND j.id IN (SELECT child FROM job_dependencies WHERE parent=$1)
              AND NOT EXISTS (
                SELECT FROM job_dependencies d JOIN jobs p ON p.id=d.parent
                WHERE d.child=j.id AND p.status<>'completed'
              ) RETURNING j.*
        """,
            job["id"],
        )
    for row in rows:
        await event(conn, row, "cancelled" if failed else "unblocked")


async def parent_results(store, job):
    if not job.get("workflow_id"):
        return {}
    rows = await store.fetch(
        """
        SELECT p.node_name,p.result::text FROM jobs p JOIN job_dependencies d ON p.id=d.parent WHERE d.child=$1
    """,
        job["id"],
    )
    return {name: json.loads(value) for name, value in rows}
