import hashlib
import json
from datetime import timedelta

import asyncpg

OMITTED = object()


async def _check_missing_conflict(conn):
    isolation = await conn.fetchval("SELECT current_setting('transaction_isolation')")
    if isolation in ("repeatable read", "serializable"):
        raise asyncpg.SerializationError("Concurrent submission conflict")


class Conflict(ValueError):
    """A different request already used this key."""


class TooLarge(ValueError):
    pass


def encode(value, *, limited=True):
    data = json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )
    if limited and len(data.encode()) > 65536:
        raise TooLarge("JSON exceeds 64 KiB")
    return data


def fingerprint(request):
    return hashlib.sha256(encode(request, limited=False).encode()).hexdigest()


INSERT = """
WITH new_job AS (
    INSERT INTO jobs(queue, task, payload, status, priority, run_at,
                     max_attempts, idempotency_key, fingerprint)
    VALUES ($1, $2, $3::text::jsonb, 'queued', $4,
            clock_timestamp() + $5::interval, $6, $7, $8)
    ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
    RETURNING id
)
INSERT INTO job_events(job_id, event_type)
SELECT id, 'enqueued' FROM new_job RETURNING job_id
"""


class Queue:
    def __init__(self, registry, name="default"):
        self.registry = registry
        self.name = name

    async def enqueue(
        self,
        conn,
        *,
        task,
        payload,
        idempotency_key=None,
        priority=OMITTED,
        delay=OMITTED,
        max_attempts=OMITTED,
    ):
        policy = self.registry.tasks[task]
        body = encode(payload)
        request = {"task": task, "payload": payload, "queue": self.name}
        if priority is not OMITTED:
            request["priority"] = priority
        else:
            priority = 0
        if delay is not OMITTED:
            request["delay_us"] = (
                None if delay is None else delay // timedelta(microseconds=1)
            )
        else:
            delay = None
        if max_attempts is not OMITTED:
            request["max_attempts"] = max_attempts
        if max_attempts is OMITTED or max_attempts is None:
            max_attempts = policy.max_attempts
        if max_attempts < 1 or (not policy.replay_safe and max_attempts != 1):
            raise ValueError("Invalid attempt limit")
        digest = fingerprint(request)
        for _ in range(3):
            job = await conn.fetchval(
                INSERT,
                self.name,
                task,
                body,
                priority,
                delay or timedelta(),
                max_attempts,
                idempotency_key,
                digest,
            )
            if job is not None:
                return job
            # A new statement sees a concurrent winner at Read Committed.
            row = await conn.fetchrow(
                "SELECT id, fingerprint FROM jobs WHERE queue=$1 AND idempotency_key=$2",
                self.name,
                idempotency_key,
            )
            if row:
                if row["fingerprint"] != digest:
                    raise Conflict("Submission key already used")
                return row["id"]
            await _check_missing_conflict(conn)
        raise RuntimeError("Submission repeatedly removed during lookup")

    async def submit_workflow(
        self, conn, *, nodes=None, edges=None, idempotency_key, replay_of=None
    ):
        from .workflows import submit

        return await submit(self, conn, nodes, edges, idempotency_key, replay_of)
