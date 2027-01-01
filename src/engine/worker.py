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

MAX_DB_RETRIES = 5
_TRANSIENT_SQLSTATE_PREFIXES = ("08", "40", "53")
_TRANSIENT_SQLSTATES = {"57P01", "57P02", "57P03"}


def is_transient_db_error(exc):
    if isinstance(
        exc,
        (
            asyncpg.PostgresConnectionError,
            asyncpg.InterfaceError,
            asyncpg.TooManyConnectionsError,
            asyncpg.DeadlockDetectedError,
            asyncpg.SerializationError,
            asyncpg.InternalServerError,
            OSError,
            TimeoutError,
        ),
    ):
        return True
    sqlstate = getattr(exc, "sqlstate", None)
    return bool(
        sqlstate
        and (
            sqlstate in _TRANSIENT_SQLSTATES
            or sqlstate.startswith(_TRANSIENT_SQLSTATE_PREFIXES)
        )
    )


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
        self._hb_conn = None
        self._hb_url = None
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

    async def _discard_hb_conn(self, conn):
        if conn is self._hb_conn:
            self._hb_conn = None
        if conn is not None and not conn.is_closed():
            with suppress(Exception):
                conn.terminate()

    async def _send_heartbeat(self, conn, job, timeout):
        started = time.monotonic()
        await asyncio.wait_for(self.renew_lock.acquire(), timeout=timeout)
        hb_task = None
        active_conn = None
        try:
            remaining = timeout - (time.monotonic() - started)
            if remaining <= 0:
                raise TimeoutError("Heartbeat lock wait exceeded deadline")
            async with asyncio.timeout(remaining):
                if self._hb_url is not None:
                    if self._hb_conn is None or self._hb_conn.is_closed():
                        self._hb_conn = await asyncpg.connect(self._hb_url)
                    active_conn = self._hb_conn
                else:
                    active_conn = conn
                hb_task = asyncio.create_task(heartbeat(active_conn, job, self.lease))
                return await asyncio.shield(hb_task)
        except asyncio.CancelledError:
            # Allow a brief grace window so cancellation does not abort the wire
            # protocol of a shared heartbeat connection.
            if hb_task is not None and not hb_task.done():
                try:
                    await asyncio.wait_for(hb_task, timeout=0.5)
                except BaseException:
                    hb_task.cancel()
                    with suppress(BaseException):
                        await hb_task
                    if self._hb_url is not None:
                        await self._discard_hb_conn(active_conn)
            raise
        except BaseException as exc:
            if hb_task is not None and not hb_task.done():
                hb_task.cancel()
                with suppress(BaseException):
                    await hb_task
            if self._hb_url is not None and is_transient_db_error(exc):
                await self._discard_hb_conn(active_conn)
            raise
        finally:
            self.renew_lock.release()

    async def renew(self, conn, job, started):
        deadline = started + self.lease
        failures = 0
        while True:
            wait = min(self.interval, max(0, deadline - time.monotonic()))
            if failures:
                wait = min(wait, 0.25 * 2 ** min(failures - 1, 3))
            await asyncio.sleep(wait)
            await self.before_heartbeat(job)
            sent = time.monotonic()
            if sent >= deadline:
                return
            try:
                if not await self._send_heartbeat(
                    conn, job, min(self.interval, deadline - sent)
                ):
                    return
                deadline = sent + self.lease
                failures = 0
            except (
                TimeoutError,
                asyncpg.PostgresError,
                asyncpg.InterfaceError,
                OSError,
            ) as exc:
                failures += 1
                if not is_transient_db_error(exc):
                    log.exception("Fatal renewal error for %s", job["id"])
                    raise
                log.warning(
                    "Renewal failed for %s (%d): %s",
                    job["id"],
                    failures,
                    type(exc).__name__,
                )

    async def _sleep_or_stop(self, delay):
        with suppress(TimeoutError):
            await asyncio.wait_for(self.stop.wait(), max(0, delay))

    def _retry_delay(self, failures):
        cap = min(self.reaper * 8, 0.25 * 2 ** (failures - 1))
        return random.uniform(cap * 0.5, cap)

    async def slot(self, pool, reserved):
        idle = 0.05
        failures = 0
        while not self.stop.is_set():
            try:
                async with pool.acquire() as conn:
                    if self.stop.is_set():
                        return
                    started = time.monotonic()
                    job = await claim(conn, self.queue.name, self.id, self.lease)
                failures = 0
            except Exception as exc:
                if not is_transient_db_error(exc):
                    log.exception("Fatal claim error on worker %s", self.id)
                    raise
                failures += 1
                if failures >= MAX_DB_RETRIES:
                    log.error(
                        "Claim failed %d consecutive times on worker %s; exiting",
                        failures,
                        self.id,
                    )
                    raise
                delay = self._retry_delay(failures)
                log.warning(
                    "Transient claim error on worker %s (%d/%d): %s; retrying in %.2fs",
                    self.id,
                    failures,
                    MAX_DB_RETRIES,
                    type(exc).__name__,
                    delay,
                )
                await self._sleep_or_stop(delay)
                continue
            if not job:
                await asyncio.sleep(random.uniform(0.05, idle))
                idle = min(1, idle * 2)
                continue
            idle = 0.05
            async with asyncio.TaskGroup() as group:
                work = group.create_task(self.execute(pool, job))
                renewal = group.create_task(
                    self.renew(self._hb_conn or reserved, job, started)
                )
                _, pending = await asyncio.wait(
                    (work, renewal), return_when=asyncio.FIRST_COMPLETED
                )
                for task in pending:
                    task.cancel()

    async def maintenance(self, pool):
        next_cleanup = time.monotonic() + 3600
        failures = 0
        while not self.stop.is_set():
            try:
                async with pool.acquire() as conn:
                    await conn.execute(
                        "UPDATE workers SET last_heartbeat=clock_timestamp() WHERE id=$1",
                        self.id,
                    )
                    await reap(conn, self.queue.name)
                    if time.monotonic() >= next_cleanup:
                        await cleanup(conn)
                        next_cleanup = time.monotonic() + 3600
                failures = 0
            except Exception as exc:
                if not is_transient_db_error(exc):
                    log.exception("Fatal maintenance error on worker %s", self.id)
                    raise
                failures += 1
                if failures >= MAX_DB_RETRIES:
                    log.error(
                        "Maintenance failed %d consecutive times on worker %s; exiting",
                        failures,
                        self.id,
                    )
                    raise
                delay = self._retry_delay(failures)
                log.warning(
                    "Transient maintenance error on worker %s (%d/%d): %s; retrying in %.2fs",
                    self.id,
                    failures,
                    MAX_DB_RETRIES,
                    type(exc).__name__,
                    delay,
                )
                await self._sleep_or_stop(delay)
                continue
            await self._sleep_or_stop(self.reaper)

    async def run(self, url):
        loop = asyncio.get_running_loop()
        with suppress(NotImplementedError):
            loop.add_signal_handler(signal.SIGTERM, self.stop.set)
        size = min(self.slots + 1, 5)
        async with asyncpg.create_pool(url, min_size=size, max_size=size) as pool:
            self._hb_url = url
            self._hb_conn = await asyncpg.connect(url)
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
                        group.create_task(self.slot(pool, self._hb_conn))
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
                hb_conn = self._hb_conn
                self._hb_conn = None
                self._hb_url = None
                if hb_conn is not None and not hb_conn.is_closed():
                    with suppress(Exception):
                        await hb_conn.close()
