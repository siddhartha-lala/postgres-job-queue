# PostgreSQL workflow engine

**Build a durable Python job queue that lets people watch a worker fail, see another worker recover the job, and verify why only one result was accepted.**

The intended user is a Python team already storing business data in PostgreSQL. An order and its background work should commit together. A slow invoice renderer should never hold the checkout request open. When a job stalls, an operator should be able to tell what happened and whether retrying it is safe.

The portfolio deliverable is a working package, a reproducible failure demo, and a short engineering report with real measurements. The first release ships a CLI for standalone jobs. Static workflows and a browser inspector follow separately. Durable replay of arbitrary Python programs, dynamic graphs, recurring schedules, and cross-database transactions are out of scope.

**Why build this when Procrastinate, PgQueuer and DBOS exist?** The project is a teaching tool for engineers evaluating durable execution. A reviewer can pause an attempt, inspect the SQL that rejects its late result, and reproduce the same race in a test. The engineering report explains what each guarantee costs. For production adoption, evaluate maintained alternatives against the application’s requirements.

## 1. The demo to build toward

**Start in the terminal.** In the core release, submit a standalone PDF job, follow its events, terminate its worker and watch another process recover it. Print the job ID, worker ID, attempt, lease expiry and outcome on each relevant line. Inspect the stored result and receipt after recovery.

Once workflows ship, run the following order scenario from the CLI. Print the graph and stream its transitions. The optional React inspector later presents the same graph, countdown and timeline together.

```text
                 ┌─ Render PDF ─────┐
Validate order ──┤                  ├─ Deliver invoice
                 └─ Calculate tax ──┘
```

The PDF is a pre-tax item summary. The final task combines both outputs into a simulated delivery. Everything uses synthetic data.

1. **Start an order.** Two branches run concurrently. Delivery waits for both.
2. **Pause the PDF worker.** Suspend its handler and heartbeat. Keep its attempt visible while the lease counts down.
3. **Watch recovery.** The reaper schedules a retry. A different worker claims attempt 2 and finishes. Delivery runs once in this scenario.
4. **Resume the old attempt.** Show the rejected update alongside the accepted result. The stale attempt changes neither the result nor the dependency graph.
5. **Inspect the evidence.** Show two claims, one accepted PDF completion, one delivery receipt, and the reason for rejection. Label simulated failures clearly.

Use an 8-second lease and a 2-second heartbeat for the demo. Reserve another worker for recovery. Add presets for a transient failure, a permanently failing job, and a duplicate submission once the main scenario works.

## 2. Reliability contract

| Promise | Boundary |
| --- | --- |
| Atomic enqueue | Business rows and jobs commit or roll back together when written through the same PostgreSQL connection and transaction. |
| At-least-once processing | Eligible work can be attempted repeatedly while workers and recovery are available. Attempts are bounded. Success is never guaranteed. |
| One accepted completion per job | Only the current, unexpired owner can finish a running job. An older handler can still be executing. |
| Submission deduplication | Reusing a key within its scope returns the original ID for an identical request. A changed request produces a conflict. Protection lasts while the record is retained. |
| Dependency ordering | A child becomes eligible only after every parent has committed success. A terminal failure cancels unfinished descendants. |
| Observable transitions | State changes and their audit events commit together. The database is authoritative if the dashboard disconnects. |

**The critical failure window** occurs when a provider accepts an operation and the worker dies before saving success. A retry can repeat the operation. Pass a stable business key such as `invoice:order-42:v1` to a provider that supports deduplication. Keep it stable across attempts and replays. For a local effect, enforce uniqueness and commit the effect with the fenced completion. For an ambiguous external outcome without provider support, stop automatic retries and require reconciliation.

Demonstrate this separately with a fake provider that commits a receipt independently, keyed by operation ID. Crash immediately after the first receipt. Prove that two calls return the same receipt and only one effect exists.

## 3. Release boundaries

| Target | Deliverable | Cut first if time runs short |
| --- | --- | --- |
| Core CLI, 3–4 weeks | Installable queue, transaction-aware SDK, retries, leases, recovery, dead jobs, event history, replay and real crash test | All browser work |
| Workflows and report, 2–3 more weeks | Static DAGs, CLI fault controls, benchmarks and storage measurements | Additional workloads and charts |
| Optional browser demo, 1–2 more weeks | FastAPI, React inspector and isolated deployment | Keep the local CLI walkthrough if hosting or isolation is unavailable |

These estimates assume near-full-time solo development. Three weeks is the optimistic limit for the CLI. For part-time work, use the exit tests below to decide when to ship each release. Defer additional languages, scheduling and distributed tracing.

## 4. Architecture

```text
Business service ── Python SDK using caller's transaction ──┐
Inspector ── FastAPI ── same queue operations ──────────────┼── PostgreSQL 16
Worker processes ── claim, heartbeat, finish, reap ────────┘
       └── registered handlers ── fake delivery provider
```

Use Python 3.12, asyncpg, FastAPI, React, TypeScript, and Docker Compose. Keep SQL and transaction boundaries visible. PostgreSQL stores all durable state. The API and worker processes can restart independently.

The CLI order example and the later HTTP endpoint use the same SDK transaction.

```python
async with pool.acquire() as conn:
    async with conn.transaction():
        order_id = await create_order(conn, request)
        job_id = await queue.enqueue(
            conn,
            task="validate_order",
            payload={"order_id": str(order_id)},
            idempotency_key=f"validate:{order_id}",
        )
# Return HTTP 202 with both IDs only after commit.
```

The SDK never commits a caller-owned transaction. A standalone HTTP enqueue owns its own transaction. Give order creation its own unique client request key so retrying checkout cannot create a second order with a fresh job key.

### Repository

```text
src/engine/
  sdk.py                  # enqueue and submit_workflow
  cli.py                  # submit, inspect, follow events and replay
  store/                  # SQL and transaction helpers
  worker.py               # bounded concurrency and shutdown
  leases.py               # heartbeat and reaper
  transitions.py          # guarded state changes and events
  workflows.py            # validation and dependency resolution
apps/
  api/                    # FastAPI routes and inspector reads
  demo/                   # order flow, fake provider, fault controls
  inspector/              # React UI
migrations/
  001_jobs.sql            # jobs, constraints, claim and expiry indexes and unique replay source
  002_observability.sql   # job_events and workers
  003_workflows.sql       # workflows, job membership, edges
  004_demo.sql            # demo-only orders, receipts and sessions
tests/
  unit/  integration/  chaos/
bench/                    # fixtures, runner, raw output, report
docs/                     # guarantees, failure walkthrough, decisions
compose.yaml
pyproject.toml
```

Apply numbered migrations in order with a migration ledger. Test both a clean install and an upgrade from the queue-only schema. Keep demo tables out of the library installation.

## 5. Data model and lifecycle

Use UUIDs for jobs, workflows, and worker process identities. Generate a new worker ID on every boot. Store timestamps as `timestamptz`. Use database time for lease decisions.

| Relation | Important fields and constraints |
| --- | --- |
| `jobs` | ID, queue, task type, JSONB payload and result, status, priority, run time, attempts, max attempts, owner, lease expiry, idempotency key, request fingerprint, last error, creation, start, finish and update times, optional replay source |
| `job_events` | Event ID, job ID, attempt, worker ID, event type, timestamp, redacted detail. Index by job and event ID. |
| `workers` | Process ID, queues, last heartbeat and draining flag. This is display data. Job leases decide ownership. |
| `workflows` | ID, submission scope and key, request fingerprint, creation time and optional replay source. Derive status from member jobs initially. |
| `job_dependencies` | Workflow ID, child ID and parent ID. Unique child-parent pair, no self-edge. Composite foreign keys to workflow membership prevent cross-workflow edges. Index parent lookups. |

Require `0 <= attempts <= max_attempts` and a positive attempt limit. Running jobs require both owner and expiry. Every other state requires both to be null. Enforce unique node names within each workflow. Use a separate scoped unique key for workflow submissions. Fingerprint canonical request inputs before computing absolute scheduling times.

```sql
CREATE INDEX jobs_ready ON jobs (queue, priority DESC, run_at, id)
    WHERE status = 'queued';
CREATE INDEX jobs_expiring ON jobs (lease_expires_at, id)
    WHERE status = 'running';
CREATE UNIQUE INDEX jobs_submission ON jobs (queue, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
```

Keep queues scoped to the submitting application. Use `INSERT ... ON CONFLICT DO NOTHING RETURNING` targeting the submission key. Under Read Committed, follow a conflict with a separate lookup and fingerprint comparison. If concurrent retention removed the row, retry the insert and lookup with a bounded retry budget. Never silently overwrite the original payload.

**Caller-owned isolation.** The SDK inherits the transaction isolation level. Under Repeatable Read or Serializable, a competing insert can raise SQLSTATE `40001`. Propagate the error. The caller must roll back and [retry the complete transaction](https://www.postgresql.org/docs/16/mvcc-serialization-failure-handling.html), including business decisions and commit, with the same request key and bounded, jittered retries. Keep external effects outside that retry loop. Engine-owned transactions use Read Committed.

**First integration test for duplicates.** Use connections A and B plus an autocommit observer. Record both backend PIDs. A inserts an uncommitted job. B establishes its snapshot with a read, writes a business marker and attempts the same key. Before committing A, poll [pg_stat_activity](https://www.postgresql.org/docs/16/monitoring-stats.html#MONITORING-PG-STAT-ACTIVITY-VIEW) for B with `wait_event_type = 'Lock'` and confirm A appears in [pg_blocking_pids(B)](https://www.postgresql.org/docs/16/functions-info.html). Fail with diagnostics on timeout. A client barrier alone cannot prove a database lock wait. At Read Committed, B returns A’s ID. At Repeatable Read, assert `40001`, roll back B, verify its marker vanished, and retry the whole unit. Assert one job, one committed marker and the same ID. Repeat under Serializable, allowing a serialization error at commit.

```text
blocked ── all parents completed ──> queued ── claim ──> running
blocked ── ancestor died ──────────> cancelled
running ── accepted success ───────> completed
running ── retryable error/expiry ─> queued with a future run_at
running ── fatal/exhausted ────────> dead
```

### Replay and retention

**One direct replay per dead standalone job.** Add a nullable self-reference `replay_of_job_id` with a unique constraint and `ON DELETE RESTRICT` in migration 001. Lock the family root first, then the source, verify eligibility and look up any existing successor. Return that successor even if it has since finished. Otherwise insert a fresh job and its event atomically. Give it a fresh submission identity and preserve the business effect key. If the successor dies, replay that successor. Concurrent CLI or HTTP calls against the same source must yield one successor ID and one creation event.

For replay-safe workflows, resubmit the graph with a new submission key per intentional rerun. Generate the key once and reuse it across retries and double-clicks. Preserve effect keys and history.

**Retention default.** Keep active work indefinitely. Retain each standalone replay chain or workflow family, including keys, edges and events, for at least 30 days after its last member becomes terminal. Run hourly in small batches. Once purged, old submission keys can create new work and replaying a missing source returns 404. Keep provider receipts under a separate business retention policy. Public synthetic runs use a separate 24-hour retention window.

**Cleanup and replay share a lock.** Under Read Committed, resolve the original job or workflow ID and lock that root row with `FOR UPDATE` before replaying or pruning any member. If the root disappeared, skip cleanup or return 404 for replay. After acquiring the lock, use a **new SQL statement** to traverse the entire family again. A replay may have committed while cleanup waited. Skip deletion if any member is active, lacks a terminal timestamp or finished inside the retention window. Otherwise delete dependent records and then members from leaves to root in the same transaction. Use restrictive replay foreign keys for both jobs and workflows.

**Race tests.** Hold the root lock during replay, confirm cleanup is waiting, then commit the successor. Assert cleanup preserves the new job and its ancestors. Reverse the order and assert replay sees a missing source after cleanup commits. Test both sides of the 30-day boundary.

### Heartbeat cost and vacuum

Updating the indexed expiry of a running job prevents a [heap-only tuple update](https://www.postgresql.org/docs/16/storage-hot.html). At 1,000 active jobs and a 10-second interval, expect about 100 lease updates per second before other activity. Keep the expiry index initially and measure the write cost.

Keep [autovacuum](https://www.postgresql.org/docs/16/routine-vacuuming.html#AUTOVACUUM) enabled. Start with database defaults and record them. Track estimated dead tuples, last autovacuum, vacuum counts, and table and index sizes for jobs and events. If dead tuples keep accumulating across vacuum cycles, investigate long transactions and vacuum capacity, then test a lower per-table vacuum scale factor on the affected table. Recheck claim latency and storage growth under the same load.

## 6. Concurrency decisions

### Claim briefly, execute outside the transaction

```sql
WITH candidate AS (
    SELECT id FROM jobs
    WHERE queue = $1 AND status = 'queued'
      AND run_at <= statement_timestamp() AND attempts < max_attempts
    ORDER BY priority DESC, run_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
UPDATE jobs AS j
SET status = 'running', locked_by = $2, attempts = j.attempts + 1,
    lease_expires_at = clock_timestamp() + make_interval(secs => $3),
    started_at = clock_timestamp(), updated_at = clock_timestamp()
FROM candidate AS c
WHERE j.id = c.id
RETURNING j.*;
```

Insert the claim event in the same transaction. Commit before calling the handler. Claim only when a handler slot is available. Back off with jitter on empty polls. Priority is best effort because locked rows can be skipped. See [PostgreSQL locking clauses](https://www.postgresql.org/docs/16/sql-select.html#SQL-FOR-UPDATE-SHARE).

### Fence every owner mutation

Start with 30-second leases and 10-second heartbeats. For heartbeat, success, and failure, lock the job row first and apply this guard in a subsequent update.

```sql
WHERE id = $1 AND status = 'running'
  AND locked_by = $2 AND attempts = $3
  AND lease_expires_at > clock_timestamp()
```

Zero updated rows means ownership was lost. Stop heartbeats, cancel the handler where possible, and discard its result. Record a separate diagnostic for the inspector. Never emit a successful transition or unblock children from a rejected operation. Use [actual database time](https://www.postgresql.org/docs/16/functions-datetime.html#FUNCTIONS-DATETIME-CURRENT) so time spent waiting for a lock counts toward expiry.

Run the reaper periodically across workers. Find expired candidates in bounded batches, lock and recheck status, attempt and expiry, then apply the same retry policy as handler failure. Multiple reapers must compete safely. Increment attempts only on claim. For retryable failures use a random delay between zero and `min(300, 2 ** (attempts - 1))` seconds. Clear ownership on exit from running. Mark exhausted or permanent failures dead.

Reserve database capacity for heartbeats. Keep blocking work off the async event loop. Set handler deadlines so a hung handler cannot renew forever. On shutdown stop claiming, renew active leases during a bounded drain, then stop renewing unfinished work.

### Serialize workflow decisions per workflow

Two parents can finish concurrently and each see the other as unfinished. Without coordination, both may commit while their child stays blocked forever.

For small static graphs, use one workflow row as the coordination point. Use PostgreSQL [Read Committed](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-READ-COMMITTED) and a [consistent lock order](https://www.postgresql.org/docs/16/explicit-locking.html#LOCKING-DEADLOCKS).

1. Validate unique nodes, known handlers, edge endpoints, size limits and acyclicity before inserting the entire graph in one transaction. Queue roots and block all other nodes.
2. For completion, failure or expiry of a workflow job, lock the workflow row first, then the job. Reapers discover workflow candidates without holding a job lock while acquiring the workflow lock.
3. Recheck ownership or expiry. Apply the transition only if valid. In a **separate statement after acquiring the workflow lock**, queue blocked direct children with no incomplete parents. Write events only for rows actually changed.
4. On terminal failure, cancel blocked descendants recursively. Independent branches may finish. A workflow with a dead member is failed. It is complete only when all members have completed.
5. Commit the parent, child updates and events together. Claims and heartbeats touch only individual jobs and never acquire a workflow lock afterward.

This serializes brief decisions within a single graph. Handlers still run concurrently. Measure contention before considering dependency counters.

## 7. Inspector and public demo

Start with polling snapshots every second. Add Server-Sent Events as refresh notifications if time permits. Refetch snapshots after reconnect and periodically during normal operation. Store lifecycle events and errors, aggregate heartbeat counts, and keep payloads and credentials out of the event stream.

| Interface | Behavior |
| --- | --- |
| `POST /v1/jobs`, `POST /v1/workflows` | Private submission. Return 202 for new work, original ID on duplicate, 409 on key conflict. |
| `GET /v1/jobs/{id}`, `GET /v1/workflows/{id}` | Status, attempts, events, graph, and replay links |
| `POST /v1/jobs/{id}/replay` | Private. Return 202 on creation, 200 with the same successor on repeat, 409 for ineligible sources and 404 for missing sources. |
| `GET /v1/workers`, `GET /v1/stats` | Worker freshness, queue depth, oldest ready job, retries, expiries, and latency |
| `POST /demo/runs`, `POST /demo/runs/{id}/actions` | Create a preset run and apply an allowlisted action to its current demo attempt |

Expose only session-scoped demo routes publicly. Use a server-issued session, authorize each read and action, protect state changes against cross-site requests, and enforce quotas per session, IP, and globally. Start with one active run per session, a fixed graph, a 60-second timeout, and automatic cleanup. Reject arbitrary task names, URLs, commands, and worker IDs.

Run synthetic handlers in a separate demo environment with no production credentials or external effects. Simulate pause and crash by controlling a disposable attempt. Never expose process management or the Docker socket to the web API. Use actual process termination in local integration tests. If capacity is exhausted, serve a read-only example.

## 8. Build milestones and acceptance tests

Run concurrency tests against real PostgreSQL 16 with independent connections. Use synchronization barriers to force races and bounded waits to detect stalls. Save event timelines for failed tests.

| Milestone | Build | Exit test |
| --- | --- | --- |
| 1 | Migrations 001 and 002, SDK, worker and atomic claim | Rolling back an order leaves no job. Force a claim event insert to fail and verify the job stays queued with its original attempt count. Run the duplicate and rollback test at all three isolation levels. Eight workers finish 500 healthy jobs with exactly one claim and completion each. |
| 2 | Heartbeats, fencing, reaper, backoff and dead jobs | Kill a worker after claim. A replacement finishes. Pause a separate worker past expiry and reject its heartbeat, failure and completion both before and after reclaim. Two reapers produce one recovery transition. |
| 3 | CLI, replay, retention, fake provider and Compose | Crash after the provider commits. Observe two calls and one receipt. Exhaust retries, race two replays, verify one successor and test cleanup boundaries. A fresh checkout runs with `docker compose up --build`. |
| 4 | Static DAGs and workflow inspection | Force simultaneous parent completions repeatedly. The child queues exactly once. Reject cycles without partial inserts. Fail one branch and verify descendant cancellation. |
| 5 | CLI demo and report | Reproduce pause, recovery and stale rejection from the terminal. Publish commands, raw results and heartbeat costs. |
| 6 | Optional FastAPI, React and deployment | Refresh mid-run and recover the timeline. Two sessions cannot inspect or interrupt each other. Quotas, expiry, cleanup and read-only fallback work. Verify the hosted app can keep workers running. |

### Benchmark protocol

- **Scaling, 24 measured runs.** Use the claim index, an all-ready queue and a no-op handler. Cross 10,000 and 100,000 rows with 1, 4, 8 and 16 workers and three repeats. Use one handler slot per process. Record total connection budget, hardware, database settings and versions.
- **Index comparison, 6 measured runs.** Fix 20,000 rows, four workers and a no-op handler. Seed 8,000 completed jobs, 2,000 delayed high-priority jobs and 10,000 ready jobs. Compare only the claim index on and off, three repeats each. Stop when the ready set drains. Keep delayed jobs ineligible throughout.
- **Total, 30 measured queue runs.** Restore equivalent fresh fixtures, run `ANALYZE`, warm up separately and report medians and spread. Leave simulated I/O for a follow-up.
- **Separate heartbeat experiment.** Run two fixtures with 100 active jobs each. Add zero completed rows to the first and 100,000 to the second. Run `VACUUM (ANALYZE)` after seeding each fixture and record the effective autovacuum settings. Hold the active jobs for 10 minutes at a 10-second renewal interval. Expect roughly 6,000 renewals per fixture. Compare each with its own equal-duration idle baseline on an isolated database. Sample once per minute. Report successful renewals, changes in `n_tup_upd` and `n_tup_hot_upd`, estimated dead tuples, autovacuum activity, index growth and WAL bytes per renewal after subtracting baseline WAL. Compare each observed vacuum count with the threshold estimated from the table size and effective settings. The larger fixture may finish before the dead-tuple threshold is reached.
- Measure completed jobs per second, p50/p95 claim transaction duration, ready-to-claim wait per attempt, handler duration, and recovery time. Separate intentional retry delay from ready wait.
- Save query plans with `EXPLAIN (ANALYZE, BUFFERS)` on disposable fixtures. Report errors and unfinished jobs alongside throughput. Publish slower results too.

## 9. Definition of done

The CLI release is complete when a fresh checkout can submit, follow, recover and replay standalone work without a browser. For the workflow release, a reviewer can run one command, submit an order, interrupt a worker, and explain the outcome from the timeline. The test suite reproduces the same failure without the UI. The README includes a short walkthrough, state diagram, explicit guarantees and limits, benchmark methodology, measured results, and one engineering note about the simultaneous-parent race.

**First pull request** — include `001_jobs.sql` and `002_observability.sql`, the transaction-aware enqueue function and one worker. Write each claim and its `job_events` row in one transaction. Test order rollback, claim-event rollback, concurrent claiming and duplicate submission under Read Committed, Repeatable Read and Serializable.
