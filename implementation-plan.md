# PostgreSQL workflow engine implementation plan

**Final plan · Awaiting approval to begin Phase 1**

The [design document](./postgres_workflow_engine_plan.md) explains the reliability guarantees, failure scenarios and benchmark fixtures. This plan defines the build order and acceptance tests. Where the documents differ, use this plan for file locations, release scope and runtime settings. The SQL and commands below are proposed specifications. No implementation or test results are implied.

## Goal

Build a durable Python job queue on PostgreSQL for teams that already store business data there. A reviewer can watch a worker fail, watch another recover the job, and see why only one result was accepted. It ships as an installable package, a reproducible failure demo and a short report with real measurements.

## Scope

In:
- **Release 1, core CLI** (phases 1–3; 3–4 weeks): SDK, worker, leases, retries, recovery, dead jobs, events, replay, retention, fake provider.
- **Release 2, workflows and report** (phases 4–5; 2–3 weeks): static DAGs, fault controls, benchmarks.
- **Release 3, optional** (phase 6; 1–2 weeks): FastAPI, React inspector, isolated public demo.

Estimates assume near-full-time solo work. Allow 5–7 weeks through the report and 6–9 weeks including the optional browser demo. Advance when the exit tests pass. If time is tight, defer the extra demo presets and browser phase first.

**Execution model.** Handlers may run more than once. A job accepts at most one completion. External effects need their own durable deduplication or manual reconciliation. The CLI release must demonstrate these boundaries on its own.

Out (for now): replay of arbitrary Python programs, dynamic graphs, recurring schedules, cross-database transactions, other languages, tenant administration, distributed tracing, server-sent events, publishing to PyPI.

## Requirements

| ID | Requirement |
|---|---|
| R1 | Business rows, job and `enqueued` event commit or roll back together on the caller's connection. |
| R2 | Within retention, the same queue, key and request returns the same ID; a changed request raises a conflict. This holds at Read Committed, Repeatable Read and Serializable (the last two may need a whole-transaction retry). Payloads and results are at most 64 KiB. |
| R3 | In a fault-free run, 8 workers finish 500 jobs with exactly one claim and one completion each. A claim and its event commit together. |
| R4 | Only the current, unexpired owner can heartbeat, complete or fail a job. A rejected call changes no job and records why. |
| R5 | Expired jobs retry with full-jitter backoff up to `max_attempts`, then become dead. Competing reapers produce one transition. |
| R6 | Target a replacement claim within 12 s of a kill on an idle demo host with a healthy database and a spare worker. Report timing separately from correctness. |
| R7 | `PermanentError` makes a job dead at once. A handler past its deadline counts as a retryable failure. SIGTERM stops claiming and drains. |
| R8 | Only dead standalone jobs of replay-safe tasks can be replayed. Concurrent replays return one successor and write one creation event. |
| R9 | Job families are kept at least 30 days after the last member finishes. Nothing with an active member is deleted, including during a concurrent replay. |
| R10 | A local effect commits only with an accepted completion. The single-crash provider test produces two calls and one receipt. |
| R11 | Every state change commits with an event. Events hold no payloads or credentials. |
| R12 | On a fresh checkout, `docker compose up --build` works, and jobs can be submitted, followed, recovered and replayed without a browser. |
| R13 | A graph (unique names, known tasks, acyclic, at most 50 nodes and 200 edges) is inserted atomically. A blocked child is released once after all parents succeed. Retries follow the normal queue policy. A terminal failure cancels blocked descendants. |
| R14 | A child can read its parents' results. |
| R15 | A workflow rerun records its source and takes a new key. Repeating that key creates nothing new. |
| R16 | Pause, recovery and stale-write rejection reproduce from the terminal. Measurements are published with raw data and commands. |
| R17 | Web sessions cannot read or change each other's runs. Quotas, a 60 s run limit, 24 h cleanup and a read-only fallback apply. |
| R18 | A clean install and an upgrade from the queue-only schema both work. A library install creates no demo tables. |

## Technology and environment

| Area | Decision |
|---|---|
| Runtime | Python 3.12 minimum, 3.14 in Linux containers. Test both versions in CI. |
| Storage | PostgreSQL 16, asyncpg and parameterized SQL. Use numbered migrations and an advisory lock. |
| Tooling | uv, Hatchling, argparse, pytest and pytest-asyncio. Resolve compatible versions, commit the lockfile and record the database image digest in Phase 1. |
| Windows development | PowerShell runs Docker Compose. Run workers, Bash scripts and Unix signal tests in Linux containers. WSL2 is another option. |
| Package | Use `engine` as a working import and local CLI name. Defer public naming and availability checks until distribution is planned. |
| Optional web | FastAPI, Uvicorn, React, TypeScript and Vite. Resolve versions when Phase 6 begins. |

## Design decisions

1. A child reads direct parent outputs through `ctx.parent_results`, keyed by node name.
2. A handler may return `Result(value, effect=fn)`. Run the database-only callback on the completion connection after the guarded update succeeds and before commit. Use a two-second application deadline and database statement and lock timeouts. A callback failure rolls back the result, effect, event and child releases together. Handle a confirmed rollback through a fresh fenced failure transaction.
3. For effects without provider deduplication, enforce `max_attempts=1` and `replay_safe=False`. Reject overrides and workflow reruns that bypass this policy. Reconcile ambiguous outcomes manually before creating more work.
4. Workflow reruns identify the source with `replay_of`. Use a new submission key per intentional rerun and reuse it on retries.
5. Keep the claim candidate explicit with `AS MATERIALIZED`. Row locking and the update in one transaction establish exclusive claiming.
6. Package library SQL in `src/engine/migrations/`. Give demo tables their own ledger and migrations so receipts are available before workflow migration 003.

### Components

```text
business service ── SDK, in the caller's transaction ──> jobs + job_events
worker ── claim ──> handler ── fenced completion (+ local effect, + unblock children)
worker ── heartbeat (reserved connection), reaper, hourly cleanup
CLI ── the same operations, plus read queries
handler ── fake provider (own connection, commits on its own)
```

### Data model

| Table | Migration | Contents and constraints |
|---|---|---|
| `jobs` | 001 | `id, queue, task, payload, result, status, priority, run_at, attempts, max_attempts, locked_by, lease_expires_at, idempotency_key, fingerprint, last_error, replay_of_job_id, heartbeat_count, created_at, started_at, finished_at, updated_at`. All six statuses allowed from the start. Owner and lease are both set while running and both null otherwise. `finished_at` set only when completed, dead or cancelled. `0 <= attempts <= max_attempts`, `max_attempts > 0`. `replay_of_job_id` unique, `ON DELETE RESTRICT`. Use the ready, expiry and submission indexes in design §5. Generate job IDs and creation/update timestamps by default. Default attempts and heartbeat count to zero. |
| `job_events` | 002 | Identity `id`, `job_id` (restrict), `attempt`, `worker_id`, `event_type`, `at`, `detail`. Index `(job_id, id)`. |
| `workers` | 002 | New `id` each boot, `name` (hostname), `queues`, `last_heartbeat`, `draining`. Display only. |
| `workflows` | 003 | `id`, `scope` and `key` (unique together), `fingerprint`, `replay_of_workflow_id` (restrict), `created_at`. |
| `jobs` additions, `job_dependencies` | 003 | `workflow_id`, `node_name`; unique `(workflow_id, node_name)` and `(workflow_id, id)`. Edges have composite foreign keys, a unique pair, no self-edge and a parent index. |

Event types: `enqueued, claimed, completed, attempt_failed, lease_expired, retry_scheduled, dead, replayed, unblocked, cancelled, rejected, simulated_fault`.

### Key statements

These have not been run against a database yet; the phase 1 and 2 tests prove them.

Enqueue is one statement, so job and event stay atomic even with no open transaction:

```sql
WITH new_job AS (
    INSERT INTO jobs (queue, task, payload, status, priority, run_at,
                      max_attempts, idempotency_key, fingerprint)
    VALUES ($1, $2, $3::text::jsonb, 'queued', $4,
            clock_timestamp() + $5::interval, $6, $7, $8)
    ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL
        DO NOTHING
    RETURNING id
)
INSERT INTO job_events (job_id, event_type)
SELECT id, 'enqueued' FROM new_job
RETURNING job_id;
```

- The `WHERE` after the conflict target is needed to use the partial index.
- `::text::jsonb` stops a JSON codec on the caller's connection from encoding the payload twice.
- At Read Committed, no row back indicates a conflict. In a new statement, select by key, compare fingerprints, and retry the insert if the row has gone (3 tries at most).
- The SDK inherits the caller’s isolation. At Repeatable Read or Serializable, propagate SQLSTATE `40001` so the caller retries the entire business transaction through commit with bounded jitter and the same key.
- Fingerprint stable, sorted JSON of the submitted request with SHA-256. Use an omitted-value sentinel for optional arguments, encode delays as integer microseconds and exclude generated timestamps. Validate payload and result sizes using UTF-8 JSON bytes. Reject oversized payloads before insert and treat oversized results as permanent failures.

Claim inside an explicit transaction. Insert the claim event using the returned job ID and attempt on the same connection. Commit before starting the handler. Never hold the claim transaction open during execution.

```sql
WITH candidate AS MATERIALIZED (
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

Every owner write (heartbeat, completion, failure):

```text
BEGIN (read committed)
  For workflow transitions, lock the workflow first (heartbeat is job-only)
  SELECT ... FROM jobs WHERE id = $1 FOR UPDATE        -- may wait
  UPDATE jobs SET ...
   WHERE id = $1 AND status = 'running' AND locked_by = $2
     AND attempts = $3 AND lease_expires_at > clock_timestamp()
  0 rows: record rejection against the locked job, skip effects and transitions
  missing job after cleanup: return missing and log a redacted diagnostic
  accepted completion: apply local effect, release eligible children, write events
  accepted failure: apply retry or terminal policy and write events
COMMIT
```

- Engine-owned transactions set `isolation="read_committed"` explicitly.
- If the completion commit outcome is unknown, stop heartbeats for that attempt and do not retry the completion. Either it committed, or the lease expires and the job runs again.
- Heartbeat renewal never revives an expired attempt. Serialize renewals on the reserved connection and bound each wait. If heartbeats keep failing until the last confirmed lease would have expired, cancel the handler.

### Interfaces

```python
job_id = await queue.enqueue(
    conn,
    task=...,
    payload=...,
    idempotency_key=None,
    priority=0,
    delay=None,
    max_attempts=None,
)
workflow_id = await queue.submit_workflow(
    conn, nodes=..., edges=..., idempotency_key=..., replay_of=None
)  # phase 4


@registry.task("render_pdf", max_attempts=5, timeout=300, replay_safe=True)
async def render_pdf(ctx, payload):  # returns dict, None or Result(value, effect=fn)
    ...
```

- `ctx` carries `job_id`, `attempt`, `worker_id` and `parent_results`.
- `PermanentError` means dead. Other handler exceptions and missed deadlines follow the bounded retry policy. Treat shutdown and lost ownership separately.
- Version 1 takes `async def` handlers only. Blocking calls use `asyncio.to_thread`; a timed-out thread keeps running until it returns.
- Build external operation keys from business IDs in the payload, never from job ID or attempt.
- CLI: `engine migrate | worker | submit | show | follow | replay | cleanup`, then `engine workflow submit | show | follow | rerun` (`submit` reads nodes and edges from a JSON file). Settings: `ENGINE_DATABASE_URL` and `ENGINE_APP` (the module holding the task registry).
- `follow` re-reads all events for the job or workflow each second and prints the new ones. An `id > last_seen` cursor can skip events across a workflow's jobs, because transactions may commit out of ID order.

### Runtime defaults

| Setting | Default | Demo |
|---|---|---|
| Lease / heartbeat | 30 s / 10 s | 8 s / 2 s |
| Reaper interval (batch of 100) | 5 s | 1 s |
| Idle poll, with jitter | 50 ms to 1 s | same |
| Handler deadline | 5 min, set per task | per task |
| Shutdown drain | 30 s | 5 s |
| Handler slots per worker | 4 | 1, so a paused worker cannot claim its own retry |
| Connections per worker | pool of min(slots + 1, 5), plus 1 reserved for heartbeats | same |

Use full jitter from zero through `min(300, 2 ** (attempts - 1))` seconds. Increment attempts only on claim. Recheck status, attempt and expiry under lock before recovery. Clear ownership on every transition out of running. A terminal failure cancels only blocked descendants.

### Layout

```text
src/engine/   sdk.py registry.py cli.py worker.py leases.py transitions.py
              workflows.py retention.py store/ migrations/
apps/demo/    tasks.py provider.py faults.py migrations/
apps/api/     apps/inspector/                                (phase 6)
tests/        unit/ integration/ chaos/ support.py
bench/  docs/  scripts/  compose.yaml  Dockerfile  pyproject.toml
implementation-plan.md  postgres_workflow_engine_plan.md
```

## Phases

### Phase 1: a job goes from submit to completed, with atomic enqueue and claim

Covers: R1, R2, R3, R11, R18 (clean install). Keep this phase in four reviewable commits. Each should leave its tests runnable.

1. Package, Compose, database test harness and CI skeleton.
2. Both migrations and transactional enqueue, including duplicate and rollback tests.
3. Claim, event and guarded completion with concurrency and fault-injection tests.
4. CLI sample, packaged-wheel smoke test and documented Windows commands.

- [ ] `pyproject.toml`, `Dockerfile`, `compose.yaml` (db, migrate, worker, cli, test)
- [ ] `store/migrate.py` (ledger table, one transaction per file, advisory lock), `001_jobs.sql`, `002_observability.sql`
- [ ] `registry.py`, `sdk.py`: enqueue, fingerprint, size limit, conflict error
- [ ] `worker.py`, `transitions.py`: claim and fully guarded completion. Until phase 2, a failed handler makes the job dead
- [ ] `cli.py`: `migrate`, `worker`, `submit`, `show`; one sample task
- [ ] `tests/support.py`: a fresh database per test, cloned from a migrated template; `wait_until_blocked()` using `pg_stat_activity` and `pg_blocking_pids()`
- [ ] CI on Python 3.12 and 3.14 with a PostgreSQL service

Verify:
- `docker compose up --build -d`, submit the sample task, and `show` reports `completed`.
- Run `docker compose run --rm test` from PowerShell. Verify order rollback and the duplicate test in design §5 at all three isolation levels. Force a claim-event insert failure and assert the job stays queued with attempts unchanged. Run eight workers against 500 jobs and check one claim and one completion per job.
- Confirm B is waiting on A from an independent observer before committing A. Test conflicting fingerprints, payload and result boundaries, and retries through commit.
- Install a wheel in a clean environment. Apply migrations twice and verify no demo tables or repeated schema changes.

### Phase 2: a killed or paused worker cannot corrupt the outcome

Covers: R4, R5, R6, R7, R11

- [ ] `leases.py`: heartbeat on the reserved connection, reaper, SIGTERM drain
- [ ] `transitions.py`: failure, backoff (injectable random source), dead, `rejected` events, `before_completion`, `before_commit` and `before_heartbeat` hooks for tests and the demo
- [ ] Deadlines and `PermanentError`. Events and `last_error` store the exception class only, since messages can carry payload data; tracebacks go to worker logs
- [ ] `tests/chaos/`: workers as subprocesses, hit with SIGKILL and SIGSTOP/SIGCONT

Verify with `docker compose run --rm test`
- Kill a worker immediately after claim. Require eventual recovery and one accepted completion. Record kill-to-reclaim for ten runs with an idle replacement. Report the median, maximum and misses against the 12 s target.
- Verify full-jitter bounds, terminal exhaustion, permanent errors and handler deadlines. Block the event loop beyond expiry and verify stale writes fail even with the reserved connection.
- Heartbeat, failure and completion are rejected after expiry, both before and after reclaim.
- A completion that waits on a row lock until its lease expires is rejected.
- Two reapers produce one `lease_expired` event.
- SIGTERM stops new claims and lets the running job finish within the drain time.
- Delete the expiry condition from the guard, see tests fail, then restore it.

### Phase 3: release 1, standalone jobs run entirely from the terminal

Covers: R8, R9, R10, R12

- [ ] `follow`, `replay`, `cleanup` commands
- [ ] `transitions.py` local effects, callback deadline and rollback handling. For replay, lock the family root, then the source; verify a replay-safe dead standalone job, then return an existing successor or insert one and its event
- [ ] `retention.py`: lock the family root, re-read the family in a new statement, delete leaves first. Runs hourly, one worker at a time through an advisory lock
- [ ] `apps/demo/`: demo migrations (orders, receipts, provider calls, faults), a slow PDF stub, the fake provider, a crash-after-receipt fault
- [ ] Two workers in Compose (`worker-a`, `worker-b`); `scripts/recovery.ps1` submits a job, waits for its claim, maps the recorded worker name to the Compose service, kills that service with `docker compose kill` and follows the job. Keep Docker control on the host
- [ ] README: guarantees, limits, walkthrough

Verify:
- On a fresh clone, run `docker compose up --build -d` and then `./scripts/recovery.ps1`. The job ends `completed` on attempt 2. Verify the first worker stayed down through recovery.
- Tests: two provider calls give one receipt; a stale owner’s local effect is absent, a failing or timed-out effect rolls back all changes, two concurrent replays give one successor; cleanup and replay race in both orders; both sides of the 30-day boundary.
- Tag `v0.1`.

### Phase 4: static workflows

Covers: R13, R14, R15, R18

- [ ] `003_workflows.sql`; clean-install and upgrade-from-002 tests
- [ ] `workflows.py`: validation (topological sort), atomic insert, rerun (lock the family root; source must be finished; `replay_of` is part of the fingerprint)
- [ ] `transitions.py` and reaper: lock the workflow row before the job; unblock in a separate statement; cancel descendants recursively; load parent results
- [ ] `retention.py`: workflow families; CLI workflow commands

Verify with `docker compose run --rm test uv run pytest tests/integration/test_workflows.py`
- Hold one parent's completion just before commit. Start the other, wait until it is blocked or done, then release. The child queues once.
- Remove the workflow lock, see that test fail, then restore it.
- Check parent results by name. Reject oversized graphs, unknown tasks and cross-workflow edges. A cycle leaves no rows. A failed branch cancels its descendants. A rerun submitted twice creates one workflow.

### Phase 5: release 2, the failure demo and the report

Covers: R16

- [ ] `apps/demo/faults.py`, `scripts/order_demo.sh`: the five steps in design §1. Use the `before_completion` hook to pause the handler before opening its completion transaction and suspend renewals for that attempt without retaining any locks. After the replacement commits, release the handler first so its stale completion is rejected. Record a `simulated_fault` event
- [ ] Presets: transient failure, permanent failure, duplicate submission
- [ ] `bench/`: the 30 queue runs and the heartbeat experiment from design §8. The experiment takes about 40 minutes, and its task needs a deadline over 10 minutes
- [ ] `docs/report.md`: results, query plans, the simultaneous-parent note

Verify:
- `docker compose run --rm cli bash scripts/order_demo.sh` shows two PDF claims, one accepted completion, one receipt and the rejection reason.
- `docker compose run --rm test python -m bench.run` regenerates the raw data.
- Tag `v0.2`.

### Phase 6 (optional): browser demo

Covers: R17

- [ ] `apps/api/`: the routes in design §7. Private routes need a bearer token and are not mounted publicly. Demo routes are scoped to a session, with CSRF protection and quotas
- [ ] `apps/inspector/`: graph, countdown and timeline, from a snapshot every second
- [ ] Separate demo database, no production credentials, 24 h retention, read-only fallback

Verify:
- API tests show two sessions cannot read or act on each other, and quotas and expiry work.
- Refreshing mid-run restores the timeline.
- The chosen host keeps workers running for 24 h.

## Test execution

Use a Compose test service with a dedicated disposable PostgreSQL database, a readiness check and a command override. Default to `uv run pytest`. Run signal tests in Linux against worker subprocesses. Give the CLI service a command override for the Bash walkthrough. Neither container needs the Docker socket.

- Unit: fingerprint, backoff, graph validation.
- Integration: real PostgreSQL 16 with independent connections.
- Races: forced with `before_commit` and `wait_until_blocked()`, not with sleeps.
- Expiry: integration tests rewrite `lease_expires_at`; only chaos tests wait out real short leases.
- Each guard gets one mutation check: remove it and see a test fail.
- A failed test prints the job's events.

## Risks and unknowns

| Risk | How to reduce it |
|---|---|
| **Biggest:** a race test passes without forcing the race, so a guarantee is unproven | Build `wait_until_blocked()` in phase 1; run the mutation checks |
| Blocking code starves heartbeats | Async handlers, reserved connection, a chaos test with a blocking handler |
| After resume, the heartbeat may notice lost ownership and cancel the handler before it tries to complete | The demo orders the completion first; the SIGSTOP test accepts either rejection and checks nothing changed |
| Effect code holds locks, including the workflow lock from phase 4 | Keep effects short and database-only |
| Release 1 runs past 3–4 weeks | No browser work before phase 6; ship `v0.1` before starting workflows |
| Heartbeats bloat the table | Measured in phase 5 |

## Release checklist

- **v0.1** requires Phases 1–3. A clean Windows checkout can run the CLI recovery walkthrough. Save the real test output and timing data. Document the limits of provider deduplication.
- **v0.2** requires Phases 4–5. Publish a reproducible terminal walkthrough and the report in the repository. Include the 24 scaling runs, six index comparisons and both heartbeat fixtures with idle baselines. Distinguish measured results from targets.
- **Optional web release** requires Phase 6 isolation and quota tests. Use only synthetic data and a text stub for the PDF. Decide on public hosting separately.

**Next action after approval** — begin Phase 1, commit-sized step 1. The current deliverable is the plan only.
