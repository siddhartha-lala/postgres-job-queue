# PostgreSQL Workflow Engine

A Python job queue and workflow engine backed by PostgreSQL. Schedule work in the same transaction as your application data, run dependent jobs in parallel, and recover unfinished work when a worker stops responding.

**Relay**, the included React dashboard, lets you pause a job and watch another attempt take over. The event timeline shows why the original worker can no longer save its result.

[Quick start](#quick-start) · [How recovery works](#how-recovery-works) · [Python example](#python-example) · [CLI](#cli) · [Benchmarks](#benchmarks) · [Dashboard guide](docs/dashboard.md)

![Relay shows a running PDF job, its remaining lease, and the invoice waiting for both parent jobs](docs/inspector.png)

## Quick start

Install Docker with Compose and Linux container support. Run the command for your platform from the repository root. Docker starts PostgreSQL 16, two Python workers, and a FastAPI server that serves the React dashboard.

**Windows PowerShell** (also supports Docker inside WSL)

```powershell
.\scripts\dashboard.ps1 -Build
```

**Linux or WSL**

```sh
docker compose -f compose.dashboard.yaml up -d --build --wait
```

Open **[Relay at 127.0.0.1:8080](http://127.0.0.1:8080)**. Your first visit starts a synthetic order. Validation releases two jobs in parallel. Invoice delivery waits for both the PDF and the tax calculation. The demo sends no email and makes no purchases.

### Watch a worker lose its lease

1. While **Render PDF** is running, choose **Simulate fault → Pause worker → Apply fault**. If the order has finished, select **New run**.
2. Watch **Lease remaining** count down. Once the lease expires, the engine schedules another attempt.
3. Search the event timeline for **Stale write rejected**. The original attempt returned late, after its replacement had finished.
4. Select **Deliver invoice → Inspect** to see the receipt.

Try **Transient failure** to see a retry or **Permanent failure** to see invoice delivery cancelled. The [dashboard guide](docs/dashboard.md) covers other scenarios, port configuration, and demo limits.

To stop the dashboard, run `.\scripts\dashboard.ps1 -Stop` on Windows or `docker compose -f compose.dashboard.yaml down` on Linux. The database volume persists. Keep the demo on localhost.

## How recovery works

A **lease** gives a worker temporary ownership of a job. A heartbeat extends that lease while the handler runs. In the dashboard, the lease lasts eight seconds and workers renew it every two seconds.

| Situation | Engine behavior |
| --- | --- |
| The application rolls back a transaction | Jobs submitted in that transaction roll back with it. |
| A client repeats a submission | The same key and request return the existing ID while retained. Changing the request raises `Conflict`. |
| A worker stops renewing | A background process finds expired leases and schedules retries when attempts remain. |
| A late worker reports success | PostgreSQL checks the owner, attempt number, and lease expiry before accepting the result. |
| Two parents finish together | The engine serializes updates to the workflow so the child becomes ready once, after both parents commit. |
| A job fails permanently | Blocked descendants are cancelled. Independent branches can still finish. |

**A handler can run more than once.** Only one successful result can commit per job. An external service might accept a request just before the worker crashes. Use a stable business operation ID for external calls and ensure the provider retains it throughout the retry and replay window. Otherwise, keep the defaults of one attempt and replay disabled, and reconcile uncertain outcomes manually.

For a short database write that must commit with the result, return `Result(value, effect=callback)`. Use the supplied connection without committing, opening another transaction, or calling a remote service. The two-second timeout is cooperative, so keep the event loop responsive.

## Python example

This example uses the repository's demo registry, an open `asyncpg` connection, and an application-owned `orders` table. Both writes commit together.

```python
from apps.demo.tasks import registry
from engine import Queue

queue = Queue(registry)


async def create_order(conn, order_id: int):
    async with conn.transaction():
        await conn.execute("INSERT INTO orders(id) VALUES($1)", order_id)
        return await queue.enqueue(
            conn,
            task="echo",
            payload={"order": order_id},
            idempotency_key=f"order:{order_id}",
        )
```

- Protect the business write with its own request key. Queue deduplication only covers job submission.
- On SQLSTATE `40001`, retry the **entire transaction**, including commit, with the same keys and bounded backoff with jitter.
- Use JSON-native values with string keys. Payloads and results are each limited to 65,536 UTF-8 bytes.

For a static directed acyclic graph (DAG), use `queue.submit_workflow(conn, nodes=nodes, edges=edges, idempotency_key=key)`. Graphs support up to 50 tasks and 200 edges. Handlers read direct parent outputs from `ctx.parent_results` by node name.

Workflow submission joins an open transaction without creating a savepoint. At Read Committed, it retries the lookup and insert if cleanup removes a conflicting workflow during submission.

## CLI

The CLI demo uses **a separate database**. Jobs submitted here will not appear in Relay. These examples use PowerShell. If Docker runs only in WSL, prefix Docker commands with `wsl.exe --`.

```powershell
docker compose up --build -d
$id = docker compose run --rm -T cli engine submit echo 42
docker compose run --rm -T cli engine follow $id
docker compose run --rm -T cli engine show $id
```

The completed job should have a result of `42`. Leave this stack running for the following examples and tests. Run `docker compose down` when finished.

### Run a workflow

In the [sample graph](scripts/graph.json), jobs `a` and `b` can run together. Job `c` waits for both.

```powershell
$run = docker compose run --rm -T cli engine workflow submit scripts/graph.json --key example-1
docker compose run --rm -T cli engine workflow follow $run
docker compose run --rm -T cli engine workflow show $run
docker compose run --rm -T cli engine workflow rerun $run --key example-2
```

An intentional rerun copies the finished graph and requires every task to be replay-safe. Use a fresh key for each new run and reuse that key when retrying the same request.

### Replay a failed job

```powershell
$id = docker compose run --rm -T cli engine submit permanent 42
docker compose run --rm -T cli engine follow $id
docker compose run --rm -T cli engine replay $id
```

The `permanent` task always fails, including on replay. Replaying the same eligible dead job returns its single successor. Core cleanup retains a replay family until every member has been terminal for at least 30 days. Deleted keys become reusable. Relay has its own 24-hour demo retention policy.

### Test a real process crash

With both CLI workers running, execute `.\scripts\recovery.ps1`. It kills the worker processing a PDF job, verifies completion on attempt two, and restarts the worker. The dashboard's crash control simulates abandonment of a single attempt and leaves the process running.

For a terminal walkthrough, run `docker compose run --rm -T cli bash scripts/order_demo.sh` or read the [recorded output](docs/order-demo.txt). Standalone presets are available through `docker compose run --rm -T cli bash scripts/presets.sh duplicate`. Replace `duplicate` with `transient` or `permanent` to change scenarios.

## Benchmarks

The [engineering report](docs/report.md) records 30 queue trials on one Windows/WSL Docker host. All 1,380,000 ready jobs completed with zero reported worker errors. The throughput tests used no-op handlers.

| Measurement | Recorded result |
| --- | ---: |
| Median throughput, 100,000 ready jobs, 1 worker | 120.4 jobs/s |
| Median throughput, 100,000 ready jobs, 16 workers | 1,101.5 jobs/s |
| Median time to observe attempt two after a process kill, 10 trials | 9.16 s |
| Slowest recovery in those trials | 9.44 s |

The higher throughput came with higher claim latency. Median p95 claim time rose from 5.36 ms to 8.75 ms. Handler cost, database load, and connection limits will affect other deployments.

<details>
<summary>Reproduce or resume measurements</summary>

Run a short check with `docker compose run --rm -T test python -m bench.run smoke`. For one pass over ten queue configurations, run `docker compose run --rm -T test python -m bench.run queue --repeats 1`.

The [full protocol](docs/report.md) uses three repeats and a separate heartbeat study. Measurement scripts replace the corresponding local JSONL files. Use `python -m bench.progress --watch` to monitor progress.

To resume in WSL with the same host and image, run `bash scripts/resume.sh queue` or `bash scripts/resume.sh heartbeat`. Use one writer per file. Unfinished queue trials restart with fresh databases. Partial heartbeat data moves to `docs/raw/heartbeat.interrupted.jsonl` before the interval restarts. Run `python -m bench.verify` to check completeness and regenerate the report.

</details>

## Development and testing

The engine uses Python 3.12+, asyncpg, and PostgreSQL 16. The Compose demo uses Python 3.14.

| Task | Command or guide |
| --- | --- |
| Run the core suite, including Linux process tests | `docker compose run --rm -T test pytest -q` after rebuilding the CLI stack |
| Run the web and engine tests locally | Set `ENGINE_TEST_URL` and run `uv run --locked --extra web pytest -q` |
| Build and check the React inspector | Follow the [browser test instructions](docs/dashboard.md#verification) with Relay running |
| Verify the Python package | Run `uv build --wheel`, install the wheel with asyncpg in a clean environment, then run `python scripts/wheel_smoke.py` with `ENGINE_TEST_URL` set |

Use a disposable PostgreSQL server for tests. The test role needs `CREATEDB` because the suite creates and drops isolated databases. The ten-kill timing experiment is opt-in.

For a separate application, run `uv sync --locked`, set `ENGINE_DATABASE_URL` to your application database and `ENGINE_APP` to a module exposing a `Registry` named `registry`. Run `uv run engine migrate` before `uv run engine worker`. Keep logs private because tracebacks may include application data.

**Operational limits.** This is a teaching project. Workers reconnect after transient heartbeat connection loss and retry transient claim and maintenance errors with bounded backoff. Supervise workers and keep a spare available to recover expired jobs if a worker exits. Review contention, retention, and external deduplication before using real workloads.

[Engine source](src/engine/) · [Inspector source](apps/inspector/) · [Private operator API](docs/dashboard.md#private-operator-api) · [Design](postgres_workflow_engine_plan.md) · [Implementation plan](implementation-plan.md)
