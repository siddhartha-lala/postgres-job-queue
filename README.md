# PostgreSQL workflow engine

A small Python job queue for studying atomic submission and recovery. Python 3.12+, PostgreSQL 16. The Compose demo uses Python 3.14, synthetic data and a private Docker network. Do not expose the demo database.

## Open the Relay dashboard

From the project root, start the two demo workers, PostgreSQL and the browser inspector with Docker Compose. On Windows, the launcher automatically uses WSL if Docker is only installed there.

```powershell
.\scripts\dashboard.ps1 -Build
```

Open [Relay on localhost](http://127.0.0.1:8080). The first visit starts a synthetic order. While **Render PDF** is running, choose **Simulate fault**, then **Pause worker** and **Apply fault**. Watch the lease count down and the replacement attempt finish. Search the timeline for **Stale write rejected**. Select **Deliver invoice** and **Inspect** to see its receipt.

Use **New run** to try another scenario after the current run finishes. To stop the dashboard, run `.\scripts\dashboard.ps1 -Stop`. On Linux use `docker compose -f compose.dashboard.yaml up --build -d` and `docker compose -f compose.dashboard.yaml down`.

![Relay inspecting a running order with an active PDF lease](docs/inspector.png)

The dashboard uses a dedicated demo database. The CLI below runs separately. See [dashboard setup, limits and tests](docs/dashboard.md) for details.

## Run the CLI from PowerShell

Use Docker Compose with Linux containers. If Docker runs only inside WSL, prefix each docker command with `wsl.exe --`.

```powershell
docker compose up --build -d
$id = docker compose run --rm -T cli engine submit echo 42
docker compose run --rm -T cli engine show $id
docker compose run --rm -T test
docker compose run --rm -T cli bash scripts/order_demo.sh
.\scripts\recovery.ps1
docker compose down
```

Rebuild after edits. The named volume survives shutdown. The test runner creates and drops uniquely named databases on the same server. For native development, set ENGINE_TEST_URL to a dedicated PostgreSQL 16 admin database with CREATEDB privileges, then run `uv sync --locked` and `uv run pytest`. Use ENGINE_DATABASE_URL for the application and ENGINE_APP for an importable module exposing a Registry named registry. Run `engine migrate` before starting workers.

## Transactional submission

```python
from engine import Queue
from apps.demo.tasks import registry

queue = Queue(registry)
async with conn.transaction():
    await conn.execute("INSERT INTO orders(id) VALUES($1)", order_id)
    job_id = await queue.enqueue(
        conn, task="echo", payload={"order": order_id}, idempotency_key=str(order_id)
    )
```

Use your own orders table and an independent business request key. On SQLSTATE 40001, retry the entire transaction through commit with bounded jitter and the same keys. A changed request raises Conflict. JSON payloads and results are limited to 65,536 UTF-8 bytes each. Use string keys and JSON-native types. The enqueue call shares the caller's transaction. It never commits it.

[Design](postgres_workflow_engine_plan.md) · [Milestones](implementation-plan.md)

## Recovery and replay

The recovery script submits a synthetic PDF job, stops its owning demo worker with SIGKILL, verifies completion on attempt 2, then restarts the worker. It requires both workers to be running. See the [measured recovery times](docs/report.md).

```powershell
$id = docker compose run --rm -T cli engine submit permanent 42
docker compose run --rm -T cli engine follow $id
docker compose run --rm -T cli engine replay $id
docker compose run --rm -T cli engine cleanup
```

The permanent example always fails. Replaying the same dead job returns its single successor. A new submission key can create new work. Cleanup retains the whole replay family until all members have been terminal for at least 30 days. Removed keys become reusable.

Only one result can commit per job. Handlers may run multiple times or lose their lease before completing. Use async handlers and keep the event loop responsive. Return `Result(value, effect=callback)` for a short database-only effect on the completion connection. The callback must never commit, open a separate transaction or call a remote system. Its two-second deadline is cooperative. Keep logs private because exception tracebacks can contain sensitive data.

The fake provider deduplicates by business operation ID in an independent transaction. Killing a worker after that commit can produce two calls and one receipt. An actual provider must retain keys throughout the possible retry and replay window. Without that guarantee, use the defaults of one attempt and replay disabled, then manually reconcile uncertain outcomes. Demo receipts are independent of job cleanup.

## Static workflows

The [order demo](docs/order-demo.txt) intentionally suspends one PDF attempt before completion, with no transaction open. Another worker recovers the expired job. After the replacement commits, the demo releases the first attempt and checks that the database rejected its late result.

Try the [three-node graph](scripts/graph.json) with the CLI. Each edge names a parent followed by its child. Choose fresh keys to start new runs.

```powershell
$run = docker compose run --rm -T cli engine workflow submit scripts/graph.json --key example-1
docker compose run --rm -T cli engine workflow follow $run
docker compose run --rm -T cli engine workflow show $run
docker compose run --rm -T cli engine workflow rerun $run --key example-2
```

Use `await queue.submit_workflow(conn, nodes=nodes, edges=edges, idempotency_key=key)` in an application. Graphs can have up to 50 tasks and 200 edges. A task reads direct parent outputs from `ctx.parent_results`, keyed by node name. Retries use the task policy. A terminal failure cancels blocked descendants while independent branches can finish. An intentional rerun copies the original graph, requires all tasks to be replay-safe and uses a fresh submission key. Reuse that key when retrying the rerun request.

## Verification

- Run `docker compose run --rm -T test pytest -q` after rebuilding. Linux signal tests run in Docker. The explicit timing run and experiment commands are in the [report](docs/report.md).
- Run `uv build --wheel` and install the wheel in a clean environment with asyncpg. Run `python scripts/wheel_smoke.py` from that environment with ENGINE_TEST_URL set. The library migrations leave demo tables out.
- Only the demo app uses the optional worker configuration hook to simulate a pause. Use a separate database and registry for your own jobs. Host commands assume the working directory contains compose.yaml.
- This is a teaching project. Workers should be supervised. An unhandled database failure can exit a worker, and a spare or restarted worker must be running to recover the lease. Review contention, retention and the external provider's deduplication policy before adopting it.

The terminal also includes three standalone presets. Run `docker compose run --rm -T cli bash scripts/presets.sh duplicate` or replace `duplicate` with `transient` or `permanent`.

### Choosing a benchmark length

For a quick check, use `docker compose run --rm -T test python -m bench.run smoke`. It processes a small fixture and a mixed queue, skipping the 40-minute heartbeat study. For one pass through the ten queue configurations use `docker compose run --rm -T test python -m bench.run queue --repeats 1`. The full run uses three repeats. Use the commands in the [report](docs/report.md) to capture new data. They replace the corresponding local JSONL files. With both measurement scripts running, `python -m bench.progress --watch` updates the report once a minute using PostgreSQL table statistics.

If a run stops, use `bash scripts/resume.sh queue` or `bash scripts/resume.sh heartbeat` in WSL on the same machine with the same image. Run only one writer per file. Resume reads the existing JSONL settings and completed fixtures. It starts unfinished queue trials from fresh databases. A partial heartbeat series moves to `docs/raw/heartbeat.interrupted.jsonl` before its ten-minute interval starts again. Run `python -m bench.verify` to check completeness and regenerate the report.
