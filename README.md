# PostgreSQL workflow engine

A small Python job queue for studying atomic submission and recovery. Python 3.12+, PostgreSQL 16. The Compose demo uses Python 3.14, synthetic data and a private Docker network. Do not expose the demo database.

## Run from PowerShell

Use Docker Compose with Linux containers. If Docker runs only inside WSL, prefix each docker command with `wsl.exe --`.

```powershell
docker compose up --build -d
$id = docker compose run --rm -T cli engine submit echo 42
docker compose run --rm -T cli engine show $id
docker compose run --rm -T test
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
