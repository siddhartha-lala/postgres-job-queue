# Relay workflow inspector

Relay runs two single-slot Python workers, a PostgreSQL 16 database and a FastAPI server that serves a compiled React interface. The dashboard has a separate Compose project, volume, task registry and database. It shows synthetic orders created in the current browser session. The CLI queue and private operator API are separate.

## Launch and stop

From the repository root on Windows, run the following command with Docker Desktop in Linux container mode or Docker Compose in WSL.

```powershell
.\scripts\dashboard.ps1 -Build
```

Open [the local inspector](http://127.0.0.1:8080). Use the same origin and browser profile to recover the same session. After the first build, use `.\scripts\dashboard.ps1` to start and `.\scripts\dashboard.ps1 -Stop` to stop. The named volume persists. With WSL-only Docker, the launcher starts a hidden `docker wait` process to keep WSL available until the web container stops.

If another application uses port 8080, set `$env:RELAY_PORT = '8081'` before starting and use port 8081 in the URL. To disable new runs and actions, set `$env:RELAY_READ_ONLY = '1'` and run the launcher again. Remove that environment variable and restart to enable controls.

On Linux, use these commands instead.

```sh
docker compose -f compose.dashboard.yaml up -d --build --wait
docker compose -f compose.dashboard.yaml ps
docker compose -f compose.dashboard.yaml down
```

## Try the workflow

The first visit starts an order. Validation releases the PDF and tax jobs. Invoice delivery needs both results. The PDF is a text stub and the receipt is a local database write. No email or external purchase occurs.

| Action | Evidence to inspect |
|---|---|
| Select a job | The owner, attempt count, heartbeat count and remaining lease appear in Job details. Inspect shows the job record and any result. |
| Pause worker | The first PDF attempt stops renewing. After expiry and recovery its late completion is rejected. Search for “Stale write rejected”. |
| Simulate crash | Only this attempt is abandoned. The reaper schedules a retry after its lease expires. The worker process remains available. |
| Transient failure | The PDF job retries with backoff. The second attempt should succeed. |
| Permanent failure | The PDF job fails and the dependent invoice is cancelled. |
| Filter events | Select a job, search by text and download the matching events as JSON. Click a row to inspect details. |
| Run history | Open a previous run and refresh the page. Its URL identifies the run, and the session cookie determines access. |

The first PDF attempt runs for about 30 seconds under normal conditions. Workers renew their eight-second leases every two seconds. Browser snapshots refresh once per second while visible. The lease bar counts down between snapshots. Worker liveness and job ownership are distinct. A worker can be online while a simulated pause suppresses its job renewals.

[Phone layout](inspector-mobile.png) · [Dark theme](inspector-dark.png) · [Recovery timeline](inspector-recovery.png)

## Demo boundaries

The server accepts a fixed graph and allowlisted scenarios. Actions target the current session's first active PDF attempt. Requests use an HTTP-only, same-site cookie and a session-specific CSRF header. Demo routes do not expose shell commands or access to the Docker socket.

- One active run per session, with two concurrent runs across the demo.
- At most 20 starts per session, 60 per client address and 200 total per rolling hour. Clients can share an address behind Docker networking.
- A maintenance loop checks once per second for runs past 60 seconds. It cancels unfinished jobs, records events and clears ownership. It removes demo data older than 24 hours. Checks resume on startup.
- When full, the inspector can show a labelled, read-only example. Its sample events are excluded from live runs.

The Compose port binds to loopback. This is a local demo. Public hosting and a 24-hour hosted uptime check have not been performed.

## Private operator API

`apps.api.private:app` is a separate ASGI application. It is absent from the dashboard routes. For a trusted local service, install `uv sync --locked --extra web`, configure `ENGINE_DATABASE_URL`, `ENGINE_APP` and a private `ENGINE_API_TOKEN` in the server environment, and migrate that database first. Run `uv run --extra web uvicorn apps.api.private:app --host 127.0.0.1 --port 8081`. Keep the bearer token out of the React bundle.

The API supports submitting jobs and workflows, fetching individual job or workflow details, replaying eligible jobs, listing workers and reading aggregate stats. Requests use a bearer token. The public demo server does not require it.

## Verification

For an isolated test PostgreSQL 16 server, set `ENGINE_TEST_URL` to a disposable database administrator connection and run `uv run --locked --extra web pytest -q`. The suite creates and drops databases. The ten-kill timing experiment remains opt-in.

With the dashboard running, Node 24 and Chrome installed, run these commands in `apps/inspector`.

```sh
npm ci
npm run build
npm run check
```

The browser check uses live synthetic runs, captures screenshots under `test-results/`, and checks for page overflow at desktop, tablet and phone widths. It exercises reload, recovery, stale-write rejection, filtering, download, receipts, retry and cancellation. It runs automated accessibility checks in both themes. These checks do not establish full accessibility conformance. Set `RELAY_URL` for a custom local port or `CHANNEL=msedge` to use Edge.
