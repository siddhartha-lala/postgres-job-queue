# Recovery measurements

Ten Linux subprocess trials on the local Windows / WSL Docker host used Python 3.14, PostgreSQL 16 and two single-slot workers. The first worker claimed a slow job. After the spare registered, the test sent SIGKILL and measured time until a 25 ms polling loop observed attempt 2. The lease was 8 s with 2 s renewals, a 1 s reaper interval and up to 1 s of first-retry jitter. Tests used disposable databases. These are observations on this host, without an intentional background load.

[Raw trial times](reclaim.csv) give a median of **9.16 s**, maximum of **9.44 s**, and **0/10** over 12 s. Every trial separately asserted that only attempt 2 completed and exactly one completion was recorded. Recovery time depends on the remaining lease, database availability, reaper and worker polling, and backoff. The target is specific to this demo.

```sh
docker compose up --build -d
docker compose run --rm -T -e ENGINE_TIMING=1 test pytest -s -q tests/chaos/test_process.py::test_timing
```

For a negative control I removed the lease expiry predicate from the in-memory SQL guard. The lock-wait test failed because the expired completion succeeded. The intact guard rejects the same write.

## Simultaneous parents

The two-parent integration test holds the first parent's completion just before commit, after that transaction has observed an unfinished sibling. A second connection then completes the other parent. The test waits for the second connection to block in PostgreSQL or finish before releasing the first. With the workflow row lock in place, the second completion sees the first parent's commit in a fresh Read Committed statement and emits one unblock event. With the lock replaced temporarily by a no-op, both checks observed an incomplete sibling and the child received zero unblock events. This is the cost of the simple approach for small graphs. Decisions serialize per workflow while handlers execute concurrently.

The [recorded demo](order-demo.txt) shows the old PDF completion being rejected once a different worker has finished the job. A late attempt cannot run a local effect or release another child.

## Measurement protocol

Run these from a Linux shell or WSL at the repository root. Each script creates an isolated Compose project, captures JSON Lines on the host and tears down its own database. Rebuild the image first. The two measurements used separate PostgreSQL instances concurrently on the same WSL host. They share CPU and storage, so treat the numbers as host-specific. Local build and test work overlapped the first set of 10,000-row trials. Compare all three repeats before drawing conclusions about scaling. [Test output](release-tests.txt) covers the final Windows and Linux suites.

```sh
docker compose build migrate
bash scripts/measure.sh queue
bash scripts/measure.sh heartbeat
python -m bench.report
```

[Queue data and EXPLAIN plans](raw/queue.jsonl) include a settings record followed by per-run measurements. Each process holds a single database connection and a single slot. Two more connections administer and observe the disposable database. The harness exercises the actual claim, event and completion SQL around a no-op coroutine. It omits heartbeat and reaper loops. The measured interval starts after all workers connect and ends after process exit and collection of timing samples. The ready wait uses the common release barrier as time zero. The claim and handler samples are paired p50 and p95 durations in milliseconds. Each trial has its own seeded and analyzed database. A separate 200-job trial warms the system before the series.

The mixed fixture holds 8,000 completed rows, 2,000 delayed high-priority rows and 10,000 ready rows. Only the partial ready index changes. Each plan is an actual claim with buffer statistics followed by rollback. The scaling fixture uses all-ready rows.

[Heartbeat samples](raw/heartbeat.jsonl) include the initial sample and ten minute-end samples per fixture. A synthetic harness holds 100 leases without a handler deadline or reaper. In active runs it renews them sequentially every ten seconds. Idle runs start with the same claims and let leases expire without recovery. WAL covers the entire dedicated PostgreSQL instance. Subtracting the matching idle delta reduces background noise. Vacuum thresholds are estimates based on the configured scale factor and threshold. Dead tuples are estimates and can be pruned before autovacuum runs.

## Benchmark results

6 of 30 queue runs recorded. Each row shows medians across the recorded repeats. Error and unfinished counts are totals. The range is the lowest and highest throughput observed.

| Fixture | Rows | Workers | Ready index | Runs | Jobs/s | Range | Claim p50 / p95 ms | Wait p95 s | Errors | Unfinished |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| index | 20,000 | 4 | no | 1 | 211.3 | 211.3–211.3 | 9.77 / 21.33 | 45.56 | 0 | 0 |
| index | 20,000 | 4 | yes | 1 | 394.2 | 394.2–394.2 | 4.19 / 8.11 | 24.07 | 0 | 0 |
| scale | 10,000 | 1 | yes | 1 | 113.4 | 113.4–113.4 | 3.46 / 8.19 | 84.88 | 0 | 0 |
| scale | 10,000 | 4 | yes | 1 | 192.5 | 192.5–192.5 | 6.84 / 26.10 | 45.76 | 0 | 0 |
| scale | 10,000 | 8 | yes | 1 | 232.7 | 232.7–232.7 | 11.90 / 38.65 | 38.89 | 0 | 0 |
| scale | 10,000 | 16 | yes | 1 | 446.4 | 446.4–446.4 | 14.55 / 32.74 | 20.52 | 0 | 0 |

Heartbeat measurements with 0 history rows are incomplete.

Heartbeat measurements with 100,000 history rows are incomplete.
