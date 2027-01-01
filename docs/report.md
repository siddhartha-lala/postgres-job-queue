# PostgreSQL workflow engine measurements

Across 30 measured runs, the queue completed all **1,380,000 ready jobs** with zero reported worker errors. On this host, the median throughput for 100,000 ready jobs rose from 120.4 jobs/s with one worker to 1,101.5 jobs/s with 16 workers, a 9.1× increase. The median p95 claim time also rose, from 5.36 ms to 8.75 ms. These are no-op handler measurements. Real work, connection limits and database contention can change the tradeoff.

## Recovery after a worker crash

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
python -m bench.verify
```

[Queue data and EXPLAIN plans](raw/queue.jsonl) include a settings record followed by per-run measurements. Each process holds a single database connection and a single slot. Two more connections administer and observe the disposable database. The harness exercises the actual claim, event and completion SQL around a no-op coroutine. It omits heartbeat and reaper loops. The measured interval starts after all workers connect and ends after process exit and collection of timing samples. The ready wait uses the common release barrier as time zero. The claim and handler samples are paired p50 and p95 durations in milliseconds. Each trial has its own seeded and analyzed database. A separate 200-job trial warms the system before the series.

The mixed fixture holds 8,000 completed rows, 2,000 delayed high-priority rows and 10,000 ready rows. Only the partial ready index changes. Each plan is an actual claim with buffer statistics followed by rollback. The scaling fixture uses all-ready rows.

[Heartbeat samples](raw/heartbeat.jsonl) include the initial sample and ten minute-end samples per fixture. A synthetic harness holds 100 leases without a handler deadline or reaper. In active runs it renews them sequentially every ten seconds. Idle runs start with the same claims and let leases expire without recovery. WAL covers the entire dedicated PostgreSQL instance. Subtracting the matching idle delta reduces background noise. Vacuum thresholds are estimates based on the configured scale factor and threshold. Dead tuples are estimates and can be pruned before autovacuum runs.

## How to read these results

**Index tradeoff.** All three indexed plans used `jobs_ready` to find a candidate. All three plans without it scanned the table. In the mixed fixture, the median of the three p95 claim times fell from 13.04 ms to 7.97 ms. Median throughput rose from 267 to 353 jobs/s. The third unindexed trial actually processed 377 jobs/s against 353 with the index. Keep the index for more consistent claim latency on this workload. More trials on a controlled host would be needed to estimate a general throughput benefit.

**Lease maintenance.** The active fixtures performed the same 6,000 renewals, with zero heap-only tuple updates. The expiry index changes on every renewal. With 100,000 history rows, the estimated dead tuple count stayed below the approximate autovacuum threshold for the entire window. Monitor dead tuples and index growth through several vacuum cycles before tuning the scale factor. Ten minutes of observations cannot establish steady-state bloat.

**Interruption and reproducibility.** After 11 queue trials the measurement processes stopped. The remaining trials ran in fresh disposable databases on the same host with the same PostgreSQL image and queue implementation. The resumed series repeated the warm-up. The last active heartbeat interval restarted from minute zero on a fresh instance, and its matching idle baseline came from the earlier session. The [interrupted samples](raw/heartbeat.interrupted.jsonl) are excluded from all calculations. Treat the WAL comparison as approximate because the separate instances can differ in checkpoint timing. The 100,000-row active interval has a complete ten-minute observation window.

## Benchmark results

30 of 30 queue runs recorded. Each row shows medians across the recorded repeats. Error and unfinished counts are totals. The range is the lowest and highest throughput observed.

| Fixture | Rows | Workers | Ready index | Runs | Jobs/s | Range | Claim p50 / p95 ms | Wait p95 s | Errors | Unfinished |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| index | 20,000 | 4 | no | 3 | 266.5 | 211.3–377.0 | 8.16 / 13.04 | 35.86 | 0 | 0 |
| index | 20,000 | 4 | yes | 3 | 353.4 | 301.5–394.2 | 6.02 / 7.97 | 27.32 | 0 | 0 |
| scale | 10,000 | 1 | yes | 3 | 125.2 | 113.4–152.9 | 3.46 / 4.62 | 75.48 | 0 | 0 |
| scale | 10,000 | 4 | yes | 3 | 322.4 | 192.5–499.9 | 6.14 / 6.86 | 29.39 | 0 | 0 |
| scale | 10,000 | 8 | yes | 3 | 612.7 | 232.7–865.0 | 6.41 / 7.23 | 15.35 | 0 | 0 |
| scale | 10,000 | 16 | yes | 3 | 1060.5 | 446.4–1215.0 | 7.16 / 8.63 | 8.77 | 0 | 0 |
| scale | 100,000 | 1 | yes | 3 | 120.4 | 91.0–152.9 | 4.02 / 5.36 | 788.31 | 0 | 0 |
| scale | 100,000 | 4 | yes | 3 | 319.2 | 297.8–323.1 | 6.21 / 7.04 | 297.30 | 0 | 0 |
| scale | 100,000 | 8 | yes | 3 | 602.6 | 522.7–643.3 | 6.54 / 7.55 | 157.60 | 0 | 0 |
| scale | 100,000 | 16 | yes | 3 | 1101.5 | 864.2–1179.5 | 6.98 / 8.75 | 85.99 | 0 | 0 |

### Heartbeats with 0 history rows

6,000 renewals produced 6,000 updates and 0 HOT updates. Estimated dead tuples peaked at 619 across the minute samples. Autovacuum ran 9 times, compared with 1 during the idle run. The approximate trigger was 70 dead tuples. Heap and index sizes changed by 8,192 and 90,112 bytes respectively. Baseline-adjusted WAL was 632.7 bytes per renewal.

### Heartbeats with 100,000 history rows

6,000 renewals produced 6,000 updates and 0 HOT updates. Estimated dead tuples peaked at 6,100 across the minute samples. Autovacuum ran 0 times, compared with 0 during the idle run. The approximate trigger was 20,070 dead tuples. Heap and index sizes changed by 163,840 and 262,144 bytes respectively. Baseline-adjusted WAL was 1,155.8 bytes per renewal.
