# Recovery measurements

Ten Linux subprocess trials on the local Windows / WSL Docker host used Python 3.14, PostgreSQL 16 and two single-slot workers. The first worker claimed a slow job. After the spare registered, the test sent SIGKILL and measured time until a 25 ms polling loop observed attempt 2. The lease was 8 s with 2 s renewals, a 1 s reaper interval and up to 1 s of first-retry jitter. Tests used disposable databases. These are observations on this host, without an intentional background load.

[Raw trial times](reclaim.csv) give a median of **9.16 s**, maximum of **9.44 s**, and **0/10** over 12 s. Every trial separately asserted that only attempt 2 completed and exactly one completion was recorded. Recovery time depends on the remaining lease, database availability, reaper and worker polling, and backoff. The target is specific to this demo.

```sh
docker compose up --build -d
docker compose run --rm -T -e ENGINE_TIMING=1 test pytest -s -q tests/chaos/test_process.py::test_timing
```

For a negative control I removed the lease expiry predicate from the in-memory SQL guard. The lock-wait test failed because the expired completion succeeded. The intact guard rejects the same write.
