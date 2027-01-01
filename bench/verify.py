"""Validate the entire benchmark matrix before marking a release complete."""

from collections import Counter
from math import isfinite

from . import report


def validate(queue, heartbeat):
    for records in (queue, heartbeat):
        if not records or records[0]["kind"] != "settings":
            raise ValueError("Missing environment settings")
    expected = Counter()
    for repeat in range(1, 4):
        for indexed in (True, False):
            expected["index", 20000, 4, indexed, repeat] += 1
        for size in (10000, 100000):
            for workers in (1, 4, 8, 16):
                expected["scale", size, workers, True, repeat] += 1
    actual = Counter()
    for r in queue[1:]:
        key = r["kind"], r["total"], r["workers"], r["indexed"], r["repeat"]
        actual[key] += 1
        if r["unfinished"] or r["errors"] or not r["plan"]:
            raise ValueError(f"Incomplete fixture {key}")
        for metric in ("claim_ms", "handler_ms", "wait_ms"):
            p50, p95 = r[metric]
            if not (0 <= p50 <= p95 and isfinite(p95)):
                raise ValueError(f"Invalid {metric} for {key}")
        ready = 10000 if r["kind"] == "index" else r["total"]
        if not abs(r["jobs_s"] * r["duration"] - ready) < 0.01:
            raise ValueError(f"Invalid throughput for {key}")
    if actual != expected:
        raise ValueError(
            f"Queue runs saved: {actual.total()} of 30, check for missing or duplicate fixtures"
        )
    samples = Counter(
        (r["history"], r["active"], r["minute"], r["renewals"]) for r in heartbeat[1:]
    )
    required = Counter(
        (history, active, minute, 600 * minute if active else 0)
        for history in (0, 100000)
        for active in (True, False)
        for minute in range(11)
    )
    if samples != required:
        raise ValueError("Missing, duplicated or unsuccessful heartbeat samples")


if __name__ == "__main__":
    validate(report.load("queue"), report.load("heartbeat"))
    report.main()
    print("Verified 30 queue runs, 44 heartbeat samples and 12,000 renewals")
