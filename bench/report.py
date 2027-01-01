"""Summarize recorded runs without inventing missing measurements."""

import json
from collections import defaultdict
from pathlib import Path
from statistics import median

DOCS = Path(__file__).resolve().parents[1] / "docs"
MARK = "## Benchmark results"


def load(name):
    path = DOCS / "raw" / f"{name}.jsonl"
    return [
        json.loads(s)
        for s in path.read_text(encoding="utf-8").splitlines()
        if s.strip()
    ]


def table(queue, heartbeat):
    groups = defaultdict(list)
    trials = [r for r in queue if r["kind"] in ("index", "scale")]
    for r in trials:
        groups[r["kind"], r["total"], r["workers"], r["indexed"]].append(r)
    yield MARK
    yield ""
    yield f"{len(trials)} of 30 queue runs recorded. Each row shows medians across the recorded repeats. Error and unfinished counts are totals. The range is the lowest and highest throughput observed."
    yield ""
    yield "| Fixture | Rows | Workers | Ready index | Runs | Jobs/s | Range | Claim p50 / p95 ms | Wait p95 s | Errors | Unfinished |"
    yield "|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|"
    for (kind, size, n, indexed), rows in sorted(groups.items()):
        rates = [r["jobs_s"] for r in rows]
        errors = sum(r["errors"] for r in rows)
        unfinished = sum(r["unfinished"] for r in rows)
        claim = " / ".join(
            f"{median(r['claim_ms'][i] for r in rows):.2f}" for i in (0, 1)
        )
        wait = median(r["wait_ms"][1] for r in rows) / 1000
        yield (
            f"| {kind} | {size:,} | {n} | {'yes' if indexed else 'no'} | {len(rows)} | "
            f"{median(rates):.1f} | {min(rates):.1f}–{max(rates):.1f} | {claim} | {wait:.2f} | {errors} | {unfinished} |"
        )
    yield ""
    sets = defaultdict(list)
    for r in heartbeat:
        if r["kind"] == "heartbeat":
            sets[r["history"], r["active"]].append(r)
    for history in [0, 100000]:
        baseline = sets[history, False]
        active = sets[history, True]
        if any(
            [r["minute"] for r in rows] != list(range(11))
            for rows in (baseline, active)
        ):
            yield f"Heartbeat measurements with {history:,} history rows are incomplete."
            yield ""
            continue

        def delta(key, rows=active):
            return rows[-1][key] - rows[0][key]

        count = delta("renewals")
        wal = (delta("wal") - delta("wal", baseline)) / count
        yield f"### Heartbeats with {history:,} history rows"
        yield ""
        yield (
            f"{count:,} renewals produced {delta('n_tup_upd'):,} updates and "
            f"{delta('n_tup_hot_upd'):,} HOT updates. Estimated dead tuples peaked at "
            f"{max(r['n_dead_tup'] for r in active):,} across the minute samples. "
            f"Autovacuum ran {delta('autovacuum_count')} times, compared with "
            f"{delta('autovacuum_count', baseline)} during the idle run. The approximate trigger was "
            f"{50 + 0.2 * (history + 100):,.0f} dead tuples. Heap and index sizes changed by "
            f"{delta('heap_bytes'):,} and {delta('index_bytes'):,} bytes respectively. "
            f"Baseline-adjusted WAL was {wal:,.1f} bytes per renewal."
        )
        yield ""


def main(progress=""):
    path = DOCS / "report.md"
    intro = path.read_text(encoding="utf8").split(MARK)[0].rstrip()
    output = "\n".join(table(load("queue"), load("heartbeat")))
    if progress:
        from datetime import datetime

        stamp = datetime.now().astimezone().isoformat(timespec="seconds")
        output = output.replace(
            MARK, MARK + f"\n\n**Live progress** · {stamp}  \n{progress}"
        )
    path.write_text(intro + "\n\n" + output.rstrip() + "\n", encoding="utf8")


if __name__ == "__main__":
    main()
