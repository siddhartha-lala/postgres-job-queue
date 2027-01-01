"""Resume an interrupted measurement at the last complete fixture."""

import asyncio
import json
import os
import sys
from pathlib import Path

from .heartbeat import experiment
from .scaling import run_fixture


async def resume(mode, path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    assert rows[0]["kind"] == "settings"

    def save(row):
        rows.append(row)
        tmp = path.with_suffix(".tmp")
        tmp.write_text("".join(json.dumps(r, default=str) + "\n" for r in rows))
        os.replace(tmp, path)
        print(mode, len(rows) - 1, flush=True)

    if mode == "heartbeat":
        for history in (0, 100000):
            for active in (False, True):
                batch = [
                    r
                    for r in rows[1:]
                    if (r["history"], r["active"]) == (history, active)
                ]
                if [r["minute"] for r in batch] == list(range(11)):
                    continue
                if batch:
                    archive = path.with_suffix(".interrupted.jsonl")
                    with archive.open("a") as out:
                        for row in batch:
                            print(json.dumps(row), file=out)
                    rows[:] = [r for r in rows if r not in batch]
                await experiment(history, active, 10, save)
        return
    done = {(r["total"], r["workers"], r["indexed"], r["repeat"]) for r in rows[1:]}
    await run_fixture(200, 2, True, False, 0, lambda row: None)
    for repeat in (1, 2, 3):
        fixtures = [(20000, 4, flag) for flag in (True, False)]
        fixtures.extend((n, w, True) for n in (10000, 100000) for w in (1, 4, 8, 16))
        for n, w, index in fixtures:
            if (n, w, index, repeat) not in done:
                await run_fixture(n, w, index, n == 20000, repeat, save)


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode not in {"queue", "heartbeat"}:
        raise SystemExit("Expected queue or heartbeat")
    asyncio.run(resume(mode, Path("docs/raw") / f"{mode}.jsonl"))
