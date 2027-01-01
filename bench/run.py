import argparse
import asyncio
import json
import os
import platform
from pathlib import Path

from tests.support import connect

from .heartbeat import experiment
from .scaling import run_fixture


async def main(mode, repeats=3):
    async with connect("postgres") as conn:
        settings = await conn.fetch("""
            SELECT name,setting,unit FROM pg_settings WHERE name IN
            ('autovacuum','autovacuum_vacuum_threshold','autovacuum_vacuum_scale_factor',
             'shared_buffers','max_connections','fsync','synchronous_commit','wal_level','server_version')
        """)

    def write(row):
        print(json.dumps(row, default=str), flush=True)

    write(
        dict(
            kind="settings",
            python=platform.python_version(),
            cpu_count=os.cpu_count(),
            os=platform.platform(),
            cpu=next(
                (
                    line
                    for line in Path("/proc/cpuinfo").read_text().splitlines()
                    if "model name" in line
                ),
                "unknown",
            ),
            memory=Path("/proc/meminfo").read_text().splitlines()[0],
            settings=[dict(r) for r in settings],
        )
    )
    if mode in ("all", "queue", "smoke"):
        await run_fixture(200, 2, True, False, 0, lambda row: None)
        if mode == "smoke":
            await run_fixture(1000, 4, True, False, 1, write)
            await run_fixture(10200, 4, False, True, 1, write)
            return
        for rep in range(1, repeats + 1):
            for indexed in (True, False):
                await run_fixture(20000, 4, indexed, True, rep, write)
            for count in (10000, 100000):
                for workers in (1, 4, 8, 16):
                    await run_fixture(count, workers, True, False, rep, write)
    if mode in ("all", "heartbeat"):
        for history in (0, 100000):
            for active in (False, True):
                await experiment(history, active, 10, write)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "mode", nargs="?", choices=["all", "queue", "heartbeat", "smoke"], default="all"
    )
    parser.add_argument("--repeats", type=int, choices=[1, 2, 3], default=3)
    args = parser.parse_args()
    asyncio.run(main(args.mode, args.repeats))
