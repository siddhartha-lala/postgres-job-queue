"""Observe a running scripts/measure.sh queue session from Windows or Linux."""

import json
import re
import shutil
import subprocess
import time
from datetime import datetime

from . import report


def docker(*args):
    command = ["docker"] if shutil.which("docker") else ["wsl.exe", "--", "docker"]
    return subprocess.check_output([*command, *args], text=True, timeout=15).strip()


def current():
    names = docker("ps", "--format", "{{.Names}}").splitlines()
    for name in names:
        if not re.fullmatch(r"p1new-queue-\d+-db-1", name):
            continue
        psql = ["exec", name, "psql", "-U", "postgres", "-At"]
        db = docker(
            *psql, "-c", "SELECT datname FROM pg_stat_database WHERE length(datname)>32"
        )
        if re.fullmatch("engine_test_[0-9a-f]{32}", db):
            row = docker(
                *psql,
                "-d",
                db,
                "-c",
                "SELECT n_tup_ins,n_tup_upd FROM pg_stat_user_tables WHERE relname='jobs'",
            )
            if row:
                total, changes = map(int, row.split("|"))
                ready = 10000 if total == 20000 else total
                if ready:
                    return f"Approximately {changes // 2:,} of {ready:,} ready jobs completed in the current batch."
    return ""


def refresh():
    q = report.load("queue")[1:]
    h = report.load("heartbeat")[1:]
    done = len(q) == 30 and len(h) == 44
    lines = [
        f"{len(q)} of 30 queue runs and {len(h)} of 44 heartbeat samples recorded."
    ]
    if len(q) < 30:
        lines.append(current())
    if h:
        lines.append(
            f"Successful lease renewals so far: {sum(r['renewals'] for r in h if r['minute'] == 10) + (h[-1]['renewals'] if h[-1]['minute'] != 10 else 0):,}."
        )
    message = " ".join(lines)
    print(datetime.now().isoformat(timespec="seconds"), message, flush=True)
    report.main("" if done else message)
    return done


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--watch", action="store_true")
    args = parser.parse_args()
    for _ in range(240):
        try:
            if refresh() or not args.watch:
                break
        except (
            json.JSONDecodeError,
            subprocess.SubprocessError,
            PermissionError,
        ) as error:
            if not args.watch:
                raise
            print(error, flush=True)
        time.sleep(60)
