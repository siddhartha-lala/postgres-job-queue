#!/bin/bash
set -euo pipefail
case "$1" in queue|heartbeat) ;; *) exit 2 ;; esac
project="p1new-$1-$$"
trap 'docker compose -p "$project" down -v' EXIT
docker compose -p "$project" run --rm -T -v "$PWD/bench:/app/bench:ro" -v "$PWD/docs/raw:/app/docs/raw" test python -m bench.resume "$1"
