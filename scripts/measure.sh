#!/bin/bash
set -euo pipefail
mode=${1:-all}
case "$mode" in
  all|queue|heartbeat|smoke) ;;
  *) echo 'Expected queue, heartbeat, smoke or all' >&2; exit 2 ;;
esac
if [[ $# -gt 0 ]]; then shift; fi
mkdir -p docs/raw
project="p1new-$mode-$$"
trap 'docker compose -p "$project" down -v' EXIT
docker compose -p "$project" run --rm -T test python -m bench.run "$mode" "$@" | tee "docs/raw/$mode.jsonl"
