#!/bin/bash
set -euo pipefail
case "${1:-duplicate}" in
  transient|permanent)
    job=$(engine submit "$1" 123)
    engine follow "$job"
    ;;
  duplicate)
    key=$(python -c "import uuid;print(uuid.uuid4())")
    first=$(engine submit echo 123 --key "$key")
    second=$(engine submit echo 123 --key "$key")
    test "$first" = "$second"
    echo "Both submissions returned $first"
    engine follow "$first"
    ;;
  *) echo "Expected transient, permanent or duplicate" >&2; exit 2 ;;
esac
