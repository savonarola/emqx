#!/usr/bin/env bash
## Runs for the benchmark charts: {1, 3 nodes} x {sync, async} x {redis, mysql, postgresql, plain},
## 5 minutes each, then plot.py draws one image per node count and write mode.
##
## Sync: 20 topics x 15 msg/s, 100 subscribers per topic (300 msg/s in, 30k/s out).
## Async: 4 topics x 750 msg/s, 25 subscribers per topic (3,000 msg/s in, 75k/s out).
## Plain delivery uses topics outside offline/#, with Redis configured but unused.
##
## Usage: [OUT=dir] [AFTER_UP=command] series.sh
## AFTER_UP runs after each `load.sh up`, for example to install a license for many sessions.
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
L="$SCRIPT_DIR/load.sh"
export OUT="${OUT:-${TMPDIR:-/tmp}/omp-load/series}" CPU_LOAD="${CPU_LOAD:-5,6,7,13,14,15}"
mkdir -p "$OUT"
BASE='.retention = {"max_age": 604800000, "max_messages": 1000, "interval": 5000}'
ASYNC="$BASE | .async_batched = true"
SYNC_LOAD="topics=20 subs=100 pubs=2 rate=15 duration=300"
ASYNC_LOAD="topics=4 subs=25 pubs=25 rate=750 duration=300"
for nodes in 1 3; do
    export NODES=$nodes
    for mode in sync async; do
        if [[ $mode == sync ]]; then filter="$BASE" load="$SYNC_LOAD"; else filter="$ASYNC" load="$ASYNC_LOAD"; fi
        for series in redis mysql postgresql plain; do
            backend=$series extra=""
            if [[ $series == plain ]]; then backend=redis extra="prefix=plain/load"; fi
            name="n$nodes-$mode-$series"
            echo "### $name $(date +%T) load=$(cut -d' ' -f1 /proc/loadavg)"
            "$L" down >/dev/null 2>&1
            "$L" up "$backend" "$filter" >/dev/null || { echo "up failed"; continue; }
            if [[ -n "${AFTER_UP:-}" ]]; then bash -c "$AFTER_UP" >/dev/null; fi
            # shellcheck disable=SC2086
            timeout 900 "$L" run "$name" $load $extra 2>&1 |
                grep -E "^cpu|delivered =>|publish_rate|missing|latency_ms|failed"
        done
    done
done
"$L" down >/dev/null 2>&1
python3 "$SCRIPT_DIR/plot.py" "$OUT"
