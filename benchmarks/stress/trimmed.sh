#!/bin/sh
set -eu
d=${1:-benchmarks/stress/trimmed-v1}
test "$(git rev-parse --short=7 HEAD)" = 7e2540f
mkdir -p "$d/behavior" "$d/recovery" "$d/confirmation"
if ! python3 tools/run_tests.py > "$d/behavior/unittest.log" 2>&1; then
    cat "$d/behavior/unittest.log" >&2
    exit 1
fi
python3 benchmarks/native/behavior.py "$d/behavior" > "$d/behavior/run.log" 2>&1
caffeinate -dimsu python3 -u benchmarks/native/run.py "$d/recovery" recovery > "$d/recovery/run.log" 2>&1
python3 benchmarks/native/recovery_report.py "$d/recovery" > "$d/recovery/BY-TIMING.md"
python3 benchmarks/native/report.py "$d/recovery"
a=$(mktemp -d /tmp/sparegrid-trim-a.XXXXXX)
b=$(mktemp -d /tmp/sparegrid-trim-b.XXXXXX)
trap 'rm -rf "$a" "$b"' EXIT
git clone --quiet --shared . "$a"
git clone --quiet --shared . "$b"
git -C "$a" checkout --quiet --detach 08301be
git -C "$b" checkout --quiet --detach 7e2540f
sed -i '' 's/PRAGMA busy_timeout=3000/PRAGMA busy_timeout=5000/' "$b/compute_queue.py"
git -C "$b" diff -- compute_queue.py > "$d/confirmation/timeout-override.patch"
SPAREGRID_CONFIRM_WORKERS=1,8 SPAREGRID_CONFIRM_SECONDS=90 caffeinate -dimsu python3 -u benchmarks/stress/confirm.py "$d/confirmation" "$a" "$b" > "$d/confirmation/run.log" 2>&1
python3 benchmarks/stress/ab_report.py "$d/confirmation"
touch "$d/done"
