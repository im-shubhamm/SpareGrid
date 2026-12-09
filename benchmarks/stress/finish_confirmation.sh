#!/bin/sh
# Run follow-ups only after the confirmation driver exits successfully.
set -eu
d=benchmarks/stress/confirmation
while [ ! -f "$d/confirmation-complete" ]; do
    if ! pgrep -f '[b]enchmarks/stress/confirm.py' >/dev/null; then
        echo "Confirmation exited before its completion marker"
        exit 1
    fi
    sleep 10
done
python3 benchmarks/stress/ab_report.py "$d"
test "$(git rev-parse --short=7 HEAD)" = 7e2540f
mkdir -p "$d/behavior" "$d/recovery"
if ! python3 tools/run_tests.py > "$d/behavior/unittest.log" 2>&1; then
    cat "$d/behavior/unittest.log" >&2
    exit 1
fi
python3 benchmarks/native/behavior.py "$d/behavior" > "$d/behavior/run.log" 2>&1
caffeinate -dimsu python3 -u benchmarks/native/run.py "$d/recovery" recovery > "$d/recovery/run.log" 2>&1
python3 benchmarks/native/recovery_report.py "$d/recovery" > "$d/recovery/BY-TIMING.md"
python3 benchmarks/native/report.py "$d/recovery"
