# Phase 3 bugs found

## Seed 73001, audit synchronization

The first exploratory run stopped at seed 73001. The checker read 11 records
and reported that the final snapshot was missing. The coordinator had already
sent the HTTP response and appended the snapshot as line 12 afterward.
The captured prefix is now a permanent negative fixture at
`tests/fixtures/seed-73001-incomplete.jsonl`. This was a bug in the new
instrumentation. The run produced no completed randomized observation and did
not establish an invalid coordinator outcome.

Fix commit `8bf36e919fe353d311afc00239aaf87697e2d879` buffers every observed
response until the history append closes the file. That makes the HTTP reply
a flush boundary for the reader. The delayed-append regression verifies the
boundary for renewal, finish, and the final snapshot. The fixture test
verifies the checker still rejects the incomplete prefix.

## Concurrent harness seed 74101

The initial smoke harness restarted a killed worker under the same identity
before its lease expired. It recovered that lease through the Phase 2
idempotent claim path and finished. The harness then timed out waiting for a
handoff on that task. The preserved history shows only one reassignment.
This is a fault-schedule mistake. The corrected schedule starts all original
workers before faults and restarts the killed worker after its stale finish
has been rejected following reassignment.
