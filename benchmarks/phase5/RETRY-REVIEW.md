# Phase 5 metrics and worker retry review

Metrics commit 1336299. Worker and regression test commit
dba97f62f3068682c393f1da1646b7ca02e87dfb. Stock source c1098038.
Same single Apple M1 Mac, eight logical cores, 8 GiB RAM, macOS 26.2,
Python 3.13.3 and SQLite 3.49.1.

## Stock reconciliation

The [smoke report](README.md#smoke-results) defines the disjoint categories
and reports spread by outage cohort. Across seeds 75001–75010, wasted
computations total 22 = 12 same-lease repeats + 6 expired without finish
+ 0 finish rejections with HTTP 409 + 4 unaccepted finishes that
disconnected. This equals 176 completed computations minus 154 accepted
results. Seeds 75007–75009 now show 5, 4 and 3 in the corrected raw fields.

Run python3 benchmarks/phase5/summarize.py benchmarks/phase5/evidence/smoke
to regenerate the [summary](evidence/smoke/summary.json) from the
[corrected raw fields](evidence/smoke/runs.jsonl). Add --normalize to
re-derive those fields from the observed HTTP and database evidence.

## Same-seed retry comparison

One observation per arm, seed 75008, five worker processes, fourteen
checksum jobs, four-second test lease, one kill after finish commit and
before reply. No within-arm spread can be estimated.

| Observation | Stock | Patched |
|---|---:|---:|
| Completed local computations | 18 | 14 |
| Wasted completed computations | 4 | 0 |
| Identical retries by the affected worker | 0 | 1 |
| Affected worker transport error to next foreground request | 2.006 s, claim | 0.252 s, finish |
| SIGKILL to observed listening | 0.127 s | 0.097 s |
| SIGKILL to first server-recorded successful worker request | Unmeasured | 0.276 s |

The patched worker resent the identical finish and received HTTP 200.
Both arms drained with independently verified outputs and one terminal
outcome and event per task. The patched first-request timing is recorded
at the coordinator reply boundary. Worker retry spacing is a separate
measurement and is derived from the foreground HTTP trace.

[Patched raw result](evidence/retry-75008/runs.jsonl) ·
[Worker trace](evidence/retry-75008/75008/worker-0.jsonl) ·
[Coordinator trace](evidence/retry-75008/75008/restarted.accepted.jsonl) ·
[Restart history](evidence/retry-75008/75008/history.jsonl)

The worker retains the exact completion payload and latest acknowledged
monotonic lease deadline. Transport failures back off for 250 ms before
resend. The resend timeout is bounded by the remaining budget. HTTP 401
and 409 remain terminal, and the HTTP 503 handling continues to honor
Retry-After with a bounded retry count. The server's transactions,
acceptance rules and lease semantics are unchanged.

All 22 existing tests and three new regression tests passed. The new tests
cover commit then disconnect, disconnect before commit, and an outage
lasting through the retry budget. The Phase 3 checker passed recorded seed
74001 with 19 terminal tasks and patched seed 75008 with 14 terminal tasks.
[Regression log](evidence/retry-75008/regression.log)

To replay, run python3 benchmarks/phase5/smoke.py /tmp/sparegrid-retry-review
--finish-after-only from the repository root with a fresh output path.

Stopped before the full run, expanded mutation campaign, throughput retest,
merge and tag.
