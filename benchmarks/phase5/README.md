# Coordinator crash smoke campaign

See the [full paired campaign and hooks-off comparison](FULL-RESULTS.md).

Source under test is `c1098038d6127020ae2335801c365d8d65cfd70c`. The production
coordinator, worker, and checker files are unchanged. Run these commands on a
single machine, from the repository root. Each output path must be new.

```sh
python3 tools/run_tests.py
python3 tools/check_history.py benchmarks/phase3/concurrent-v1/74001/history.jsonl --require-terminal
python3 benchmarks/phase5/smoke.py /tmp/sparegrid-crash-new
python3 benchmarks/phase5/summarize.py /tmp/sparegrid-crash-new
python3 benchmarks/phase5/smoke.py /tmp/sparegrid-mutation-new --mutation
python3 benchmarks/phase5/serialized_append.py /tmp/sparegrid-append-new
python3 benchmarks/phase5/sanity.py /tmp/sparegrid-no-hook-new
```

The driver prints each seed and uses disposable loopback processes, accounts,
and SQLite files. The smoke launcher installs gates only when
`SPAREGRID_PHASE5_HOOK` is set. The smoke uses a benchmark-only lease duration
override and records stock worker HTTP and compute activity. The sanity run
uses stock leases, no audit or worker wrappers, and verifies that the
no-hook launcher calls the unmodified worker/coordinator entry point.
It also checks coordinator and worker source files against GitHub main.

The SQLite audit triggers and effects commit in the same transaction. The
launcher adapts only the audit installer's fresh-queue guard and table create
on restart, keeping the production code and persisted history intact. Its
readiness check opens a socket without making a worker request. Persisted
history captures committed effects and their order. Worker logs are required
to identify transport errors, retries and acknowledged replies without DB
changes. The file-based serialized observer is outside these ten concurrent
smoke seeds. The standalone serialized-append probe covers that separate
window. See [the plan](../../docs/PHASE5-PLAN.md). Keep raw histories private because they contain lease IDs.

## Smoke results

One Apple M1 Mac with eight logical cores, 8 GiB RAM, macOS 26.2,
Python 3.13.3 and SQLite 3.49.1. Seeds `75001` through `75010` used a 4 s test lease, 3–6
workers, and 11–20 tasks per seed. All 10 runs drained. The checker and an
independent checksum oracle verified 154 terminal tasks with one terminal
event per task. No lost, duplicated or corrupted accepted outcomes were
observed. There were 11 coordinator kills.

| Boundary | Seeds | Kills |
|---|---|---:|
| Batch before / after commit | 75001 / 75002 | 1 / 1 |
| Claim before / after commit | 75003 / 75004, 75010 | 1 / 2 |
| Renew before / after commit | 75005 / 75006 | 1 / 1 |
| Finish before / after commit | 75007 / 75008 | 1 / 1 |
| Transaction audit insert before commit | 75009 | 1 |
| Startup before listen, during a repeated-kill trial | 75010 | 1 |

Wasted computation is a locally completed execution beyond the one that
supplies each accepted result. A retransmitted HTTP request is not another
execution. Categories are disjoint. For the accepted lease, additional
computes count as same-lease repeats. For other leases, a finish observed to
return 409 counts as a rejected computation. A computation on a lease that
expired during the outage with no finish request counts as expired without
finish. The residual preserves transport-ambiguous finishes and other
unaccepted executions without relabeling them as rejections.

| Stock outage | Runs | Same-lease repeats | Expired without finish | Finish 409 | Other unaccepted | Total waste (min / median / max per run) |
|---|---:|---:|---:|---:|---:|---|
| Short | 7 | 12 | 0 | 0 | 0 | 12 (0 / 0 / 5) |
| Past persisted lease expiry | 3 | 0 | 6 | 0 | 4 | 10 (0 / 4 / 6) |

The four residual executions were from seed 75004. They attempted finish
during the outage and received transport errors, and their jobs later
completed on another lease. Seeds 75007, 75008 and 75009 wasted 5, 4 and 3
computations respectively under unchanged leases. Both corrected raw fields
and the regenerated summary total 22, matching 176 completed computations
minus 154 accepted results. The original raw summary is retained separately.

| Stock outage | Last kill to observed listening, min / median / max (s) | Worker transport error to next foreground request, min / median / max (s) |
|---|---|---|
| Short | 0.098 / 0.127 / 0.222 (n=7) | 2.001 / 2.005 / 2.009 (n=27 gaps) |
| Past expiry | 3.291 / 4.572 / 4.658 (n=3) | 2.000 / 2.002 / 2.005 (n=30 gaps) |

Listening is the driver's first successful socket check. The interval
includes any deliberately scheduled outage. Historical stock logs did not
record server-side first accepted request timestamps. Their older
`first_worker_reply_s` field is a worker observation and is retained only
for traceability. New runs additionally record the coordinator's first
successful worker endpoint decision at the reply boundary, including a
successful empty claim. These are distinct measurements. Seed 75006
observed nine renewals on already-held leases. Seed 75010 killed the
coordinator after committing a claim and again before opening the listener.

### Lost reply and checker sensitivity

Seed 75008 recorded `RemoteDisconnected` for the already committed
finish. The stock worker made zero identical finish retries in the trial
and returned to polling after 2.006 s. The separate exact replay probe
received HTTP 200, with the stored output and terminal event count intact.
The actual stock-worker retry criterion is unmet.

Seed 75004 passed the Phase 3 checker across the restart and lease handoffs.
Lowering a post-restart attempt in a copy caused the checker to reject
line 25 for a non-increasing attempt token. Both raw histories and the
corrupted prefix are saved.

Seed 75100 was a separate intentional early-ack mutation. The worker
recorded success before commit, then the mutant coordinator was killed.
The driver froze workers before restarting so retries could not hide the
defect. The post-restart database still showed the acknowledged job as
running with no result. The external manifest check fired
`acknowledged_finish_missing`. This was the deliberate mutation, and the
stock coordinator files remain unchanged.
[Mutation record and post-restart row](evidence/early-ack/75100/mutation-caught.json)

Seed 75101 separately killed the serialized observer just before its
finish append. The HTTP connection closed without a reply, the file had
no finish record, and restart on the same DB with a fresh observer file
returned the correct checksum with one terminal event.
[Serialized append probe result](evidence/serialized-append/result.json)

### Proposed worker change for review

In a separate commit, retain the exact finish payload and its last confirmed
conservative lease deadline after the heartbeat is joined. On a transport
error, apply a bounded delay and, if enough budget remains, resend the exact
payload with the timeout clipped to the remaining budget. Keep the existing
401/409 terminal behavior and preserve the distinction between retryable 503
and owner batch submission. Stop on expiry and return to the poll loop.
Add a regression with a real worker and a server that commits a finish and
drops its reply. Assert the worker sends an identical payload and receives
200, with one outcome and one event. A second test should hold the transport
down past the retry deadline and assert that the worker returns to polling.
This change has not been applied.

### Evidence and limits

- [Raw run records](evidence/smoke/runs.jsonl) and [computed summary](evidence/smoke/summary.json)
- [Restart and reassignment, seed 75004](evidence/smoke/75004/history.jsonl)
  and [corrupted prefix](evidence/smoke/75004/corrupt-prefix.jsonl)
- [Lost finish reply, seed 75008](evidence/smoke/75008/history.jsonl)
  and [driver observations](evidence/smoke/75008/driver.jsonl)
- [First harness attempt](evidence/first-attempt/runs.jsonl) stopped at seed
  75001 when a recorder parameter collided with the HTTP path field.
  The request was disconnected at the pre-commit batch gate as expected.
  This instrumentation failure contributed zero completed seeds.

The smoke covers process SIGKILL in single-machine loopback with a healthy
retained database and WAL. Power loss, OS crash, disk corruption, network
faults and multiple hosts were outside the run. The full Phase 5 campaign requires a
new review, at least ten kills per main boundary, and matched controls.

## Hooks disabled, throughput sanity check

One local session on the same machine. Both arms used byte-identical
coordinator and worker source pinned to `c1098038d6127020ae2335801c365d8d65cfd70c`.
The comparison tests direct startup against startup through the launcher
with `SPAREGRID_PHASE5_HOOK` unset. The launcher dispatch assertion verified
it calls the stock entry point without activating the hooks. Audit was
disabled and no other benchmark workloads overlapped these four windows.
Background host load was not controlled.

| Workers | Seed | Main accepted / tasks per second | Launcher accepted / tasks per second |
|---:|---:|---:|---:|
| 1 | 75201 | 1,662 / 27.70 | 1,679 / 27.98 |
| 8 | 75208 | 5,201 / 86.68 | 5,369 / 89.48 |

Each cell has one 60 s window, in order main-1, launcher-1, launcher-8,
main-8. No slowdown was observed in these windows. With one observation
per cell there is no within-cell spread estimate or equivalence claim.
See [raw A/B results and seeds](evidence/sanity/runs.jsonl).

With the hook variable unset, all 22 existing tests passed on the same
machine and the Phase 3 checker accepted seed 74001 with 19 terminal tasks.
[Regression log](evidence/regression.log)
