# Phase 5 full coordinator crash campaign

Coordinator and patched worker source `dba97f62f3068682c393f1da1646b7ca02e87dfb`.
Stock worker and hooks-off baseline `c1098038d6127020ae2335801c365d8d65cfd70c`.
Measured harness `51fed2eabc80e5f299f53c26dec5f5ac30c1e865`.
One Apple M1 Mac, 8 logical cores, 8 GiB, macOS 26.2,
Python 3.13.3, SQLite 3.49.1. Native loopback and disposable
SQLite files. No Docker or cloud environment was used.

Every crash trial has a separate uninterrupted control with the same
seed, inputs, worker count, lease and compute delay. The order alternates
by seed. Workload duration starts before the first batch submission and
ends at the first observed fully drained batch. Deliberate waits are
included. Driver listening checks, coordinator request decisions and worker
request intervals are measured separately. Percentiles use nearest rank.

## Coverage

Patched seeds 76000–76099. 100 crash trials, 110 kills, 10 repeated-kill trials and 1433 verified checksum tasks. The full experiment includes 110 uninterrupted controls, counting the stock finish-after comparison. No duplicate, lost, corrupted or double-accepted result was observed.

| Boundary | Short kills | Long kills | Long kills at 20 s, included |
|---|---:|---:|---:|
| /batches:after | 5 | 5 | 2 |
| /batches:before | 5 | 5 | 2 |
| /claim:after | 10 | 10 | 2 |
| /claim:before | 5 | 5 | 2 |
| /finish:after | 5 | 5 | 0 |
| /finish:before | 5 | 5 | 0 |
| /renew:after | 5 | 5 | 0 |
| /renew:before | 5 | 5 | 2 |
| audit-before | 5 | 5 | 0 |
| startup | 5 | 5 | 0 |

## Timing

| Measurement | n | Min / median / p95 / max (s) |
|---|---:|---|
| Paired completion delay, all patched trials | 100 | -0.095 / 4.000 / 22.305 / 28.025 |
| Paired completion delay, 4 s short | 50 | -0.095 / 1.175 / 2.071 / 2.171 |
| Paired completion delay, 4 s long | 40 | 5.828 / 6.054 / 7.320 / 7.334 |
| Paired completion delay, 20 s long | 10 | 22.029 / 22.307 / 28.025 / 28.025 |
| Kill to observed listening | 110 | 0.093 / 2.398 / 20.714 / 20.731 |
| Kill to first coordinator-recorded worker success | 110 | 0.094 / 3.878 / 22.311 / 22.408 |
| Worker transport failure to next foreground request | 2257 | 0.000 / 0.260 / 2.010 / 2.013 |

20 s seeds: 76008, 76009, 76018, 76019, 76028, 76029, 76038, 76039, 76048, 76049.
The first coordinator success can be an empty claim. In a repeated
trial, both kill measurements end at the first successful restart after
both kills. Worker gaps pool retries, ordinary polling backoff, and
returns to polling when the retry budget is exhausted.

## Finish-after comparison

Both arms use seeds 76070, 76071, 76072, 76073, 76074, 76075, 76076, 76077, 76078, 76079 and the same worker and task counts. The kill-time in-flight count is reconstructed from client request intervals that overlap the kill timestamp. The ratio normalizes all wasted executions in the trial by these disconnected finishes and does not attribute a particular execution to a particular disconnect.

| Per-kill metric | Stock min / median / max | Patched min / median / max |
|---|---|---|
| in flight | 1.000 / 1.500 / 6.000 | 1.000 / 1.000 / 4.000 |
| disconnected | 1.000 / 1.500 / 6.000 | 1.000 / 1.000 / 3.000 |
| waste per disconnected finish | 0.000 / 0.250 / 0.833 | 0.000 / 0.000 / 0.667 |
| identical retries | 0.000 / 0.000 / 0.000 | 1.000 / 8.000 / 39.000 |
| retry 200 | 0.000 / 0.000 / 0.000 | 0.000 / 0.500 / 3.000 |
| retry 409 | 0.000 / 0.000 / 0.000 | 0.000 / 0.000 / 0.000 |

Stock totals across 10 kills: 13 wasted, 23 disconnected, 0 identical retries, 0 retry 200, 0 retry 409.

Patched totals across 10 kills: 4 wasted, 16 disconnected, 124 identical retries, 7 retry 200, 0 retry 409.

## Mutation checks

| Seed | Mutation | Check |
|---:|---|---|
| 76200 | early-finish | Caught: acknowledged_finish_missing |
| 76201 | omit-terminal | Caught: line 31: accepted outcome missing terminal event |
| 76202 | reset-attempt | Caught: line 23: non-increasing attempt token |
| 76203 | live-reassign | Caught: line 15: reassignment before expiry |

The mutations are benchmark-only and are applied one at a time to temporary databases. Storage-sync policies need a separate power-loss experiment.

## Hooks-off throughput

Three 60 s windows per arm and worker count, in A,B,B,A,A,B order. No crash campaign ran concurrently. Background machine state was observed, without controlling all processes.

| Workers | Main min / median / max tasks/s | Patched min / median / max tasks/s |
|---:|---|---|
| 1 | 27.133 / 27.517 / 27.667 | 27.467 / 27.733 / 27.733 |
| 8 | 80.183 / 80.300 / 86.383 | 80.000 / 81.950 / 83.550 |

## Reproduction and evidence

From the repository root, use fresh output directories:

```sh
python3 tools/run_tests.py
python3 tools/check_history.py benchmarks/phase3/concurrent-v1/74001/history.jsonl --require-terminal
caffeinate -dimsu python3 benchmarks/phase5/full.py /tmp/sparegrid-full-new
caffeinate -dimsu python3 benchmarks/phase5/sanity.py /tmp/sparegrid-sanity-new
python3 benchmarks/phase5/full_report.py /tmp/sparegrid-full-new /tmp/sparegrid-sanity-new
```

- [Per-trial raw records and seeds](evidence/full/runs.jsonl)
- [All measured arms and controls](evidence/full/observations.jsonl)
- [Expanded metrics including each kill](evidence/full/summary.json)
- [Raw throughput windows](evidence/full/sanity-runs.jsonl)
- [Raw mutation results](evidence/full/mutations.jsonl)
- [Restart histories and client trace archive](evidence/full/histories.tar.gz)

Limitations include process-only SIGKILL, loopback on one machine, a
single coordinator and compatible polling workers. The workload uses
synthetic checksums and deliberate compute delays. It does not cover power
loss, OS crash, disk corruption, general network fault recovery, multiple
hosts or external side effects. Batch submit has no submission idempotency
key. Transport finish retry uses a 250 ms delay without jitter.


## Resume-safe claims

- Verified 1,433 checksum outputs across 100 seeded
  single-machine loopback crash trials at dba97f6, with
  110 injected coordinator SIGKILLs
  and zero duplicate, lost, or corrupted accepted results observed.
  [Raw runs](evidence/full/runs.jsonl)
- Implemented deadline-bounded finish retries. Across the ten patched
  finish-after trials at dba97f6 on one machine, seven identical
  retry requests received HTTP 200 without adding terminal effects.
  [Finish-after records and spread](#finish-after-comparison)

The hooks-off harness source is 2a5b59409508263f0cae480d77c8e7e621669d8a.
The runtime worker comparison was pinned to c1098038 and dba97f6 in both
campaigns. The corrected classifier stops when a worker begins its next
claim or computation. The raw campaign derivation is kept separately
from the corrected fields.


The [27-test regression suite](evidence/full/regression.log) and the
recorded Phase 3 checker fixture passed. The terminal retry tests force
reassignment and revocation before the resend, observe HTTP 409 and 401
respectively, and check that no heartbeat renewal is sent across a retry
interval long enough to contain a heartbeat tick.

The first invalid mutation records are available directly: [early finish
acknowledgement](evidence/full/76200-acknowledged-finish-missing.json),
[missing terminal event](evidence/full/76201-first-invalid-prefix.jsonl),
[reset attempt counter](evidence/full/76202-first-invalid-prefix.jsonl)
and [premature reassignment](evidence/full/76203-first-invalid-prefix.jsonl).
