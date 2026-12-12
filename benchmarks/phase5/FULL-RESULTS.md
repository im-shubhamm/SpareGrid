# Phase 5 full coordinator crash campaign

Coordinator and patched worker source `dba97f62f3068682c393f1da1646b7ca02e87dfb`.
Stock worker and hooks-off baseline `c1098038d6127020ae2335801c365d8d65cfd70c`.
Measured original harness `51fed2eabc80e5f299f53c26dec5f5ac30c1e865`.
Supplemental harness source `27a9aebd383e31138c71719da88298b97c1f7212`.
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

Patched seeds 76000–76099 and 76400–76405 covered 106 crash trials, 116 kills and 1,518 verified checksum tasks. The experiment includes 116 uninterrupted controls, counting the stock comparison. Every task ended with one terminal outcome and one terminal event. No duplicate, lost, corrupted or double-accepted result was observed.

| Boundary | Short kills | Long kills | Long kills at 20 s, included |
|---|---:|---:|---:|
| /batches:after | 5 | 5 | 2 |
| /batches:before | 5 | 5 | 2 |
| /claim:after | 10 | 10 | 2 |
| /claim:before | 5 | 5 | 2 |
| /finish:after | 5 | 7 | 2 |
| /finish:before | 5 | 7 | 2 |
| /renew:after | 5 | 7 | 2 |
| /renew:before | 5 | 5 | 2 |
| audit-before | 5 | 5 | 0 |
| startup | 5 | 5 | 0 |

Supplemental seeds 76400–76405 use the stock 20 s lease with the patched worker and matched uninterrupted controls.

## Timing

The chosen outage length dominates paired completion delay. Kill to spawn is
the harness wait up to its pre-launch marker. Spawn to listening runs from
that marker to the first successful socket probe. Spawn to first accepted
request uses the first successful worker endpoint decision, which can be
an empty claim. Repeated-kill trials use the final kill for successful
restart timings and report the interrupted launch separately.

| Measurement | n | Min / median / p95 / max (s) |
|---|---:|---|
| Paired completion delay, 4 s short | 50 | -0.095 / 1.175 / 2.071 / 2.171 |
| Kill to spawn, 4 s short | 50 | 0.002 / 0.004 / 0.007 / 0.008 |
| Spawn to listening, 4 s short | 50 | 0.089 / 0.104 / 0.129 / 0.149 |
| Spawn to first accepted, 4 s short | 50 | 0.092 / 0.278 / 2.086 / 2.105 |
| Paired completion delay, 4 s long | 40 | 5.828 / 6.054 / 7.320 / 7.334 |
| Kill to spawn, 4 s long | 40 | 4.454 / 4.560 / 4.565 / 4.568 |
| Spawn to listening, 4 s long | 40 | 0.109 / 0.128 / 0.147 / 0.155 |
| Spawn to first accepted, 4 s long | 40 | 1.085 / 1.146 / 1.590 / 1.598 |
| Paired completion delay, 20 s long | 16 | 22.029 / 22.302 / 28.439 / 28.439 |
| Kill to spawn, 20 s long | 16 | 20.556 / 20.561 / 20.570 / 20.570 |
| Spawn to listening, 20 s long | 16 | 0.145 / 0.161 / 0.210 / 0.210 |
| Spawn to first accepted, 20 s long | 16 | 0.716 / 1.323 / 1.846 / 1.846 |
| Kill to interrupted spawn | 10 | 0.003 / 0.003 / 0.008 / 0.008 |

## Finish-after comparison

The matched stock-versus-patched comparison uses the original ten 4 s
finish-after seeds, five per outage type. An identical retry stays within
the same finish loop. A long outage exceeds the lease budget, so retries
cannot help during that outage. The two additional 20 s finish-after
trials have uninterrupted controls and are outside this comparison.

Total ratio is total wasted computations divided by total disconnected
finishes. The per-kill ratio uses the counts from that kill's trial.

### Short outage (n=5 per arm)

| Metric | Stock total | Stock min / median / max | Patched total | Patched min / median / max |
|---|---:|---|---:|---|
| disconnected | 6 | 1.000 / 1.000 / 2.000 | 7 | 1.000 / 1.000 / 3.000 |
| wasted | 1 | 0.000 / 0.000 / 1.000 | 0 | 0.000 / 0.000 / 0.000 |
| waste per disconnected finish | 0.167 | 0.000 / 0.000 / 0.500 | 0.000 | 0.000 / 0.000 / 0.000 |
| identical retries | 0 | 0.000 / 0.000 / 0.000 | 7 | 1.000 / 1.000 / 3.000 |
| retry 200 | 0 | 0.000 / 0.000 / 0.000 | 7 | 1.000 / 1.000 / 3.000 |
| retry 409 | 0 | 0.000 / 0.000 / 0.000 | 0 | 0.000 / 0.000 / 0.000 |

### Long outage (n=5 per arm)

| Metric | Stock total | Stock min / median / max | Patched total | Patched min / median / max |
|---|---:|---|---:|---|
| disconnected | 17 | 1.000 / 2.000 / 6.000 | 9 | 1.000 / 2.000 / 3.000 |
| wasted | 12 | 0.000 / 1.000 / 5.000 | 4 | 0.000 / 1.000 / 2.000 |
| waste per disconnected finish | 0.706 | 0.000 / 0.500 / 0.833 | 0.444 | 0.000 / 0.500 / 0.667 |
| identical retries | 0 | 0.000 / 0.000 / 0.000 | 117 | 13.000 / 26.000 / 39.000 |
| retry 200 | 0 | 0.000 / 0.000 / 0.000 | 0 | 0.000 / 0.000 / 0.000 |
| retry 409 | 0 | 0.000 / 0.000 / 0.000 | 0 | 0.000 / 0.000 / 0.000 |

## Wasted computations

The breakdown covers the original 100 patched trials. Categories are
disjoint. Disconnected and unaccepted executions sent a finish but
received a transport error, and their lease supplied no terminal result.

| Boundary | Outage | Runs | Same-lease repeats | Expired without finish | Rejected | Disconnected and unaccepted | Completed computations | Accepted results | Waste |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| /batches:after | long | 5 | 0 | 0 | 0 | 0 | 75 | 75 | 0 |
| /batches:after | short | 5 | 0 | 0 | 0 | 0 | 69 | 69 | 0 |
| /batches:before | long | 5 | 0 | 0 | 0 | 0 | 68 | 68 | 0 |
| /batches:before | short | 5 | 0 | 0 | 0 | 0 | 68 | 68 | 0 |
| /claim:after | long | 5 | 0 | 0 | 0 | 11 | 66 | 55 | 11 |
| /claim:after | short | 5 | 0 | 0 | 0 | 0 | 77 | 77 | 0 |
| /claim:before | long | 5 | 0 | 0 | 0 | 0 | 64 | 64 | 0 |
| /claim:before | short | 5 | 0 | 0 | 0 | 0 | 68 | 68 | 0 |
| /finish:after | long | 5 | 0 | 0 | 0 | 4 | 69 | 65 | 4 |
| /finish:after | short | 5 | 0 | 0 | 0 | 0 | 70 | 70 | 0 |
| /finish:before | long | 5 | 0 | 0 | 0 | 20 | 101 | 81 | 20 |
| /finish:before | short | 5 | 0 | 0 | 0 | 0 | 73 | 73 | 0 |
| /renew:after | long | 5 | 0 | 10 | 0 | 11 | 96 | 75 | 21 |
| /renew:after | short | 5 | 0 | 0 | 0 | 0 | 74 | 74 | 0 |
| /renew:before | long | 5 | 0 | 18 | 0 | 7 | 104 | 79 | 25 |
| /renew:before | short | 5 | 0 | 0 | 0 | 0 | 66 | 66 | 0 |
| audit-before | long | 5 | 0 | 0 | 0 | 19 | 93 | 74 | 19 |
| audit-before | short | 5 | 0 | 0 | 0 | 0 | 90 | 90 | 0 |
| startup-repeat | long | 5 | 0 | 0 | 0 | 11 | 79 | 68 | 11 |
| startup-repeat | short | 5 | 0 | 0 | 0 | 0 | 74 | 74 | 0 |
| Total | Both | 100 | 0 | 28 | 0 | 83 | 1544 | 1433 | 111 |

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
caffeinate -dimsu python3 benchmarks/phase5/full.py /tmp/sparegrid-extra20-new --supplemental
caffeinate -dimsu python3 benchmarks/phase5/sanity.py /tmp/sparegrid-sanity-new
python3 benchmarks/phase5/full_report.py /tmp/sparegrid-full-new /tmp/sparegrid-sanity-new
```

- [Per-trial raw records and seeds](evidence/full/runs.jsonl)
- [All measured arms and controls](evidence/full/observations.jsonl)
- [Original campaign summary](evidence/full/summary.json)
- [Split restart intervals](evidence/full/restart-timing.json)
- [Raw throughput windows](evidence/full/sanity-runs.jsonl)
- [Raw mutation results](evidence/full/mutations.jsonl)
- [Original restart histories and client traces](evidence/full/histories.tar.gz)
- [Supplemental 20 s restart histories and controls](evidence/full/supplemental-histories.tar.gz)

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
- Implemented deadline-bounded finish retries at dba97f6. On one machine,
  every task ended with exactly one terminal outcome and one terminal event.
  Across five short finish-after outages, all seven patched retries returned
  HTTP 200. Across five long outages, 117 patched retries returned zero
  HTTP 200 or 409 responses before the lease budget ran out. Stock made no
  identical retries in either group.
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
