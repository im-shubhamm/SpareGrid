# Phase 4 full campaign review

All 831 scheduled matched pairs completed on one Apple M1 Mac with eight
logical cores, macOS 26.2, Python 3.13.3 and loopback HTTP. Each arm
verified 12,332 outputs. The history checker, acknowledgement manifest,
terminal result and event counts, independent checksums and worker
liveness checks passed in the completed trials. No retry settings or
coordinator and worker behavior changed.

The append-only campaign used harness commits `a58b1e3` (310 pairs),
`17351ed` (114 pairs), and `e2f6a92` (407 pairs). Seed 84000 was replayed
at `e2f6a92` and verified all 13 outputs in each arm. The fix applies the
slow-sender peer-progress check to concurrent audit and retains integrity
checks in serialized audit, where the observer serializes requests.
The 27 fast tests and both history fixtures passed. Merge is pending review.

| Realized duration | Lease | Audit | Pairs | Outputs per arm | Fault-arm wasted computations |
|---|---:|---|---:|---:|---:|
| Shorter | 4 s | Concurrent | 292 | 4,297 | 0 |
| Longer | 4 s | Concurrent | 292 | 4,309 | 120 |
| Shorter | 4 s | Serialized | 100 | 1,510 | 0 |
| Longer | 4 s | Serialized | 100 | 1,440 | 40 |
| Shorter | 20 s | Concurrent | 10 | 171 | 0 |
| Longer | 20 s | Concurrent | 37 | 605 | 23 |

Scenarios 1 and 3 each reached fifteen concurrent four-second runs per
endpoint and duration cell. Each other scenario reached at least fifty
concurrent four-second runs. Each scenario has twenty serialized pairs.
Scenarios 3, 4 and 6 each have ten long-arm stock-lease pairs. The raw
archive and count table preserve all seeds, endpoints and variants.
Completed pairs have zero missed gates. Stopped attempts remain outside
these results and are documented in their respective stop reports.

## Recovery and retry load

The per-pair data separates fault duration, paired completion delay,
lost-claim stall, and post-heal completion evidence. Recovery bounds use
proxy request and upstream response observations around a committed
finish. They are bounds on when the target completed. Where a target
could not be identified, the report labels batch scope separately.
Completions known to precede healing are marked separately from positive
post-heal intervals. Spreads include min, median, p95 and max where
samples exist. Retry load is recorded by worker and endpoint during each
fault and matched control, with first-second and busiest-100-ms totals.

All waste reconciled to total computations minus accepted results.
The long fault arms recorded 107 expirations without a finish, 65 rejected
finishes and 11 disconnected unaccepted computations. The controls had
zero wasted computations. The recorded post-heal 503 and peer-latency
comparison produced no tuning candidates. No retry tuning was applied.

## Handoffs and historical audit

All 45 scenario 4 long-arm pairs proved a different worker took over at
a higher attempt before the stale finish returned HTTP 409. The CSV
records both worker IDs and attempts for every pair.

The preserved pre-fix audit detected zero leaked retries or recorded
duration mismatches in 20 long smoke trials and 19 scenario-1 pairs.
Those runs remain excluded from campaign statistics. The disposable
leaky-proxy mutant produced a leaked request that the gate self-check
flagged. The old traces lacked the later downstream write timestamp.

## Mutation probes

| Seed | Injected behavior | Catching check |
|---|---|---|
| 88001 | Identical finish loses idempotent success | Replay returned 409 instead of 200. |
| 88002 | Superseded finish accepted | Stale HTTP status and history attempt/lease check. |
| 88003 | Repeat claim returns a fresh lease | Replay grant identity check. |
| 88004 | Delayed expired renew accepted | Expiry HTTP status and history check. |
| 88005 | Worker deadline uses wall time with a forward step | Renewal stopped before monotonic expiry. |
| 88006 | Worker deadline uses wall time with a backward step | Renewal was sent after monotonic expiry. |

Each probe ran again after the campaign against an unmodified control and
an isolated mutant. These are targeted negative controls, separate from
the 831 paired trials. No mutant was left in the product checkout.

Results cover local injected network faults around the tested endpoints.
Real WAN behavior, machine-wide clock changes, power loss and external
side effects were outside this campaign.

- [Count table and all seeds](evidence/full-review/counts.csv)
- [Per-cell spreads and per-pair evidence](evidence/full-review/combined.json)
- [Scenario 4 takeover proof](evidence/full-review/scenario-4-handoffs.csv)
- [Raw histories, checksums and proxy traces](evidence/full-review/raw-traces.tar.gz)
- [Protocol mutations](evidence/full-review/final-mutations.log) and [clock probes](evidence/full-review/final-clock-mutation.json)
