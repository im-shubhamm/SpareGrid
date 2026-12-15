# Phase 4 malformed client replies and disconnect-test review

Stock source `3bf458e18346edfe6cb6bebfe23cfb6422152723`. Patched source `398fae736d45223b9b3fd9308526db2a45a06718`.
Test-only disconnect hook commit `f81f64d`. Single Apple M1 Mac,
8 logical cores, macOS-26.2-arm64-arm-64bit-Mach-O, Python 3.13.3.
Loopback and disposable SQLite databases.

## Disconnect-test finding

The stock test failed 7 of 200 repetitions. A separate traced run
captured `ConnectionResetError(54)` on diagnostic repetition 25.
The before-commit hook closed the socket with unread request bytes.
Depending on delivery timing the client saw either a reset or the EOF
expected by the assertion. The worker retried in the captured failure.
The test had been recording only `RemoteDisconnected`.

The corrected hook drains the request body, half-closes the response
socket before the coordinator write, and asserts exactly one actual
injection. It passed 200 of 200 repetitions on unchanged product code.

[Stock repetitions](evidence/reply-fix/disconnect-stock.log) ·
[Exception trace](evidence/reply-fix/disconnect-diagnosis.log) ·
[Fixed-hook repetitions](evidence/reply-fix/disconnect-fixed-hook.log)

## Fast suite, slow suite, and fixtures

All 27 existing fast tests passed. Both saved checker fixtures passed
in drain mode (serialized seed 73001 and concurrent seed 74001).
The first campaign passed 18 repetitions. Repetition 19 exposed a bad
assertion that compared proxy response times against a worker deadline.
The corrected test measures worker request starts and timeout budgets
and checks the actual worker-side delay between attempts. The product
commit was unchanged.
[Original failure log](evidence/reply-fix/slow-first/sparegrid-phase4-slow22-19.log)

The corrected slow suite passed 20 of 20 repetitions with no failures
and a maximum of three concurrent cases. Runtime per suite was
27.98 / 28.23 / 28.96 s
(min / median / max). Each repetition exercised
the 27 transient worker cells, persistent failures on claim, renew and
finish, the owner and pairing safety cases, heartbeat fallback, and the
real coordinator CLI. The persistent test checks the actual request
interval against the two-second claim backoff and 250 ms renew/finish
backoff and checks deadline-bounded lease retries.

The real coordinator CLI accepted valid pairing, submit, batch submit,
queued/running/complete/failed/cancelled status, batch-status, and
download replies. Single and batch submission each send one request and
report an uncertain outcome on unusable replies. Invalid pairing leaves
no credential file, and invalid download leaves no output file.

Run the slow suite with `python3 benchmarks/phase4/slow_reply_tests.py`.

[Worker request fix](evidence/reply-fix/client-fix.diff) ·
[Fast log](evidence/reply-fix/fast.log) ·
[Slow repetition totals](evidence/reply-fix/slow-repetitions.log) ·
[All slow-suite logs](evidence/reply-fix/slow-suites.tar.gz)

## Before and after matrix

Seeds 77100–77171, 72 cells per arm and one trial per cell. The stock run recorded nine worker crashes, five heartbeat deaths and one
wasted computation. The patched run recorded zero worker crashes,
heartbeat deaths or wasted computations. Each of the 27 patched worker
cells stored one terminal event. Both arms
use the same one-shot faults and a 5 s worker lease. The injected
response replacements are all short-arm treatments. There is no
within-cell spread estimate. The stock matrix ran up to six isolated cases
in parallel. The patched matrix ran up to three. These are behavioral
checks. CLI commands do not have a worker lease
budget. Outcome is the committed task state at observation, which can
be nonterminal in a stopped or slow trial.

| Seed | Endpoint | Response | Worker alive or CLI exit (stock → patched) | Heartbeat (stock → patched) | Committed state (stock → patched) | Waste (stock → patched) |
|---:|---|---|---|---|---|---|
| 77100 | claim | empty | crash 1 → alive | not targeted → not targeted | running → complete | 0 → 0 |
| 77101 | claim | truncated-json | crash 1 → alive | not targeted → not targeted | running → complete | 0 → 0 |
| 77102 | claim | list | crash 1 → alive | not targeted → not targeted | running → complete | 0 → 0 |
| 77103 | claim | missing | crash 1 → alive | not targeted → not targeted | running → complete | 0 → 0 |
| 77104 | claim | wrong-type | crash 1 → alive | not targeted → not targeted | running → complete | 0 → 0 |
| 77105 | claim | non-utf8 | crash 1 → alive | not targeted → not targeted | running → complete | 0 → 0 |
| 77106 | claim | html-502 | alive → alive | not targeted → not targeted | complete → complete | 0 → 0 |
| 77107 | claim | html-504 | alive → alive | not targeted → not targeted | complete → complete | 0 → 0 |
| 77108 | claim | partial-delivery | alive → alive | not targeted → not targeted | complete → complete | 0 → 0 |
| 77109 | renew | empty | alive → alive | crashed → survived handling | complete → complete | 0 → 0 |
| 77110 | renew | truncated-json | alive → alive | crashed → survived handling | complete → complete | 0 → 0 |
| 77111 | renew | list | alive → alive | crashed → survived handling | complete → complete | 0 → 0 |
| 77112 | renew | missing | alive → alive | survived handling → survived handling | running → complete | 1 → 0 |
| 77113 | renew | wrong-type | alive → alive | crashed → survived handling | complete → complete | 0 → 0 |
| 77114 | renew | non-utf8 | alive → alive | crashed → survived handling | complete → complete | 0 → 0 |
| 77115 | renew | html-502 | alive → alive | survived handling → survived handling | complete → complete | 0 → 0 |
| 77116 | renew | html-504 | alive → alive | survived handling → survived handling | complete → complete | 0 → 0 |
| 77117 | renew | partial-delivery | alive → alive | survived handling → survived handling | complete → complete | 0 → 0 |
| 77118 | finish | empty | crash 1 → alive | not targeted → not targeted | complete → complete | 0 → 0 |
| 77119 | finish | truncated-json | crash 1 → alive | not targeted → not targeted | complete → complete | 0 → 0 |
| 77120 | finish | list | alive → alive | not targeted → not targeted | complete → complete | 0 → 0 |
| 77121 | finish | missing | alive → alive | not targeted → not targeted | complete → complete | 0 → 0 |
| 77122 | finish | wrong-type | alive → alive | not targeted → not targeted | complete → complete | 0 → 0 |
| 77123 | finish | non-utf8 | crash 1 → alive | not targeted → not targeted | complete → complete | 0 → 0 |
| 77124 | finish | html-502 | alive → alive | not targeted → not targeted | complete → complete | 0 → 0 |
| 77125 | finish | html-504 | alive → alive | not targeted → not targeted | complete → complete | 0 → 0 |
| 77126 | finish | partial-delivery | alive → alive | not targeted → not targeted | complete → complete | 0 → 0 |
| 77127 | pair | empty | exit 1 → exit 1 | not targeted → not targeted | — → — | — → — |
| 77128 | pair | truncated-json | exit 1 → exit 1 | not targeted → not targeted | — → — | — → — |
| 77129 | pair | list | exit 1 → exit 1 | not targeted → not targeted | — → — | — → — |
| 77130 | pair | missing | exit 0 → exit 1 | not targeted → not targeted | — → — | — → — |
| 77131 | pair | wrong-type | exit 1 → exit 1 | not targeted → not targeted | — → — | — → — |
| 77132 | pair | non-utf8 | exit 1 → exit 1 | not targeted → not targeted | — → — | — → — |
| 77133 | pair | html-502 | exit 1 → exit 1 | not targeted → not targeted | — → — | — → — |
| 77134 | pair | html-504 | exit 1 → exit 1 | not targeted → not targeted | — → — | — → — |
| 77135 | pair | partial-delivery | exit 1 → exit 1 | not targeted → not targeted | — → — | — → — |
| 77136 | submit | empty | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77137 | submit | truncated-json | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77138 | submit | list | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77139 | submit | missing | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77140 | submit | wrong-type | exit 0 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77141 | submit | non-utf8 | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77142 | submit | html-502 | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77143 | submit | html-504 | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77144 | submit | partial-delivery | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77145 | submit-batch | empty | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77146 | submit-batch | truncated-json | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77147 | submit-batch | list | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77148 | submit-batch | missing | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77149 | submit-batch | wrong-type | exit 0 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77150 | submit-batch | non-utf8 | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77151 | submit-batch | html-502 | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77152 | submit-batch | html-504 | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77153 | submit-batch | partial-delivery | exit 1 → exit 1 | not targeted → not targeted | queued → queued | — → — |
| 77154 | status | empty | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77155 | status | truncated-json | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77156 | status | list | exit 0 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77157 | status | missing | exit 0 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77158 | status | wrong-type | exit 0 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77159 | status | non-utf8 | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77160 | status | html-502 | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77161 | status | html-504 | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77162 | status | partial-delivery | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77163 | download | empty | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77164 | download | truncated-json | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77165 | download | list | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77166 | download | missing | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77167 | download | wrong-type | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77168 | download | non-utf8 | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77169 | download | html-502 | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77170 | download | html-504 | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |
| 77171 | download | partial-delivery | exit 1 → exit 1 | not targeted → not targeted | complete → complete | — → — |

[Stock raw matrix](evidence/stock-matrix/runs.jsonl) ·
[Patched raw matrix](evidence/reply-fix/patched-matrix/runs.jsonl) ·
[Patched client logs and proxy traces](evidence/reply-fix/patched-matrix/traces.tar.gz)

## Compute extending beyond the lease

Seed 78300, one trial per arm with a 5 s lease and a deliberate 7.5 s
compute interval. The empty renewal reply is still a short response
fault. The compute, rather than the fault, extends past the lease.
The proxy forwards the first renewal before replacing its reply.
Stock lost the heartbeat, received HTTP 409 for the late finish, and
claimed attempt 2. The patched worker continued renewing and its
finish on attempt 1 received HTTP 200.

| Seed | Worker alive (stock → patched) | Heartbeat (stock → patched) | Committed state at observation (stock → patched) | Waste (stock → patched) |
|---:|---|---|---|---|
| 78300 | alive → alive | crashed → survived handling | running → complete | 1 → 0 |

[Long stock trace](evidence/reply-fix/long-renew-stock/traces.tar.gz) ·
[Long patched trace](evidence/reply-fix/long-renew-patched/traces.tar.gz)

## Hooks off

The unset-hook launcher dispatches to the unmodified entry-point path.
The control is the stock worker at `3bf458e`. Each cell has one 60 s
window, so this check has no within-cell spread estimate.

| Workers | Seed | Stock tasks/s | Patched tasks/s |
|---:|---:|---:|---:|
| 1 | 78401 | 27.70 | 27.18 |
| 8 | 78408 | 85.60 | 88.85 |

[Hooks-off windows](evidence/reply-fix/hooks-off/runs.jsonl)

Stopped at the review gate. Seed 77001's pre-fix evidence is unchanged.
The replay of that seed and seeded smoke campaign are pending review.

