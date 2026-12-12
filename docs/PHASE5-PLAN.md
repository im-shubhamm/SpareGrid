# Phase 5 coordinator crash and restart plan

Scope is one coordinator killed with SIGKILL and restarted on the same host,
address, database, and owner configuration, with the OS and storage still
running. This is a failure model and test plan. No crash results have been
measured. Base `c1098038d6127020ae2335801c365d8d65cfd70c` is GitHub main and
contains `phase3-v1` (`9687111e0474757497af081b413154d9a337877e`).

## Storage and process state

| Location | State and behavior |
|---|---|
| SQLite main database and WAL | Jobs and inputs, outcomes, worker and lease IDs, attempt counters, expiry and renewal cap, batch IDs and ordered links, failed-batch replacement links, task events, invite digests and expiry, worker credential digests and names, revocations, and presence. |
| SQLite connections | `ComputeQueue` opens `SPAREGRID_DB` (default `compute.db`) and selects WAL at startup, then creates or migrates schema. Each connection sets `synchronous=NORMAL`, `busy_timeout=3000` ms, and a row factory. Read transactions use `BEGIN`. Writes use `BEGIN IMMEDIATE`. Claim releases its read snapshot before opening the writer transaction. Context exit commits successful writes and rolls back exceptions. SQLite permits one writer. Keep the database and WAL together. |
| Coordinator process | HTTP sockets and threads, in-flight request bodies and replies, SQLite connections, current read snapshots, and the owner verifier derived from startup configuration. Serialized history adds an observer lock, per-request state and a set of observed expirations. Transaction audit installs temporary triggers and thread-local decision metadata on each process start. None of this memory survives SIGKILL. |
| Worker process and local files | Paired identity, token and URL survive in the worker credentials file. In-flight job input, computed result, heartbeat and conservative local deadline are in worker memory. There is no durable pending-result spool. A coordinator-only kill leaves worker processes alive. |

The coordinator uses its wall clock for lease decisions. Deadlines and attempt
counters survive process restart. Startup does not reset, extend, or sweep
leases. With a stable coordinator clock, work becomes eligible when a
compatible worker next claims after expiry. Presence may briefly show a
worker's last recorded state while the coordinator is down.

## Worker behavior while the coordinator is unreachable

- The request wrapper uses a five-second socket timeout by default. Connection
  refusal can fail sooner. Continuous workers sleep two seconds after handled
  transport failures and non-503 server errors, then poll again. On HTTP 503
  they use bounded Retry-After (one to five seconds, fallback two). An empty
  poll sleeps one second. The one-shot worker surfaces errors instead of
  running this reconnect loop.
- While computing, protocol 2 workers renew at roughly one third of the lease.
  Renewal requests use at most the remaining locally budgeted time and at most
  five seconds. Transport retry delay is 250 ms, clipped to that budget. The
  worker updates its conservative monotonic deadline only when renewal is
  acknowledged. A renewal committed with a lost reply may keep the lease valid
  at the coordinator after a worker has abandoned it locally.
- On renewal rejection or exhaustion of the local budget, publication is
  abandoned. Synchronous computation can finish locally before the worker
  resumes polling. If compute finishes and the worker has not abandoned it,
  the worker stops the heartbeat, waits for it to exit, then attempts finish.
  The coordinator still checks the deadline on arrival.
- `/finish` retries the identical request on 503 (up to three sends total).
  A transport exception such as a dropped connection exits the finish loop.
  The outer loop backs off and polls. It does not replay the retained result.
  If an uncommitted finish left a live lease, the same worker may reclaim its
  existing lease and recompute. If finish committed, the task is terminal and
  is no longer claimable. The server can acknowledge an exact replay, but the
  stock worker does not make that replay after a dropped response. The Step 2
  stock-worker replay criterion therefore has a known gap from code inspection.

## Crash windows and expected restart outcome

Each pre-commit hook must run after the nominated writes and before the SQLite
transaction exits. Each post-commit hook must confirm commit has returned and
run before HTTP headers are sent. A hook marker establishes arrival at the
boundary. Its timestamp does not by itself establish persistence.

| Boundary | Expected after process SIGKILL | Loss or duplication risk |
|---|---|---|
| Batch submit before commit | No batch, links, jobs or transactional audit effects from that request survive. | The uncommitted submission is absent by design. It must be accounted for separately from committed work. |
| Batch submit committed, before reply | Batch, links and jobs survive together. The owner may never receive the generated ID. | No submission idempotency key. A blind retry can duplicate the logical batch. Reconcile unique fixture labels and input digests first. |
| Claim before commit | Previous job state and attempt remain, with no partial assignment or claim event. | No persisted grant from the interrupted write. A queued or already expired job stays eligible for a compatible worker. |
| Claim committed, before reply | Assignment, deadline, attempt, and event survive. A compatible repeat claim by the same worker can return that lease while valid. | Other workers cannot replace a valid assignment. The job can appear idle until the original worker retries or expiry permits handoff. |
| Renew before commit | The previous expiry survives. | Work can be reassigned after the old deadline. A process kill does not itself revoke the grant. |
| Renew committed, before reply | The updated expiry survives subject to the stored cap. | The worker still uses its last acknowledged local deadline, so it can abandon while the coordinator keeps the grant temporarily. |
| Finish before commit | Neither the new outcome nor its terminal event survives. | The prior running task can be resumed or reassigned. A worker may have to recompute. |
| Finish committed, before reply | Outcome, terminal event, and transactional audit effects survive together. An authenticated exact replay can return HTTP 200 without repeating the effect. | The worker may not learn the outcome from its first attempt. Stock transport handling does not retry the exact finish. |
| Transaction-history append before commit | Audit trigger rows roll back with their associated state changes. After commit they survive with those changes. | No separate append gap in this mode. Missing effects still require comparison with an external manifest and client observations. |
| Serialized history append after DB commit | A request record may be absent, partial or complete depending on when the process dies. The corresponding committed job state can survive. | Use a separate diagnostic run for this file append. Preserve the interrupted segment and use a fresh path after restart. A truncated observer file is not proof of a lost task. |

For a process crash the OS and its filesystem cache remain. With all SQLite
files retained, committed transactions are expected to be visible after
restart and incomplete transactions to be discarded. With WAL and
`synchronous=NORMAL`, commit need not sync the WAL to durable storage.
An OS crash or power loss can therefore remove recent committed and even
acknowledged transactions. Disk/media corruption, file loss and filesystem or
storage guarantees are outside this campaign. File append before an HTTP
response gives a reader ordering point, with no power-loss durability claim.

Within this process-crash model, the expected risks are temporary ineligibility
until expiry, repeated computation, and duplicate logical batches if the owner
retries blindly. A committed task can remain waiting if clocks jump, there is
no compatible worker, or recovery never restores successful requests. A run
with a retained healthy DB, bounded outage and compatible polling workers
that fails to drain by its declared deadline is a failure. A missing
acknowledged task, corrupt output, or repeated accepted effect is also a
failure. No rerun should replace its evidence.

## Proposed smoke harness and review gates

1. Start an isolated loopback coordinator, temporary database and fresh owner
   token per seed. Use 10–20 checksum tasks, 3–6 independently paired worker
   processes and short test leases. Retain the same files, workers, credentials,
   address and config through restart. Print each seed before launch. Record
   full source revision, harness revision, machine, OS, SQLite, lease, worker
   count, seed-to-boundary mapping and timeouts. Use gates to place a kill and
   seeds to choose the fixture and schedule. OS interleaving can still vary.
2. Put all pause and readiness instrumentation in a benchmark-only launcher.
   Block at a labeled boundary and signal the driver out of band. Kill only
   the coordinator PID, verify its SIGKILL exit, then restart it against the
   existing SQLite files. Apply a deadline to every gate and run. If the gate
   is missed, record a harness failure instead of counting a boundary hit.
   Use a single driver monotonic clock for elapsed timings and correlated
   request observations. Do not modify lease or acceptance logic.
3. Persist concurrent audit effects inside SQLite. The existing
   `transaction_history.enable` only handles a fresh queue and creates its
   table unconditionally. A benchmark-only resume path must verify the
   existing schema, keep old audit rows and sequence, and reinstall temporary
   triggers on new connections before serving. Validate the first
   post-restart sequence and explicitly exercise a kill after an audit
   trigger inserts but before commit. Serialized file history is a separate
   diagnostic because the server forbids enabling both modes at once.
4. Keep an external manifest of submission intent, unique labels, inputs,
   known acknowledgements and interrupted calls. After any uncertain submit,
   reconcile by label, digest, and batch membership before a new submission.
   Independently compare persisted input and SHA-256 output, check one
   terminal row and one terminal event per expected task, and run the
   Phase 3 checker in drain mode against a committed export. It checks
   increasing attempts and valid lease transitions across restart.
5. Capture client observations separately. SQLite history cannot establish
   what HTTP bytes a request received, what was rolled back, or what an
   unchanged replay returned. Compare request timestamps, process liveness
   and first successful normal worker request after kill. Check retry spacing
   against the applicable poll, transport and 503 behavior. Exclude driver
   health probes from the recovery latency metric and record spawn/readiness
   timestamps separately.
6. Run an exact finish replay probe to test the server's idempotent HTTP
   acknowledgement after a lost reply. Separately observe stock worker
   behavior for that same failure. The probe does not stand in for a worker
   retry. To make the stock worker retry criterion pass would require a
   separately reviewed worker change. Report the gap before making such a
   change.
7. Use 10 printed seeds for the smoke gate. Cover the distinct placement
   points in the table, combining an audit append point with a write
   boundary where applicable. Preserve raw histories for at least two seeds,
   plus any failure, and record each boundary hit. A missing or wrong result
   stops the campaign. Retain the seed, raw logs, DB and WAL, and earliest
   failing checker prefix or smallest relevant manifest/snapshot comparison.
   Diagnose before any rerun. Rerun the full existing suite and a recorded
   Phase 3 checker fixture after each change.
8. Stop after the smoke report. With later approval, pair each crash run
   with an uninterrupted control using the same input/worker configuration.
   Report runs and actual kills by boundary, min/median/p95/max downtime
   from kill to first accepted worker request, and paired completion delay
   from the same workload start marker. List seeds, hashes, machine and
   spread. Use mutations with observable consequences. An early success
   response followed by a pre-commit kill can expose an acknowledged outcome
   missing after restart. Weaker power-loss durability may be equivalent for
   this SIGKILL-only workload and cannot be validated as power-loss coverage.

Step 1 stops with this document. The harness, smoke run, full run, merge and
tag are behind their respective review gates.

### Approved smoke additions

Use a gated short restart with a still-valid lease and acknowledged renewal,
and an outage that exceeds a captured expiry. Count completed computations
that never supply the accepted terminal result, separating them from tasks
that began but did not finish locally. Include a repeated-kill seed with a
startup kill before the listening socket opens. The full campaign requires
at least ten observed kills per main boundary.

With the hook variable unset, the launcher delegates directly to normal
startup. Verify this and run the full suite. Use equal one-minute windows
for one and eight workers against main, record the spread and environment,
and report observed throughput without treating one window as an equivalence test.

Inject an acknowledged finish that skips commit in a disposable mutation
probe. The outside acknowledgement manifest must catch its absence before
workers can recompute it. A storage-sync mutation is outside this process
failure experiment. The checker must accept a genuine restart-spanning
history and reject a copy with a corrupted post-restart attempt. Observe
the stock worker after a dropped finish reply, then probe exact replay
separately. Propose any worker retry change separately for review.

### Approved full campaign

The driver pairs each crash trial with an uninterrupted control using the
same seed, files, lease duration, worker count and compute delay. It
alternates whether crash or control runs first. It schedules five short
and five long outages per main write boundary, and separate audit and
repeated-startup cohorts. In the repeated cohort it kills the original
process at a committed claim, then kills a replacement before listen.
Ten long trials use the stock 20-second lease. The finish-after arm
repeats the same ten seeds with the stock worker and its own controls.

Worker traces bracket each finish at the kill, count transport failures
overlapping that boundary and identify identical retries by the exact
payload and worker. The report states how many of those retries return
200 or 409. Wasted-compute ratios normalize the run's total wasted
computations by the number of disconnected finishes for that kill.

The hooks-off comparison uses sequential A,B,B,A,A,B windows per worker
count, pairing the stock and patched versions by workload seed. The full
chart-free results report distinguishes time to listening, time to the
first coordinator-recorded worker response decision, worker retry gaps,
and completion delay relative to each uninterrupted control.
