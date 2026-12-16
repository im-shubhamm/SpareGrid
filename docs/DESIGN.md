# SpareGrid failure model and design

This document describes the current lease protocol and its verification. The prior failure model is available at
`pre-phase2`. The regression suite runs with `python3 tools/run_tests.py`.
It uses temporary loopback HTTP servers and SQLite databases.

## Components and messages

| Component | Responsibility |
|---|---|
| Owner CLI and dashboard | Submit tasks and batches, issue one-time invites, read status, cancel unfinished tasks, and revoke workers. |
| Coordinator | Authenticate requests, assign leases, accept results, and return status. One threaded HTTP process serves the pool. |
| SQLite | Store jobs, worker credentials and presence, leases, attempts, results, and activity events. Writes are transactional. |
| Worker CLI | Pair, poll for supported task kinds, compute on the worker, and submit a result or failure. |

1. The owner submits task inputs. A batch and its task links commit in one
   transaction. A worker redeems an invite for a worker credential.
2. A worker calls `/claim` with its supported kinds and availability. The
   coordinator checks eligibility, then rechecks it under the writer lock
   before assigning a lease. The assignment, attempt increment, and
   activity event commit together. A worker with an unexpired claim does
   not receive another task.
3. Polling also updates presence. Unchanged presence is refreshed at most
   once every three seconds. A pause or capability change is eligible to
   update on the next request. A local pause takes effect at the next poll
   and leaves work already in progress alone.
4. The stock worker calls `/renew` about every third of the advertised lease.
   A renewal extends expiry on the coordinator's clock, up to five minutes
   from the original claim. On 401 or 409, or when a renewal cannot be
   confirmed before the worker's conservative retry deadline, the worker
   abandons publication. A synchronous workload may take time to return
   before that worker can poll again. The coordinator can reassign at expiry.
5. The worker calls `/finish` with the job ID, lease ID, attempt token, and
   outcome. Protocol 2 requires a positive integer attempt on renew and
   finish. Protocol 1 workers may omit it and remain fenced by the opaque
   lease ID. Claim replies advertise protocol 2 and include both tokens. The
   coordinator atomically checks the active lease and stores the outcome
   with its terminal event. An identical accepted completion replay
   returns success without another event. Other stale completions get
   HTTP 409 when the worker remains authorized.
6. Expired work becomes eligible on a later compatible claim. There is no
   background process that rewrites expired rows. Status reports an expired
   running task as queued. Unpair revokes the credential and expires the
   worker's active leases in one transaction. Requests authenticated after
   revocation get HTTP 401. Task assignment rechecks revocation under the
   writer lock, and the expired lease prevents a late finish or renewal.

## Failure model

| Fault | Current behavior and limits |
|---|---|
| Worker crash or slow worker | A compatible worker can reclaim after expiry. The first worker may keep executing if merely slow, but its expired lease cannot commit. |
| Delayed, dropped, or duplicate requests | Expiry and lease validation protect stored results. Identical finish replay is idempotent. A repeat claim retrieves an existing compatible lease after a lost reply. The worker retries the same completion on HTTP 503. A protocol 2 worker also retries an identical finish after a transport error while its last confirmed monotonic lease budget permits. HTTP 401 and 409 stop completion retries. A lost batch acknowledgement can leave a committed batch, so the client must reconcile before submitting again. |
| Worker partition | The worker cannot reach the coordinator. Its lease can expire and be reassigned. Upon healing, a stale finish cannot overwrite the accepted result. The worker may keep computing during the partition. |
| Coordinator process crash and restart | The design persists assignments, results, and deadlines in SQLite. A restart on the same healthy database can use persisted state and deadlines. The Phase 5 harness exercises named write boundaries under injected SIGKILL on one machine with the database and WAL retained. |
| Database loss, disk corruption, host power loss | No replicas or failover coordinator exist. WAL and synchronous NORMAL support process-crash recovery, but an acknowledged transaction can be lost after power loss or OS crash. No zero-loss promise applies to those faults. |
| Byzantine workers, clock attacks, multiple coordinators | Outside the supported model. Paired workers are trusted to return correct results. Coordinator wall-clock jumps can shift lease behavior. A second coordinator against the same or a copied database is outside the deployment model. |

## Guarantees and liveness

- **At most one accepted terminal outcome per task.** The conditional update
  requires the running state, current worker and lease, the current attempt
  for protocol 2, and a future
  deadline. The terminal event is part of the same transaction. Identical
  replies can return success more than once, with one stored outcome and one
  event. The same work may execute multiple times.
- **Retryable execution.** A committed, nonterminal task remains eligible
  for an attempt after expiry or revocation. Under a reachable coordinator,
  a healthy retained database, continued polling by compatible workers,
  and enough time for a successful attempt, it can complete. Cancellation,
  permanent workload failure, sustained resource exhaustion, and repeated
  disruption fall outside that liveness statement. Submission itself has
  no submission idempotency key.
- **Tasks longer than the lease.** The initial deadline is 20 seconds.
  Healthy heartbeats let a task run beyond its first deadline, within its
  five-minute budget. Expired finishes are rejected even if there has been
  no newer attempt. An identical replay of an already accepted completion
  can still return success. Lease validation fences coordinator writes.
  External side effects require their own fencing.

## Clock authority

The coordinator uses its own wall clock (`time.time()`) for lease
decisions. Worker requests never supply a lease timestamp. Persisted wall
clock deadlines can survive process restarts and are sensitive to host
clock corrections.

| Where time is used | Purpose |
|---|---|
| Invite creation and redemption | Delete expired invites, set invite expiry, and accept only an unexpired one-time code. |
| Claim read probe and assignment | Compare active and expired leases, timestamp presence, and set the new deadline. The writer uses a fresh time after acquiring its transaction. |
| Presence refresh and dashboard overview | Throttle unchanged presence updates and mark workers offline after eight seconds without a recent update. |
| Renewal, finish, and revocation | Check lease validity and extend it, fence terminal updates, or record revocation and expire held leases. |
| Status reporting | Render expired running tasks as queued and exclude expired leases from busy-worker summaries. |
| Task activity writes | Timestamp claim, reassignment, cancellation, and terminal events. Event sequence identifies insertion order. |
| Worker monotonic clock, sleeps and load checks | Pace renewal attempts, polling, backoff, and availability. These affect when the worker asks for work, never whether a lease is valid. |

## Known limitations and evidence boundary

There is one coordinator and SQLite permits one writer at a time. Lease
IDs are random opaque tokens. The attempt counter is the protocol 2 fencing token. The batch activity view has a
history limit and is not an exhaustive trace of rejected requests. Owner
submission retries require explicit reconciliation, and SQLite persists the renewal cap for new claims. Claims already active
when migrating the database may finish before their original deadline and
are not eligible for renewal.

The regression suite exercises expiry and reclaim, stale HTTP 409,
concurrent claims by eight workers, pause, revocation, idempotent finish,
HTTP 503 under SQLite contention, lost claim replies, heartbeat renewal,
renewal limits, and a SIGSTOP/SIGCONT worker with a stale lease. General network faults, external-side-effect fencing, and multi-host
guarantees require separate evidence. The Phase 5 process-crash model
is described below. The README's existing recovery wording reflects
lease expiry and reassignment. Its recorded AWS replay describes multiple
worker processes on a single Mac, and its GitHub Actions drill describes a
Mac and a hosted runner.

Finish transport retries use a fixed 250 ms delay with no jitter. The
worker retains a completion only in memory and can discard it when its
last confirmed lease budget is exhausted. The heartbeat is joined before
finish starts, so no further renewal extends that budget during retries.

## Phase 3 history audit

Set `SPAREGRID_HISTORY` to a new file path to enable an append-only
history for lease operations and the supporting submission, cancellation,
and state snapshot records. Request rows include the coordinator's checked
clock value when an operation reaches a lease decision, status and
acceptance, task and worker IDs, and the lease and attempt where available.
Expiration records are derived from persisted deadlines when the next
observed request starts. The log excludes bearer tokens and input bytes.
With the variable unset, the regular threaded HTTP handler is used.

The audit wraps observed requests with a lock and compares their database
snapshots to order request effects. It is a diagnostic mode for a fresh,
single coordinator and changes request concurrency. Existing concurrent
claim tests use the normal handler. A log is not a transactional outbox.
A coordinator crash between commit and append can leave a gap, and restart
requires a new history. Histories must remain private because they contain
lease IDs.

The checker tracks committed tasks, duplicate terminal effects, increasing
assignment tokens, ownership, expiry and revocation. An identical terminal
replay can acknowledge the existing result and leaves the terminal event
count unchanged. Protocol 1 requests may omit the attempt token and are
checked by lease identity. A final snapshot reconciles the replayed state
with the database. The `--require-terminal` flag requires the workload to
drain; without it, queued and legitimately running work may remain. This
checks a recorded execution, rather than proving future liveness.

```sh
python3 tools/run_tests.py
python3 tools/randomized_history.py benchmarks/phase3/fresh --seed 73001 --runs 200
python3 tools/check_history.py benchmarks/phase3/fresh/73001/history.jsonl --require-terminal
```

Each seeded run independently recomputes the checksum. The harness stops
at the first violation and keeps the seed, server history and worker logs.
The fault runs use subprocesses and short leases on one machine. Their
deadlines are separate from the stock 20-second recovery measurements.
Network fault injection, coordinator crash recovery, and multi-host
execution remain outside the Phase 3 campaign.

### Audit acknowledgement and recovery measurements

For every observed operation, the coordinator appends and flushes the
history records before sending its HTTP reply. The reply provides a
synchronization boundary for the driver. It does not promise that the file
would survive host power loss. On successful claim records,
`protocol_version` is the version advertised in the claim response.
`request_protocol_version` records the request field or its legacy default.
Other records use the request version in both fields.

The stock 20-second recovery benchmark on `phase2-v1` used prescribed
crash checkpoints. The mid-compute crash followed observation of a renewal.
The after-compute crash followed a fixed compute delay that allowed a
renewal. These crash placements concentrate time remaining on the lease.
A task becomes eligible for another claim no later than one lease period
after the last renewal, subject to a stable coordinator clock. Observed
reclaim also depends on the next compatible worker poll and request
processing. A crash just before the next renewal generally leaves less
lease time than a crash just after one. These measurements describe the
specific fault schedule and should not be used as a speed claim.

### Concurrent transaction audit

For a fresh diagnostic database, set `SPAREGRID_TRANSACTION_HISTORY=1`
instead of `SPAREGRID_HISTORY`. The concurrent mode uses the regular
threaded handler and per-connection temporary SQLite triggers. Job changes,
revocations and terminal events write history rows in the same SQLite
transactions as their effects. A monotonically increasing SQLite sequence
orders committed effects. Export reads those rows and the final job
snapshot in one read transaction after the workload drains.

The transaction checker verifies that the database follows the recorded
history, assignment tokens increase, an unexpired assignment cannot be
replaced, and terminal effects and terminal events are paired exactly once.
For committed renewals and finishes it checks the request identity, current
attempt and lease, revocation state, and coordinator decision time. The
driver separately recomputes each checksum and checks the HTTP results of
stale and duplicate finish probes. Transaction history alone cannot observe
rejected, rolled-back, or state-preserving requests, including successful
idempotent replays. Serialized request history retains those outcomes. Separate HTTP
observations are required to check their response status in concurrent mode.

Both modes caught all five targeted mutations across the same 60 seeds per
mutation. The concurrent checker detected the committed effects of an expired
finish, a wrong lease ID, a premature reassignment, an expired renewal, and
revocation that left an active lease at the snapshot. See the
[results and minimal failing prefixes](../benchmarks/phase3/CONCURRENT-POWER-CHECK.md).
These probes do not demonstrate that transaction history can validate a
rejected request or an idempotent reply that writes nothing.

The concurrent mode leaves reads and HTTP requests free to overlap. SQLite
still serializes its own writes, and the audit triggers add work to those
transactions. The seeded inputs and fault schedules are reproducible; OS
thread interleaving and handoff order can vary. The tests use short leases,
single-machine loopback, and opted-in workers. Network faults, coordinator
crash recovery, and multiple hosts remain untested.

```sh
python3 tools/mutate_history.py /tmp/sparegrid-power-new
python3 tools/concurrent_history.py /tmp/sparegrid-concurrent-new --seed 74001 --runs 100
python3 tools/check_history.py /tmp/sparegrid-concurrent-new/74001/history.jsonl --require-terminal
```

## Phase 5 coordinator process crash

The crash harness runs the normal threaded HTTP handler with optional
benchmark-only write gates and records committed changes in SQLite.
It kills the coordinator with SIGKILL on a single machine, starts a
replacement on the same loopback address, and retains the database,
WAL, paired worker processes and credentials. It measures OS-process
failure while the OS and storage remain running. Power loss, OS crash,
disk corruption, general network faults and multiple hosts are outside
this campaign.

A crash before commit leaves the prior transaction state. A finish
committed before a dropped reply may be acknowledged by an identical
authenticated retry without a second terminal effect. The worker uses
the latest acknowledged lease deadline to bound that retry. A reply
that never arrived can still leave an owner batch committed, and there
is no submission idempotency key. Reconcile the original submission
before retrying its POST.

The checker validates ordered committed effects and reconciles the final
snapshot, while an independent input manifest checks outputs and the
driver monitors acknowledged results and HTTP errors. Transaction
history alone cannot reveal a dropped reply or an idempotent response
that changed no row. The serialized request observer can miss a file
append if the process dies after database commit. The separate
serialized append probe checks that window.

The [full campaign](../benchmarks/phase5/FULL-RESULTS.md) compared 106
patched crash trials with matched controls across the eight write
boundaries, the transactional audit append, and interrupted startup.
It validated 1,518 checksum outputs on one machine. The fault model and
evidence do not extend to losing the storage device or its OS buffers.

## Worker and client limitations

No supervisor restarts a dead worker. A coordinator can commit invite
redemption before an unusable pairing reply arrives. The invite is then
consumed and the client needs a new one. Pairing publishes credentials
with an atomic hard link and requires a filesystem that supports links.

Claim reply validation decodes the input once before the worker decodes
it for execution. The checksum-sized checks did not isolate a measurable
cost for that extra decode. Persistent bad replies can keep a long-lived
worker polling with backoff indefinitely. Retries for an individual renew
or finish remain bounded by the last confirmed lease budget.

## Loopback network fault coverage

The [Phase 4 campaign](../benchmarks/phase4/NETWORK-FULL-REVIEW.md)
exercised delayed, malformed and lost HTTP replies, request stream cuts,
worker partitions, duplicated requests, slow request bodies and injected
worker clock steps on one machine. Concurrent audit verifies committed
transitions and serialized audit adds request response evidence. Proxy
traces and the acknowledgement manifest cover client observations that
committed state alone cannot establish. The peer-progress assertion for
slow request bodies applies to concurrent audit because the serialized
observer holds its request lock while reading the body.

The campaign covers local injected faults. Real WAN behavior, multiple
physical hosts, coordinator wall-clock jumps and external side effects
remain outside its guarantees.


## Optional PostgreSQL coordinator failover

The default SQLite pool retains its single-process architecture. The
opt-in PostgreSQL topology routes one HTTP endpoint to two coordinator
processes. Both coordinators use one PostgreSQL primary for task leases,
attempts, results, credentials, revocation, and terminal events. Worker
and job row locks uphold repeat-claim behavior, and the proxy forwards
each request once so client retry rules govern ambiguous replies.

The [Phase 7 campaign](../benchmarks/phase7/FULL-RESULTS.md) tested loss
of either coordinator process on one physical machine, with the primary
and proxy available. It also tested a controlled primary stop and restart
as a distinct outage scenario. The optional PostgreSQL audit records
committed transitions. Proxy observations and the acknowledged-outcome
manifest provide evidence about rejected requests and replay replies.
The primary and proxy remain shared failure points. Database promotion,
physical-host or VM failover for this topology, and external side
effects are outside the measured scope.
