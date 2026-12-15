# Phase 4 plan for network and partial failures

Base is main at `phase5-v1`, commit
`3bf458e18346edfe6cb6bebfe23cfb6422152723`. This is a design and review
gate. Fault runs and performance measurements have yet to start.

## Fault injection and controls

Run a benchmark-only, HTTP-aware TCP forwarding proxy on loopback between
worker processes and a real coordinator backed by a fresh SQLite database.
Use disposable credentials and distinct proxy listeners per worker so a
partition affects only the nominated worker. Send owner and verifier traffic
directly to the coordinator. The proxy parses enough HTTP framing to identify
the route and request boundaries, then forwards original bytes. Use the
same topology in the uninterrupted control with faults disabled. The
hooks-off comparison separately verifies direct, uninstrumented startup
with the patched worker. No proxy, fault rules or clock shims load in the
normal product path.

Seed inputs, worker counts, request ordinals, jitter and fault offsets.
Gate on observed lifecycle events such as a claim commit or completed
compute, instead of relying on sleep alone. Print each seed before launch.
Log seed, audit mode, worker, route, request ID and copy ordinal, job and
attempt when known, bytes forwarded by direction, fault start/end,
injection checkpoint, upstream status and client-visible outcome. Use one
host monotonic clock for interval records. Redact bearer credentials and
payload contents. Keep scheduler interleaving and realized timing in the
trace because a seed alone does not reproduce OS scheduling.

For a request cut, block forwarding or close with a verified TCP reset
after a chosen byte offset. A byte-stream blackhole models a drop as seen
by the application. It does not reproduce individual IP packet loss or
TCP retransmission. For a lost response, forward the complete request,
read the upstream response through its declared end, and discard it
before the client receives reply bytes. Verify commit from database
evidence where the endpoint is expected to write. Distinguish this
from a response truncated after partial delivery.

Create short and long arms per scenario. Use the worker's last confirmed
monotonic lease deadline at fault onset when a lease is known. For a lost
claim, the worker has no confirmed budget, so use the coordinator's
persisted lease expiry and label that proxy for the budget explicitly.
Record planned fault duration, realized duration, budget at onset and
whether healing was before or after that deadline. Record coordinator
expiry separately when a renewal commits but the worker does not hear
back. For repeated jitter, report per-hit timing as well as the
classification of the full fault window. For the slow-worker case use
compute duration relative to the initial confirmed budget, then track
extensions. For clock skew apply the skew for windows on both sides of
the relevant budget and keep skew magnitude distinct from exposure time.
For duplication/reordering use the duration until the delayed copy is
released. Do not silently reclassify or drop schedules that miss their
intended arm. Keep and report missed gates and observed classifications.
A fault that outlasts the worker's budget cannot be recovered by a retry
within that budget. Report both arms separately, including controls and
negative probes.

## Scenarios and decision checks

| Scenario | Expected behavior and condition | Evidence and violation check |
|---|---|---|
| 1. Delay and jitter on claim, renew and finish | Requests arriving within a valid lease can progress. Delay beyond the relevant budget may cause abandonment or reassignment. An exact replay of an already committed finish may return success even after expiry. | Exercise each endpoint separately. Correlate proxy delays, deadlines and client decisions with the persisted lease and event history. Flag assignment before expiry, stale acceptance or an incorrect output. |
| 2. Stream drop and reset mid-request | An incomplete request cannot commit a partial state change. A retry can recover while the relevant lease is valid. A complete delivery followed by a reset belongs to the uncertain-response case. | Verify the cut offset and incomplete upstream delivery. Compare database snapshots and endpoint history before releasing retries. Reconcile acknowledged outcomes and final results. |
| 3a. Committed claim, lost response | A repeat compatible claim by the same authenticated worker while the grant remains valid should return the same job, lease and attempt. If expiry comes first, a later grant has a higher attempt. | Record the discarded upstream identity, repeat identity, persisted expiry and claim time. Assert equality inside the lease and check reassignment against expiry. Measure stall from suppression of the response to the first claim reply delivered for that task, identifying replay versus new claim. |
| 3b. Committed renew, lost response | SQLite can retain the extended expiry. The worker keeps its last acknowledged deadline, retries on transport errors while budget remains, and may abandon locally even while the coordinator still sees a live lease. | Verify the committed expiry advanced, the worker's deadline did not advance without an acknowledgement, and the lease was not reassigned before coordinator expiry. Check valid follow-up renewal or abandonment and eventual drain. |
| 3c. Committed finish, lost response | With remaining budget, the patched worker should resend the identical payload and receive acknowledgement for the stored result. If the budget expires, the original committed result still stands. | Record actual client retries separately from diagnostic replay. Verify job, worker, lease, attempt and result equality. Require one terminal outcome and one terminal event, and reconcile the stored checksum against the manifest. |
| 4. Partition after compute and before submit | Keep the target finish behind a benchmark gate. A short interruption can preserve ownership. For the long arm, allow a different worker to claim the task, then deliver the original late finish using the still-authorized worker identity. It must receive HTTP 409. | Confirm compute completed before partition, and a higher attempt was committed before the late delivery. Observe the real worker path. If it abandons without sending, use a separately labeled stale-finish probe for HTTP 409. Flag any stale outcome or event. |
| 5. Slow worker with working heartbeats | A worker can finish beyond the initial lease when successful renewals extend its deadline. Keep the task within the coordinator's renewal cap. | Show the same lease and attempt across renewals, compute beyond the initial deadline in the long-compute arm, no handoff, correct output and one terminal event. The shorter-compute arm is the comparison. |
| 6. Zombie worker partitioned past expiry | A partition longer than its confirmed budget prevents further valid renewal and the worker must suppress publication. Healing before the deadline can allow continued work. | Keep compute running across expiry and observe the real heartbeat and finish paths after healing. Assert no renewal or finish request from the stale attempt after local abandonment and no accepted stale effect. Use a separate old-lease probe to check coordinator rejection. |
| 7. Worker wall-clock skew of +10 and −10 minutes | Worker wall time should not change lease budget calculations or server expiry decisions. Worker monotonic time and coordinator wall time stay real. | In the worker process only, offset the wall-clock accessor with a benchmark shim. Verify the offset and unchanged monotonic clock, then compare the outcomes and deadline checks with matched unskewed controls. This tests application behavior under the modeled offset, with no claim about machine-wide clock changes or TLS. |
| 8. Duplicated and reordered requests | A compatible repeat claim returns its active lease. Identical finishes can acknowledge the existing outcome. Late renewals and finishes from a superseded lease cannot change a newer attempt. | Record the actual upstream order and every reply for original and duplicate requests, including renew held until after finish or reassignment. Validate increasing attempts, stale fencing and one terminal outcome and event. |

## Known gaps and measurements before tuning

- A lost claim reply can stall a task while the worker falls back to its
  poll loop. If it reconnects in time, the active grant can replay. If it
  reconnects after expiry, a new attempt is required. Measure the
  stall and distinguish both paths using actual grant identities.
- The patched finish transport retry uses fixed 250 ms spacing without
  jitter within the last confirmed lease budget. Phase 5 recorded 117
  unsuccessful retries in five long finish-after outages at worker
  commit `dba97f62f3068682c393f1da1646b7ca02e87dfb`. That count belongs
  to the prior campaign, not a Phase 4 result.
- Renew transport errors use fixed 250 ms spacing, clipped to the
  confirmed deadline. A successful reply can advance that deadline.
  Lost replies can leave coordinator expiry and the worker deadline
  different. Record both; measure actual renew spacing and stop time.
- For each affected worker and endpoint, report attempted requests per
  second during the realized fault window. Count client attempts and
  actual coordinator deliveries separately. Include requests blocked at
  connection establishment using worker transport logs correlated to
  proxy traces. Log HTTP response classes, transport failures and attempt
  spacing. After healing, record the first request gap and count requests
  per worker and in aggregate in the first one-second window and the
  busiest 100 ms bin within that window. Use the corresponding matched
  control interval and report spread by scenario and duration.
- Measure fault-end to target task completion using the observed end
  and terminal event. Report already-committed-at-heal separately rather
  than treating it as a positive recovery interval. Report fault duration,
  paired completion delay, claim stall and retry load independently.
  Evidence review precedes any decision to change backoff or jitter.

## Verification and review gates

Use 10–20 jobs, 3–6 worker processes and short leases in the smoke run.
For every seed and scenario, run both Phase 3 audit modes in separate
matched executions. The modes are mutually exclusive in the product and
serialized audit changes concurrency. Keep each trace, use the same seed
and fault policy, and compare invariants without assuming identical order.
The acknowledged-outcome manifest is independent of either audit mode.
It compares every recorded client acknowledgement with durable state.
Proxy logs establish dropped replies and request copies that committed
history alone cannot observe.

Check exactly one terminal outcome and event per submitted task, no lost
or stuck task, increasing attempts, acknowledged results matching the
database, independent checksum recomputation and zombie non-publication.
Reuse the Phase 5 waste categories: same-lease repeats, expired without
finish, rejected, and disconnected-and-unaccepted. Reconcile against
completed computations minus accepted results and retain any residual
as a measurement discrepancy. Preserve seeded traces and the shortest
failing checker prefix, or the smallest manifest/database mismatch.
Stop on duplicate, lost, corrupted or double-accepted results and
diagnose before rerunning.

After plan approval run five smoke seeds per scenario and preserve raw
histories for at least two scenarios. Exercise all endpoint variants
and both duration classes. Stop for review. After separate approval,
run at least 50 seeded runs per scenario with matched uninterrupted
controls, including a stock 20 s lease subset. Report commit hash,
machine, sample sizes, seeds and spread by scenario, duration and audit
mode. Use the full regression suite and both existing checker fixtures
after each change. Run hooks-off sanity with the patched worker.

Use isolated mutants one at a time in disposable copies. In scenario 3c
or 8, an exact finish replay must acknowledge the stored outcome, so
removing idempotency should break the replay assertion. In scenario 4 or
8, accepting a superseded finish should fail fencing or terminal checks.
In scenario 3a, returning a new lease on repeat should fail identity
equality or the active-lease invariant. In scenario 6, allowing an
expired lease to renew should fail the expiry or stale-response check
when a delayed old-lease renewal is released. Record which check catches
each mutation, preserve any miss as a finding, and revert every mutation.
Bring a real bug and its evidence to review before changes to lease,
fencing, claim or acceptance behavior.

## Approved smoke additions

| Scenario | Expected behavior | Evidence and violation check |
|---|---|---|
| 9a. Partial response delivery | For claim, renew and finish separately, send a valid response prefix and close before its declared length. The worker should survive and follow the corresponding lost-response behavior within its budget. | Record declared length and actual forwarded bytes. Verify process liveness, bounded retries, lease identity and one terminal effect per task. Distinguish a framing failure from a complete HTTP response with invalid JSON. |
| 9b. Malformed HTTP response body | Inject HTML on HTTP 502 and 504, an empty HTTP 200, and HTTP 200 with truncated JSON whose declared length matches the invalid body. A worker should treat these failures as transport errors, survive, and retry within budget. | Log status, fault variant and upstream outcome. Require clean worker logs and living processes, and verify the same claim, renewal and finish invariants as for lost responses. Test endpoint variants explicitly. |
| 10. Slow request sender | Trickle a request body byte by byte while unrelated workers claim and finish. The coordinator must not hold a SQLite writer lock while waiting for the rest of the body. | Gate after headers and before the last byte. From a separate connection, time a successful `BEGIN IMMEDIATE` and roll back while the target body is still incomplete. Correlate that probe and other workers' successful claims and finishes with byte-forward timestamps. Measure writer acquisition and unrelated worker endpoint latency against the matched control. A lock probe samples the gated window, so it is supplemented by checking the request read and transaction boundaries. |

Every trial checks all workers are alive at its end and scans their logs
for unhandled exceptions, including exceptions on background heartbeat
threads. Stop immediately on a worker crash or an integrity violation.
Persist the proxy log, worker stderr, seed, audit evidence and shortest
relevant history prefix. A crash can occur with a valid history. In that
case report the prefix that establishes the last affected state and use
the process evidence to diagnose the failure. Run the malformed-response
case early so a parser failure is surfaced before expanding the campaign.

Prefer proxy gates. Where a compute or clock checkpoint needs a worker
hook, keep it benchmark-only, preserve its absence with hooks off, and
repeat the hooks-off check with the patched worker. For scenario 7, a
disposable mutant uses the worker wall clock for lease budgeting. Apply
a clock step after the mutant establishes its deadline, in both
directions, and check for premature abandonment or past-budget sends
against the independent monotonic trace. A constant offset from before
both samples may cancel and is insufficient as a negative control.
Coordinator wall-clock jumps remain a documented limitation outside
these tests.

Set the retry-tuning gate before the first fault run. Consider a change
only if a post-heal burst causes extra HTTP 503 or SQLite lock errors
above a matched control, or unrelated workers' p95 request latency
exceeds both twice the matched-control p95 and that p95 by 50 ms, in
at least two paired seeds within the same endpoint and duration cell.
Verify timing correlation with the burst before proposing a change.
No tuning is authorized purely on the basis of retry volume.

Full-run target for scenarios 1 and 3 is at least 15 concurrent runs
per scenario × endpoint × duration cell. Each other scenario needs at
least 50 concurrent runs, with variants and both duration classes
represented. Record a count table by scenario, endpoint, variant,
duration and audit mode. Concurrent audit is primary. Run and label
a separate serialized subset of about 20 per scenario. Smoke still
requires five seeds per scenario and both duration classes where
applicable, with both modes run separately per seed unless the stop
rule is triggered first.

### Seed 77001 diagnosis and approved regression scope

Smoke started on `3bf458e18346edfe6cb6bebfe23cfb6422152723` and stopped
at seed 77001 when an empty HTTP 200 claim reply crashed the worker.
Zero smoke trials completed. The pre-fix trace and affected history
remain unchanged in [the stop report](../benchmarks/phase4/SMOKE-STOP.md).

Extend 9b to valid JSON with the wrong shape on claim, renew and finish:
an empty object, a list, missing required fields, and wrong-typed
fields. Check that invalid renewal replies do not kill the heartbeat.
Treat finish HTTP 502 and 504 as transport failures and check that the
worker resends the identical completion within its last confirmed
lease budget. Preserve HTTP 401, 409 and 503 handling and coordinator
lease, fencing, claim and acceptance behavior.

Review the regression tests and diff before any fault rerun. Once
approved, replay seed 77001, then restart the smoke campaign from its
beginning using the fixed commit. Track the pre-fix crash separately.
