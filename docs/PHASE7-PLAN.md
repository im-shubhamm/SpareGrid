# Phase 7 plan — coordinator failover

Base: `phase6-v1` (`59c2a90916bea434c662cf1e9e81976d94dbf08a`). Design review only.

## Goal and scope

Phase 5 tested restarting a coordinator with its SQLite state intact. Phase 6 exercised separate worker hosts with one coordinator. In Phase 7, workers and the owner continue using one URL when either of two coordinator processes dies. Each acknowledged write must survive in shared state, and delayed requests must still obey the lease rules.

```mermaid
flowchart LR
    C[Workers and owner CLI] --> P[Local HTTP proxy]
    P --> A[Coordinator A]
    P --> B[Coordinator B]
    A --> DB[(PostgreSQL primary)]
    B --> DB
```

Run the first milestone in local Docker Compose with no AWS resources. The proxy and PostgreSQL primary are still shared failure points. The campaign tests loss of a coordinator process with both dependencies available, plus temporary database unavailability as a separate scenario. It excludes database promotion, host or disk loss, power failures, database clock steps, WAN behavior, and external effects of repeated execution.

A SQLite warm standby has a smaller migration cost, but asynchronous copies can lag acknowledged writes and promotion needs a mechanism to exclude the old writer. A leader lease also needs durable shared data and a leadership fence. Two coordinators writing to one PostgreSQL primary avoid introducing either mechanism in this milestone. Task attempt tokens fence old workers. They provide no protection against two independent writable database copies.

## Storage and deployment

- Keep SQLite as the default. Add an explicit PostgreSQL configuration with a versioned schema migration run once before either coordinator becomes ready. Start with an empty PostgreSQL database. Existing SQLite pools keep their jobs and credentials in SQLite. Import and rollback of live pool data are outside this milestone.
- Store jobs, inputs, results, batch membership and retry mappings, pairing-code digests, worker credential digests, revocation, presence, and task events in PostgreSQL. Keep the shared owner verifier in deployment configuration. Worker availability comes from worker claims. Both coordinators must use the same owner verifier and worker-protocol settings.
- Preserve API shapes and legacy protocol behavior. Replace SQLite rowid ordering with explicit insertion-order keys. Allow parallel claimers to skip locked eligible rows without promising strict order. Keep commit durability enabled and acknowledge writes only after commit. Use local persistent storage for PostgreSQL and credentials supplied outside version control.
- Use the same proxy URL for pairing and subsequent polling. Readiness checks verify database connectivity and schema readiness. Use bounded connection and upstream timeouts. Route new requests away from dead coordinators, with no upstream replay of a write. A coordinator rejoins from shared state after readiness succeeds.
- Map temporary database errors to HTTP 503 with Retry-After, using bounded PostgreSQL connection, statement, and lock waits. Never retry a write with an unknown commit outcome inside the API or proxy. Verify initial as well as repeated finish failures with the stock worker, whose 503 and transport retry paths differ. Surface any gap with traces and a proposed diff before changing worker behavior. The owner must reconcile an ambiguous single or batch submission before resubmitting. Pairing can consume an invite even if the reply is lost.

## Transaction rules

- Authenticate and recheck the worker against the shared database in each mutating transaction. Serialize claim, renew, finish and revoke for the same worker with a lock on its credential row. Acquire worker locks before job locks. Revocation expires held leases atomically. Requests ordered after revocation cannot assign, renew, or accept work from that worker.
- For a ready worker, return its current compatible unexpired lease before looking for another task. Use `FOR UPDATE SKIP LOCKED` to select an eligible job when assignment is needed. Recheck eligibility after acquiring the row lock, increment the attempt counter once, and commit the assignment and claim event together. Worker locks prevent concurrent claims made with the same credential from assigning separate active jobs. Use a consistent order for multi-job writes such as cancellation and revocation. Test both races across the two coordinators. [PostgreSQL locking clauses](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE)
- Sample database time after acquiring the relevant locks, using `clock_timestamp()` rather than the transaction start timestamp. Keep the existing lease length and renewal cap. Reply with the remaining budget and preserve worker-side monotonic timing. [PostgreSQL date and time functions](https://www.postgresql.org/docs/current/functions-datetime.html#FUNCTIONS-DATETIME-CURRENT)
- Apply renew and finish checks for worker, lease, attempt where required, active state, and expiry. Commit the result and terminal event in the same transaction. An identical replay of an already-committed finish returns success without adding an event. An expired pending finish, a superseded attempt, or a conflicting result receives 409. Keep HTTP 401 for a revoked worker and test revocation against an in-flight request.
- Keep transactional history optional. Record committed state transitions in the same transaction as the write and reconstruct per-task history plus final snapshots. Sequence allocation across independent jobs does not imply global commit order. Use proxy/request evidence for rejected replies, idempotent replays, and losses after commit. The serialized checker mode stays useful as a single-coordinator regression, not as proof of multi-coordinator concurrency.

## Review gates and evidence

1. **Design review.** Approve the scope, database transaction rules and test boundaries before implementation.
2. **Implementation review.** Run the default SQLite suite and both existing history fixtures. Add PostgreSQL contract and integration tests for dashboard state, job and batch lifecycle, archive/download, single-use pairing, concurrent claims from the same and different worker IDs, deadlines while waiting for a job lock, cancel/finish races, and revocation. Confirm either backend can handle the worker protocol and that the proxy does not replay writes. Show the diff and results before smoke testing.
3. **Smoke review.** Seed isolated workloads and verify from proxy and database records which coordinator saw each request. Kill either coordinator before and after commits for claim, renew and finish. After a lost claim reply, verify same-lease replay while valid. After a lost renew reply, verify retries and abandonment against the last confirmed budget. After a lost finish reply, verify an identical replay when the budget permits. Prove the killed coordinator can rejoin and handle the same state. Run a separate database outage case and verify controlled failure and reconnect when the same primary returns. Keep fault hooks off by default. Show the logs and raw histories before the full campaign.
4. **Full campaign after approval.** Use matched uninterrupted controls. Report by operation, commit boundary, and confirmed lease budget. Measure time from kill to first successful worker request via the survivor and paired task-completion delay separately. Track identical retries and their status, accepted outcomes, and wasted computation. Reconcile the acknowledged manifest with durable state, count terminal events, independently recompute results, and run the checker on each history. Prove the harness catches duplicate assignment and an accepted stale finish with disposable mutations. Stop on lost, duplicated, corrupted, or double-accepted results. Preserve the seed, logs and smallest failing history before any rerun.
5. **Release review.** Report only measured results with commit hashes, sample sizes, seeds, spread, and machine scope. Publish the raw evidence, diagrams, quick start, limitations, and operating notes. A successful Compose campaign supports coordinator process failover on one machine. A later host-failure campaign requires separate approval and its own evidence.

The release criterion is continued service at the same endpoint after either coordinator dies, with every acknowledged outcome preserved, one stored terminal outcome and one terminal event per task, and stale completions rejected.
