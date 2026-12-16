# SpareGrid

SpareGrid turns opted-in computers into a private compute pool for batch work. [Open the interactive replay](https://im-shubhamm.github.io/SpareGrid/)

## How it works

1. The pool owner submits files for thumbnails, checksums, compression, or isolated C builds.
2. Workers pair by invitation and pull tasks they support.
3. The coordinator assigns each task a lease and an attempt number.
4. Workers renew active leases and return results. Expired work can be reassigned.
5. The owner watches assignments in the dashboard and downloads completed results.

### Default SQLite pool

```mermaid
flowchart LR
    Owner["Owner dashboard / CLI"]
    W1["Opted-in worker A"]
    W2["Opted-in worker B"]
    subgraph Pool["single coordinator process, single SQLite file"]
        API["Threaded coordinator"] --> DB[("SQLite: tasks, leases, results")]
    end
    Restart["Operator restarts coordinator"] -. "opens the same SQLite DB and WAL" .-> API
    Owner -->|Submit and download| API
    W1 <-->|"claim, renew, finish (lease + attempt token)"| API
    W2 <-->|"claim, renew, finish (lease + attempt token)"| API
    W1 <--> Proxy["Phase 4 network proxy (benchmark-only)"]
    W2 <--> Proxy
    Proxy <-->|"Forward worker HTTP requests and inject faults"| API
    API -. "request log (serialized mode)" .-> History["Optional history"]
    DB -. "committed changes (concurrent mode)" .-> History
    History --> Checker["Invariant checker"]
```

The direct worker connections show normal operation. Phase 4 trials route worker HTTP traffic through the benchmark-only proxy.

### Optional two-coordinator pool

```mermaid
flowchart LR
    Client["Workers and owner CLI"] <-->|"One HTTP endpoint"| Proxy["Routing proxy"]
    Proxy <--> A["Coordinator A"]
    Proxy <--> B["Coordinator B"]
    A --> DB[("Shared PostgreSQL primary")]
    B --> DB
    DB -. "committed transaction history" .-> Checker["Invariant checker"]
```

### Known limits

The default SQLite pool uses a single coordinator and recovers by restarting against the retained database. The optional PostgreSQL pool uses two coordinators and shares one proxy and one database primary. Phase 7 measured coordinator process failure on one physical machine. Workers are trusted to return correct results, and work may execute again after lease expiry. Batch submission lacks an idempotency key. Database promotion, VM or host failover for the two-coordinator pool, power loss, disk corruption, and external side effects remain outside the verified scope.

## Guarantees and how they are tested

| Guarantee within the tested scope | Evidence | Mode |
|---|---|---|
| Expired work can be reclaimed. Renewal lets a longer task finish while its lease remains valid. | [Expiry and renewal tests](tests/test_lease_renewal.py) and [reclaim test](tests/test_coordinator.py) | Unit tests over local HTTP and SQLite |
| Only the current authorized lease may commit a result. A stale result gets HTTP 409 for an authorized worker. | [Fencing tests](tests/test_lease_renewal.py), [mutation probes](benchmarks/phase3/POWER-CHECK.md), and [concurrent mutation probes](benchmarks/phase3/CONCURRENT-POWER-CHECK.md) | Unit test, serialized history, concurrent history |
| A task stores at most one terminal outcome and event. Repeating an identical accepted finish does not add another. | [Eight-claimer and retry tests](tests/test_coordinator.py), [checker](tools/check_history.py), and [concurrent fault driver](tools/concurrent_history.py) | Unit test, serialized history, concurrent history plus HTTP observations |
| A coordinator process kill preserves committed task effects when it restarts with the retained SQLite database and WAL. An identical finish can be retried within the worker's confirmed lease budget. | [Crash campaign and manifest checks](benchmarks/phase5/FULL-RESULTS.md), [worker retry tests](tests/test_finish_transport.py), and [Phase 3 checker](tools/check_history.py) | Local SIGKILL injection, acknowledged-outcome reconciliation, and committed transaction history |
| With PostgreSQL and the proxy reachable, the same endpoint can serve the tested claim, renew and finish recoveries after either coordinator is killed. | [Phase 7 campaign](benchmarks/phase7/FULL-RESULTS.md) and [two-coordinator integration tests](integration/postgres_integration.py) | Matched loopback trials, committed history, and independent output verification |
| Injected network faults preserve stored outcomes in the tested loopback scenarios. | [Phase 4 campaign](benchmarks/phase4/NETWORK-FULL-REVIEW.md) | Matched fault and control runs, concurrent and serialized audit |
| Pause blocks new claims. Revocation blocks the worker and expires held work. | [Pause and revocation tests](tests/test_coordinator.py) and [revocation mutation](benchmarks/phase3/POWER-CHECK.md) | Unit test, serialized history |
| A drained test batch accounts for every submitted task and stores the expected output. | [Independent checksum oracle and final-state check](tools/concurrent_history.py) | Concurrent history plus output recomputation |

The acceptance guarantee covers results written to the coordinator. See the [failure model and limitations](docs/DESIGN.md).

## Measured results

| Run | Source | Measured evidence |
|---|---|---|
| Serialized seeded fault injection | `1affe930bbd1e68ee315516bd0516f7f74ed8fda` | **200 runs, 200 checksums**, 54 injected worker crashes, 73 pauses, 127 stale rejections, and zero checker violations. [Raw data](benchmarks/phase3/randomized-v2/runs.jsonl) |
| Concurrent seeded fault injection | `8dc707908ba134af702f86d82f1a11d00097a86d` | **100 runs, 1,469 checksums**, 100 injected worker crashes, 100 pauses, 200 stale rejections, and zero checker violations. [Raw data](benchmarks/phase3/concurrent-v1/runs.jsonl) |
| Coordinator process crash and restart | `dba97f62f3068682c393f1da1646b7ca02e87dfb` | **106 paired crash trials, 116 coordinator SIGKILLs, 1,518 verified checksums** on one machine over loopback. No lost, corrupted, or double-accepted result was observed. [Full results and raw data](benchmarks/phase5/FULL-RESULTS.md) |
| Injected network faults | `a58b1e3`, `17351ed`, `e2f6a92` | **831 matched pairs, 12,332 independently verified outputs per arm** on one machine over loopback. [Full results and raw data](benchmarks/phase4/NETWORK-FULL-REVIEW.md) |
| AWS EC2 multi-host worker recovery and thumbnail scaling | `ce101fc`, `3938534`, `c18dc9a`, `7a4f0e6` | **26 worker recovery trials and 2,160 measured thumbnails** across separate worker VMs in one Mumbai availability zone. [Phase 6 results](benchmarks/phase6/RESULTS.md) |
| Two-coordinator process failover | `1ed4525` | **40 matched pairs, 30 coordinator SIGKILLs, and 480 verified checksums per arm** on one machine. [Phase 7 results](benchmarks/phase7/FULL-RESULTS.md) |

The public replay documents a separate historical AWS run with an AWS coordinator and multiple worker processes on one Mac. The GitHub Actions drill demonstrated a handoff from a Mac to a hosted Linux runner. Neither is a multi-machine performance benchmark. [AWS replay data](evidence/compute/aws-worker-handoff.json) · [GitHub Actions run evidence](evidence/compute/github-actions-cross-host-recovery.json)

## Quick start

```sh
# Build a standalone copy of the replay, then open dist/index.html.
python3 tools/build_compute_replay.py dist/index.html

# Run the coordinator regression suite.
python3 tools/run_tests.py

# Verify one recorded concurrent history, then reproduce the seeded workload.
python3 tools/check_history.py benchmarks/phase3/concurrent-v1/74001/history.jsonl --require-terminal
python3 tools/concurrent_history.py /tmp/sparegrid-concurrent-new --seed 74001 --runs 100
```

To start a private local pool, generate a fresh owner token and run Docker Compose:

```sh
export SPAREGRID_OWNER_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
docker compose -f compose.compute.yaml up --build -d
```

Open [localhost:8099](http://localhost:8099/), sign in with the token, and issue a one-time worker invite. Download the Mac worker from the dashboard or run `python3 compute_api.py pair my-laptop` and `python3 compute_api.py work` with `SPAREGRID_URL=http://127.0.0.1:8099` set in that terminal. Pillow enables thumbnails, and C builds require an opt-in Docker worker. Use HTTPS when pairing workers across machines.


For the optional PostgreSQL topology, see the [two-coordinator setup and integration tests](benchmarks/phase7/README.md).
