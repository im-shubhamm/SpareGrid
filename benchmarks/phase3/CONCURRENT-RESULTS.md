# Concurrent history results

Measured source `8dc707908ba134af702f86d82f1a11d00097a86d`, single
macOS 26.2 arm64 host, eight logical cores, Python 3.13.3. The workload used
1.2-second leases, 100 seeds from 74001 through 74100, 10–20 tasks and 3–6
workers per run. Worker-count distribution was 22 runs at 3, 27 at 4,
29 at 5, and 22 at 6. Smoke seeds are separate.

| Outcome | Count |
|---|---:|
| Completed seeded fault-injection runs | 100 |
| Independently verified stored checksums | 1,469 |
| Injected worker crashes | 100 |
| Injected worker pauses | 100 |
| Worker restarts | 100 |
| Lease handoffs | 200 |
| Stale finishes rejected with HTTP 409 | 200 |
| Stale finishes sent during the successor attempt | 189 |
| Identical duplicate finishes acknowledged | 709 |
| Checker violations / output mismatches | 0 / 0 |

Replay runs automatically and the driver independently recomputes every
checksum. The request interleaving is scheduler-dependent.

```sh
python3 tools/concurrent_history.py /tmp/sparegrid-concurrent-new --seed 74001 --runs 100
```

[Raw run records](concurrent-v1/runs.jsonl) · [Machine](concurrent-v1/machine.json) ·
[Mutation power check](POWER-CHECK.md) · [Bugs found](BUGS.md)

## Resume-safe claims

- Verified 1,469 checksum outputs and zero history violations across 100 concurrent seeded fault-injection runs with injected worker crashes and pauses on a single machine at `8dc7079`. [Run records](concurrent-v1/runs.jsonl)
- Observed 200 lease handoffs, 200 stale finishes rejected with HTTP 409, and 709 idempotent finish acknowledgements across 100 seeded fault-injection runs with injected worker crashes and pauses on a single machine at `8dc7079`. [Run records](concurrent-v1/runs.jsonl)

## Scope

The checker sees committed SQLite effects and final state. The separate
client log records the targeted stale and duplicate HTTP responses.
Effects from failed transactions and successful replays with no state
change are absent from SQLite history. The audit adds writes but does not
serialize tracked HTTP requests. These results do not establish network
fault tolerance, coordinator crash recovery, or multi-host behavior.
