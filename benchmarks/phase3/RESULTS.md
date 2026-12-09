# Phase 3 seeded fault results

Measured commit: `1affe930bbd1e68ee315516bd0516f7f74ed8fda`.
Run on a single macOS 26.2 arm64 host with eight logical cores and Python 3.13.3.
All 200 seeds from 73001 through 73200 completed, with one synthetic checksum
task per seed and a 0.8-second test lease. The earlier interrupted audit run
contributes zero completed observations.

| Outcome | Count |
|---|---:|
| Completed runs / tasks | 200 / 200 |
| Injected worker crashes / pauses | 54 / 73 |
| Worker restarts | 54 |
| Slow tasks | 73 |
| Duplicate finish requests | 399 |
| Reordered finish requests | 64 |
| Lease handoffs | 127 |
| Stale requests rejected with HTTP 409 | 127 |
| Checker violations / stored checksum mismatches | 0 / 0 |

Reproduction, including automatic replay and independent output checking:

```sh
python3 tools/randomized_history.py /tmp/sparegrid-phase3-new --seed 73001 --runs 200
```

[Raw observations](randomized-v2/runs.jsonl), [machine](randomized-v2/machine.json),
[printed seeds](randomized-v2.log), [bug record](BUGS.md).
The observed runs use audit mode, which serializes tracked operations.
The test lease and loopback are part of this setup. These results do not
measure production recovery latency, network faults, coordinator failure,
or independent hosts.

## Resume-safe claims

- Verified all 200 checksum outputs and zero history violations across 200 seeded runs with injected worker crashes and pauses on a single machine at `1affe93`. [Raw results](randomized-v2/runs.jsonl)
- Observed 127 lease handoffs and rejected all 127 stale requests with HTTP 409 across 200 single-machine runs with injected worker crashes and pauses at `1affe93`. [Raw results](randomized-v2/runs.jsonl)
