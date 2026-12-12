# Phase 5 bugs found

## Lost finish acknowledgement returned the stock worker to polling

Observed at stock commit c1098038d6127020ae2335801c365d8d65cfd70c,
seed 75008. The harness killed the coordinator after committing finish
and before replying. The worker got an HTTP transport disconnect and
returned to polling. It made zero identical finish retries. A separate
client replay got HTTP 200, so the gap was in the worker retry path.
Four redundant local computations were observed in that stock run.

Fix dba97f62f3068682c393f1da1646b7ca02e87dfb retains the exact payload
and retries within the latest confirmed lease budget. The same seed with
the patched worker recorded one identical retry accepted with HTTP 200
and zero redundant local computations. Each arm had one smoke trial on
a single machine. See the [smoke comparison](RETRY-REVIEW.md).

In five short finish-after outages per arm, stock observed six disconnected
finishes, one wasted computation and zero retries. Patched observed seven
disconnects and seven retries accepted with HTTP 200, with zero wasted
computations. In five long outages per arm, stock observed 17 disconnects,
12 wasted computations and zero retries. Patched observed nine disconnects,
four wasted computations and 117 retry attempts with no successful reply.
The long outages exceeded the retry lease budget.
[Full comparison](FULL-RESULTS.md#finish-after-comparison)

The regression suite covers disconnect before/after commit, expiry of
the retry budget, 409 after reassignment, and 401 after revocation.
The two terminal-status tests also monitor for renewals during finish
and fail if any are sent.

## Full-harness validation defects

- Validation seed 75990 stopped before starting the coordinator because the
  pair output directory did not exist. The driver now creates it before
  spawning either arm.
- Validation seed 75991 killed batch submission before commit. SQLite
  correctly contained no jobs. The harness attempted to find the latest
  persisted deadline in the empty set and stopped. It now waits the
  configured outage duration even when no committed lease exists.
- The corrected validation passed these scenarios before the measured
  campaign. These were driver defects and are excluded from measured runs.

- The first hooks-off setup reused a variable name for the stock source
  path and the entry-point mock. The child exited before binding and
  there were no measured windows. The harness now keeps them separate
  and checks for early process exit while waiting for readiness.
- The first finish comparison counted one stock re-computation as a
  retry because it sent the same checksum and lease fields. The
  classifier now stops at the next claim or computation. The original
  per-run derivation and corrected records are both preserved. No trials
  were discarded or rerun for this metric correction.
