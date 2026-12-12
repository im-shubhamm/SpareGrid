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

The regression suite covers disconnect before/after commit, expiry of
the retry budget, 409 after reassignment, and 401 after revocation.
The two terminal-status tests also monitor for renewals during finish
and fail if any are sent.
