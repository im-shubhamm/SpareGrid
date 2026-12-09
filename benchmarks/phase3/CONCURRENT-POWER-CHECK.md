# Concurrent checker mutation coverage

Coordinator source `cda39587a93fcda9a9b15e1cf6a207892afd6234`. The harness
ran the same controlled-clock HTTP probes and 60 seeds (73001–73060)
against each mutation in a disposable copy. This comparison changes the
audit mode, not the workload. Each link is the first invalid prefix for
seed 73001. Other seeds were caught at the same record count.

| Mutation | Caught | Earliest invalid prefix |
|---|---:|---|
| Finish accepts an expired lease | 60 / 60 | [5 records, finish accepted after expiry](power-concurrent/expired-finish/first-invalid-prefix.jsonl) |
| Finish skips lease ID | 60 / 60 | [4 records, wrong attempt token or lease](power-concurrent/no-lease-id/first-invalid-prefix.jsonl) |
| Claim reassigns an active task | 60 / 60 | [4 records, reassignment before expiry](power-concurrent/claim-live-task/first-invalid-prefix.jsonl) |
| Renew extends an expired lease | 60 / 60 | [5 records, renewal accepted after expiry](power-concurrent/expired-renew/first-invalid-prefix.jsonl) |
| Revocation leaves the lease active | 60 / 60 | [5 records, revoked task holds an active lease at the snapshot](power-concurrent/revoke-keeps-lease/first-invalid-prefix.jsonl) |

All five mutations altered committed state. The concurrent checker can
inspect those changes. It cannot determine whether a rejected or unchanged
request returned the correct status or result. That includes an idempotent
finish acknowledgement that changes no row. Check the separate HTTP
observations or use serialized request history for those cases.

```sh
python3 tools/mutate_history.py /tmp/sparegrid-concurrent-power-new --concurrent
```
