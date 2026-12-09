# History checker power check

Source commit `6780070` with one deliberate edit at a time in a
disposable coordinator copy. The same seeds, 73001 through 73060, choose
fixture bytes, worker names, and deadline jitter. The probes drive the
targeted boundary over real HTTP and SQLite with a controlled clock.
These are negative controls. A checker failure is the expected result.

| Mutation | Caught | First seed | Earliest invalid prefix |
|---|---:|---:|---|
| Finish accepts expired lease | 60 / 60 | 73001 | [5 records, finish accepted after expiry](power-v1/expired-finish/first-invalid-prefix.jsonl) |
| Finish ignores lease ID | 60 / 60 | 73001 | [4 records, wrong attempt token or lease](power-v1/no-lease-id/first-invalid-prefix.jsonl) |
| Claim reassigns live task | 60 / 60 | 73001 | [4 records, reassignment before expiry](power-v1/claim-live-task/first-invalid-prefix.jsonl) |
| Renew accepts expired lease | 60 / 60 | 73001 | [5 records, renew accepted after expiry](power-v1/expired-renew/first-invalid-prefix.jsonl) |
| Revocation leaves active lease | 60 / 60 | 73001 | [5 records, revoked task has active lease](power-v1/revoke-keeps-lease/first-invalid-prefix.jsonl) |

The history checker fired for all 300 trials, before an output oracle was
needed. None of the mutations survived. The coordinator source was never
mutated in the working tree. The per-seed reports are under power-v1.
