# Phase 7 smoke — coordinator failover

Product commit `1ed4525b1f3551a8f47c762a51a04066b606368f`. One Apple M1 Mac, 8 logical cores, 8 GiB RAM, macOS 26.2, Python 3.13.3, PostgreSQL 14.19. Both coordinators and the proxy were separate native processes on loopback. Each seed used a fresh PostgreSQL cluster, 3 paired worker identities, 12 seeded checksum inputs and the stock 20-second lease. The driver used stock worker routines for the finish and heartbeat probes; it drained remaining checksum work through the HTTP contract. There was no AWS usage.

| Seed | Fault | Observed result |
|---|---|---|
| 87001 | Claim, before commit | The uncommitted claim rolled back. The survivor assigned attempt 1. |
| 87002 | Claim, after commit before reply | Repeating the request against the survivor returned the original task, lease ID and attempt. |
| 87003 | Renew, before commit | The old expiry was still visible after the kill. The stock heartbeat retried through the survivor and confirmed a new deadline. |
| 87004 | Renew, after commit before reply | The database already contained the extended expiry. The stock heartbeat retried through the survivor and confirmed the deadline. |
| 87005 | Finish, before commit | The stock worker resent the identical payload through the survivor, got HTTP 200 and stored one result and event. |
| 87006 | Finish, after commit before reply | The stock worker resent the identical payload through the survivor and got HTTP 200 with one stored result and event. |
| 87007 | Transport failure through the confirmed renewal budget | The heartbeat abandoned at its deadline. A different worker claimed the task at the next attempt. Explicit old-lease renew and finish probes each returned HTTP 409. |
| 87008 | Shared PostgreSQL temporarily unavailable | Both coordinators and the shared endpoint returned HTTP 503. After the same database restarted, the held lease renewed and the result was accepted. |

**8 of 8 seeds passed.** Six coordinator SIGKILLs covered pre-commit and post-commit/pre-reply boundaries across claim, renew and finish. Each killed coordinator subsequently rejoined and handled new work at the shared URL. All 96 committed tasks had one stored result, one terminal event and a matching independently recomputed checksum. The acknowledged outcome manifest matched the database, and the transactional checker accepted all eight histories.

The smoke has one repetition per case, so it gives no within-case spread or recovery latency estimate. The primary outage probe used a controlled stop and restart of the same PostgreSQL database. It used explicit renewal probes, while the lost renewal and lost finish cases exercised the stock retry routines. This is process failover on one machine with a shared proxy and primary. No host failure, database promotion, production traffic, or Docker Compose runtime was exercised.

## Reproduce and inspect

Use the PostgreSQL prerequisites in the [local development guide](README.md). Run the driver from the harness checkout, and pass the path of a separate clean checkout at product commit `1ed4525`.

```sh
python3 benchmarks/phase7/smoke.py --product "$PRODUCT_CHECKOUT" --output /tmp/sparegrid-phase7-replay
python3 tools/check_history.py benchmarks/phase7/smoke-87001/87006/history.jsonl --require-terminal
```

[Per-seed summaries](smoke-87001/runs.jsonl) · [Machine and seed record](smoke-87001/machine.json) · [Raw histories, proxy logs, inputs and acknowledgements](smoke-87001/). Each proxy log records forwarding attempts, including attempts rejected by the dedicated transport gate in seed 87007. The committed history records actual database effects, and the gate files record which process reached each crash boundary.

## Bugs found

No product or harness violation stopped this smoke campaign.
