# Phase 7 full local campaign

Product commit `1ed4525b1f3551a8f47c762a51a04066b606368f`. One Apple M1 Mac with 8 logical cores and 8 GiB RAM, macOS 26.2, Python 3.13.3, and PostgreSQL 14.19. Two native coordinators and one proxy used loopback. No AWS resources were used. The campaign was run under `caffeinate -dimsu`.

Seeds 87101–87140, five matched pairs per cell. Both arms used the same seeded 12-checksum batch, three worker identities, stock 20-second lease and fresh PostgreSQL clusters. Arm order alternated. Stock worker routines handled finish and heartbeat probes. The driver submitted the remaining completions with explicit lease-bounded identical retries on transport errors. The proxy selected a victim only to land the crash. Its normal readiness and routing policy selected a node for recovery.

**40 of 40 pairs passed.** The checker accepted 80 histories. The acknowledged manifests, terminal events, and independently recomputed checksums agreed for 480 tasks in the fault arm and 480 in the controls. No lost, double-accepted, or corrupted result was observed. All 30 trials that killed one coordinator received the target operation's HTTP 200 through the original endpoint from the surviving coordinator. The restarted coordinator subsequently claimed and finished work through that same endpoint.

## Results by fault and remaining lease budget

Timings are seconds in min / median / p95 / max order. Nearest-rank p95 equals the maximum at n=5. First success is measured from coordinator SIGKILL to the proxy seeing the survivor's HTTP 200 for that operation. Paired delays subtract the uninterrupted control, with the batch clock starting after initial submission and worker pairing. Batch delay includes restart and the post-rejoin check. The budget-exhaustion row includes deliberate transport drops through the worker's deadline, so its delay reflects that fault duration.

| Operation | Boundary or fault | n pairs | Kill to first success | Paired target task delay | Paired batch delay | Wasted compute fault / control |
|---|---|---:|---|---|---|---|
| claim | after | 5 | 0.022 / 0.024 / 0.025 / 0.025 | 0.029 / 0.051 / 0.330 / 0.330 | 0.119 / 0.339 / 0.617 / 0.617 | 0 / 0 |
| claim | before | 5 | 0.025 / 0.026 / 0.070 / 0.070 | 0.046 / 0.053 / 0.315 / 0.315 | 0.302 / 0.319 / 0.608 / 0.608 | 0 / 0 |
| database | unavailable | 5 | — | 0.290 / 0.325 / 0.355 / 0.355 | 0.238 / 0.303 / 0.426 / 0.426 | 0 / 0 |
| finish | after | 5 | 0.291 / 0.306 / 0.307 / 0.307 | 0.314 / 0.320 / 0.338 / 0.338 | 0.571 / 0.579 / 0.616 / 0.616 | 0 / 0 |
| finish | before | 5 | 0.282 / 0.304 / 0.310 / 0.310 | 0.259 / 0.312 / 0.375 / 0.375 | 0.294 / 0.694 / 0.966 / 0.966 | 0 / 0 |
| renew | after | 5 | 0.310 / 0.310 / 0.311 / 0.311 | 0.319 / 0.326 / 0.338 / 0.338 | 0.544 / 0.580 / 0.588 / 0.588 | 0 / 0 |
| renew | before | 5 | 0.280 / 0.309 / 0.312 / 0.312 | 0.296 / 0.322 / 0.338 / 0.338 | 0.484 / 0.551 / 0.743 / 0.743 | 0 / 0 |
| renew | budget | 5 | — | 13.323 / 13.333 / 13.507 / 13.507 | 13.110 / 13.337 / 13.543 / 13.543 | 5 / 0 |

The claim, renew and finish crash rows recovered within the remaining lease budget. Across the five post-commit claim faults, the worker got the original job ID, lease ID and attempt. All ten finish crash trials returned HTTP 200 to the stock worker's identical completion retry. The [machine-readable summary](full-87101/summary.json) preserves retry-attempt distributions and case seeds.

The lease-budget exhaustion arm deliberately dropped transport at the proxy without killing a coordinator. Its five fault trials abandoned five checksum computations. A different worker then claimed each task, and the ten explicit stale renew and finish probes all returned HTTP 409. Wasted compute is a completed computation whose output was never accepted. For this arm the harness performed the initial checksum and held the publication checkpoint until the stock heartbeat abandoned. The probe exercised the heartbeat's deadline behavior; a stock full-worker publication path was exercised separately in the finish fault rows.

In five PostgreSQL outage trials, explicit renew probes through both coordinators and the shared URL produced 15 HTTP 503 responses. Each held lease renewed after the same primary restarted. This was a controlled database stop and restart with the lease budget intact.

## Negative controls

| Seed | Mutation | What caught it |
|---|---|---|
| 87201 | Reassigned a job held under a live lease | Client observed the same job assigned to two workers. Checker rejected the update as “reassignment before expiry.” [Failing prefix](full-mutations/87201/mutant/failure-prefix.jsonl) |
| 87202 | Accepted a superseded attempt's finish | Stale finish returned HTTP 200 instead of HTTP 409. Checker rejected it as “wrong attempt token or lease.” [Failing prefix](full-mutations/87202/mutant/failure-prefix.jsonl) |

Both baseline probes passed. Each mutation ran in a fresh temporary database using a benchmark-only subprocess and was absent from the main campaign.

## Harness findings

- The first seed 87101 control stopped before submission because a relative route-file path was resolved from the detached product checkout. The initial empty history and proxy traceback are preserved. The harness now passes absolute paths and can write a failure summary before a batch is created.
- The next seed 87101 trial reached the surviving coordinator successfully on claim, then sent a separate harness-driven finish during the proxy's health-check window. The trace shows that finish targeted the dead node. Its database snapshot shows the valid held lease, no stored terminal result, and all submitted tasks present. The harness now resends the identical completion on transport errors within the known lease budget. Both stopped attempts are excluded from the final 40 pairs. The measured product commit was unchanged.

## Reproduce and inspect

```sh
caffeinate -dimsu python3 benchmarks/phase7/full.py --product "$PRODUCT_CHECKOUT" --output /tmp/sparegrid-p7-full
python3 benchmarks/phase7/full_report.py /tmp/sparegrid-p7-full
python3 benchmarks/phase7/full_mutations.py --product "$PRODUCT_CHECKOUT" --output /tmp/sparegrid-p7-mutations
```

Use the local PostgreSQL prerequisites in the [reproduction guide](README.md). The product checkout must be clean and at `1ed4525`. [Paired JSONL](full-87101/pairs.jsonl) · [Summary](full-87101/summary.json) · [Raw histories, logs and manifests](full-raw-histories.tar.gz). The archive also preserves both excluded harness stops. These measurements cover process failover on one machine. The AWS plan is separate and still requires approval before launch.
