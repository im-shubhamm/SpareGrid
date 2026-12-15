# Phase 6 multi-host measurements

One coordinator and three workers ran on four distinct private-network
EC2 VMs in Mumbai zone `ap-south-1c`. Each `t4g.micro` reported two
logical CPUs and 931,880 kB of memory. The hosts ran Arm64 Amazon Linux
2023 with Python 3.9.25 and standard CPU credit mode. The thumbnail
benchmark used Pillow 11.3.0. Host and clock observations are in
[evidence](evidence/).

## Worker recovery

All 26 fault trials matched the expected checksum, recorded one
terminal result and event, and rejected the old attempt with HTTP 409.
The six uninterrupted control trials used the same seeds and payloads
as the VM-stop and partition trials. The controls ran on a fresh fleet
of the same instance type in the same zone.

| Fault | Commit | Seeds | n | Timing from | Reclaim min / median / p95 / max |
|---|---|---|---:|---|---|
| Lease expiry | `ce101fc` | 860101–860120 | 20 | First claim reply | 20.03 / 20.41 / 21.35 / 21.55 s |
| EC2 worker stop | `3938534` | 860201–860203 | 3 | Stop request started | 18.56 / 19.76 / 20.04 / 20.07 s |
| Worker TCP partition | `c18dc9a` | 860301–860303 | 3 | Block rule acknowledged | 15.94 / 16.59 / 16.78 / 16.80 s |

The stock lease was 20 seconds. The stop and isolation clocks start
after the original lease was granted. Recovery timing uses one local
monotonic clock and includes SSH and observation latency. During the
partition, the original worker could reach the coordinator over SSH,
while a port-specific route rule prevented its SpareGrid connection.
The recovery worker completed the task before the partition healed.

| Fault | Fault to completion min / median / p95 / max | Paired completion delay min / median / p95 / max |
|---|---|---|
| EC2 worker stop | 19.73 / 20.99 / 21.30 / 21.34 s | 20.07 / 21.20 / 21.21 / 21.21 s |
| Worker TCP partition | 17.46 / 17.74 / 17.97 / 18.00 s | 20.24 / 20.29 / 20.96 / 21.03 s |

For paired delay, both arms use first claim reply to accepted completion
reply. Six controls ran on `0177c8f`. The three partitions lasted
21.30 / 21.31 / 21.48 / 21.50 s (min / median / p95 / max).

## Thumbnail scaling

Harness `7a4f0e6`. Each trial used 144 seeded 768×768 PNGs. Both input
and oracle fixtures were prepared before provisioning. All five
repetitions interleaved the one-, two- and three-worker conditions
with the same inputs per seed. Seeds 860401–860405 contributed 2,160
verified thumbnails. Seed 860400 contributed 432 verified warm-up
outputs. The history checker verified all 2,592 terminal outcomes.
Queue drain uses coordinator timestamps from first claim to last
terminal write. It excludes submission and worker startup.

| Workers | Measured trials | Drain min / median / p95 / max | Median tasks/s | Paired speedup median [min–max] |
|---:|---:|---|---:|---|
| 1 | 5 | 28.46 / 53.90 / 70.05 / 73.35 s | 2.67 | 1.00× [1.00–1.00] |
| 2 | 5 | 22.34 / 46.91 / 67.37 / 68.28 s | 3.07 | 1.15× [0.89–1.27] |
| 3 | 5 | 27.15 / 49.21 / 74.88 / 78.66 s | 2.93 | 0.97× [0.93–1.10] |

Two workers improved paired median drain time. Three had variable
results. Drain times increased over the session as a whole. The run
did not profile the cause, so it does not support a claim about CPU
credits or a particular bottleneck.

Each worker made ten private TCP connection probes to the coordinator
before the scaling run. Median connect times were 0.203, 0.162 and
0.200 ms. The measurement includes local socket handling.
Chrony reported normal synchronization on all four VMs at startup.
These are single-zone measurements with one coordinator and a small
synthetic workload. Cross-zone timing and automatic coordinator
failover were outside the trial.

## Verification and teardown

The 27 fast tests passed. The local seeded crash-correctness rerun
used seeds 860501–860510 and verified 137 outputs with zero invariant
violations. AWS showed zero active benchmark instances, volumes,
security groups and registered keys after teardown. The account remained
on the active Free Plan. Its last reported balance was $118.112336.

- [Raw trials and per-host observations](evidence/)
- [Machine-readable summary](evidence/summary.json)
- [Checker histories](evidence/histories.tar.gz)

Recompute the report with
`python3 benchmarks/phase6/summarize.py benchmarks/phase6/evidence`.
