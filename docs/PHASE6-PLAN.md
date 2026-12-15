# Phase 6 — Multi-host deployment and measurement

Base `9e44bb8` on `main`. Phase 4 qualified injected faults on one
machine. Phase 6 measures actual handoffs across distinct cloud VMs.

## Topology

Run one coordinator and three Linux Arm64 workers on separate EC2
instances in Mumbai (`ap-south-1`). Use private VPC addresses for worker
traffic. Place one worker in a second availability zone for a separately
reported path. Start with the same instance class and stock 20-second
lease. Reuse the cross-host worker and fencing probes where possible.
Use a fresh database, synthetic inputs and a temporary pool. Keep the
owner token on the coordinator and redeem a separate single-use invite
per worker. Keep the coordinator endpoint scoped to the worker security
groups and use short-lived administrative access.

## Measurement and acceptance

- Record commit, seed, per-host CPU, RAM, OS, zone, clock synchronization
  offset, and RTT per path. Use one coordinator-side timeline for
  recovery intervals and keep clock-offset observations in the raw data.
- Run seeded worker crash correctness and independently recompute every
  output. Reconcile the terminal outcome, terminal event, acknowledged
  finish and attempt for each task. Stop on any loss, duplicate or
  corruption and preserve the failing history.
- Compare matched uninterrupted runs, an injected worker VM stop, and a
  temporary worker-to-coordinator partition. Preserve the administration
  path during the partition and record when connectivity was removed and
  restored. Report kill or isolation to reclaim, time to completion, and
  the outcome of stale-attempt replay. Report the planned outage duration
  separately.
- Measure seeded thumbnail batch throughput with one, two and three
  distinct workers, with warm-up and repeated interleaved trials. Report
  observed throughput, duration, sample sizes and spread with the host
  topology. Run the existing tests and crash-correctness checks before
  calling the phase complete.

## Cost and cleanup

Planning estimate as of 15 December 2026. Four Mumbai Linux
`t4g.small` instances at $0.0112 per instance-hour come to approximately
$0.36 for eight hours. For planning, allow roughly $0.04 for four
8 GB gp3 root volumes over the same window and $0.04 if one brief
administrative public IPv4 is used for eight hours. The base estimate
is about $0.44 before data transfer and applicable taxes. Cross-zone
traffic and any additional networking or management resources must be
priced in the actual launch configuration. No credits are assumed.
Approve a **$2 planned spending ceiling** before launch, with an
eight-hour provisioning window and termination scheduled independently
of the driver. The ceiling is a planning and shutdown trigger, rather
than a provider billing guarantee.

Preserve the run logs and result hashes before cleanup. Terminate
all run-tagged instances, confirm the attached root volumes are gone,
and remove any run-created networking resources and temporary artifacts.
Recheck for leftovers after cleanup. Leave existing staging resources
outside this run.

Sources: [Mumbai EC2 list price](https://instancefinder.com/aws/ec2/t4g.small/),
[AWS EBS pricing](https://aws.amazon.com/ebs/pricing/),
[AWS VPC pricing](https://aws.amazon.com/vpc/pricing/).
