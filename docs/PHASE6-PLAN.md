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

## Free Plan preflight and launch policy review

The read-only preflight confirmed an active AWS Free Plan, $118.11
remaining, and an expiration date of 6 June 2027. EC2 listed
`t4g.small` as Free Tier eligible and offered in all three Mumbai zones.
The deployment requires the Free Plan to remain active at launch.

The [draft operator policy](../benchmarks/phase6/launch-policy.template.json)
requires the exact subnet, security group and key-pair ARNs before use.
The one-time bootstrap needs dedicated coordinator and worker security
groups and a temporary SSH public key. The coordinator's SSH entry is
scoped to the operator's IP. Workers use private addresses and SSH via
the coordinator. SpareGrid's HTTP port is allowed from the worker group.
A host-local network fault can isolate a worker's application traffic
while preserving administration. The benchmark operator policy does not
include IAM writes or security-group rule changes.

The launch command will explicitly deny public IPv4 assignment for
workers, request tagged 8 GiB gp3 root volumes with deletion on
termination, and use standard CPU credit mode. The driver enforces four
instances and the run lifetime. The policy limits instance type, root
volume type and size, region, launch resources and cleanup targets.
The policy does not enforce an account-wide spend cap or a count limit.
Validate every launch via a dry run after binding the placeholder ARNs.
