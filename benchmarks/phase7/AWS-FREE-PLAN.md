# Optional AWS validation — approval required before launch

The local Phase 7 campaign covers coordinator process failure. This follow-up would stop and restart entire coordinator VMs while workers continue using the same endpoint. PostgreSQL and the proxy stay up on a separate support VM. The proposed scope is one Mumbai availability zone, with no database promotion or availability-zone failure test.

## Preflight and ceiling

1. Verify in Billing or with a read-only AWS call that the intended account is on the active **Free account plan**, with unexpired eligible credits and enough headroom after existing usage. AWS says the Free plan incurs no charges while active and ends when its duration or credit balance is exhausted. Keep it on Free and leave any upgrade flow without accepting it. The previously reported credit balance is historical. [AWS account plans](https://docs.aws.amazon.com/us_en/awsaccountbilling/latest/aboutv2/free-tier-plans.html) · [Free plan monitoring](https://docs.aws.amazon.com/us_en/awsaccountbilling/latest/aboutv2/tracking-free-tier-usage.html)
2. Verify Mumbai capacity and account-specific eligibility for three Arm `t4g.micro` VMs, the Amazon Linux AMI, minimum supported encrypted `gp3` root disks, and one temporary public IPv4 address on the support VM. Confirm the expected maximum credit usage before approval. Proposed limits are **60 minutes from first launch and at most US$1 of eligible AWS credits**, with zero out-of-pocket spend. The $1 is a go/no-go ceiling, not a measured cost. If pricing, eligibility, cleanup permissions, or credit headroom cannot be confirmed, keep the exercise local. [EC2 Free Tier eligibility](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-free-tier-usage.html) · [Public IPv4 pricing](https://aws.amazon.com/vpc/pricing/)
3. Use an existing suitable VPC and subnet. Launch only the three run-tagged instances with standard CPU credits and small root volumes set to delete on termination. Avoid creating a managed load balancer, RDS instance, NAT gateway, Elastic IP, or snapshot. The support VM uses a temporary auto-assigned public address for SSH only. Test work uses private coordinator and database addresses. Package private-node dependencies before launch and upload through the SSH jump host. [EC2 credit mode](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/burstable-performance-instances-how-to.html)

## Topology and test

- Two private EC2 instances run the exact measured coordinator build, one process per VM. The third VM runs the proxy and PostgreSQL on its private network. The Mac runs the workers and opens one SSH tunnel to the proxy URL for the whole campaign.
- Limit SSH on the support VM to the operator's current address, allow coordinator SSH only from that VM, allow the proxy to connect to coordinator ports, and permit database access only from the coordinators. Use a temporary SSH key, owner token and worker invites. Keep the PostgreSQL socket private to the test network.
- Use synthetic checksum inputs and matched uninterrupted controls. Stop one coordinator VM at a time and verify by instance state and logs that the other VM serves the same endpoint. Test rejoin through its original private address. Reconcile acknowledged completions with PostgreSQL, run the history checker, and verify independent output hashes and terminal-event counts. Record cloud stop-request time separately from the first observed VM state change and the first successful worker request.
- Start a local watchdog before launching. Record instance and volume IDs as they are created. Reserve teardown time within the 60-minute limit. Stop starting trials if provisioning or testing consumes that reserve. Stay with the run through teardown.

## Cleanup

1. Export logs, inputs, manifests and histories to the Mac. In the unconditional cleanup path, terminate every instance owned by this run by its recorded ID and wait for termination. A stopped instance is still part of the cleanup inventory. [EC2 termination behavior](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/how-ec2-instance-termination-works.html)
2. Query by recorded IDs and run tag to verify zero remaining test volumes, detached network interfaces or public IP allocations. Delete any run-owned orphan volume and remove test security group rules, groups and the temporary EC2 SSH key registration. Leave preexisting resources alone. [EBS deletion on termination](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/preserving-volumes-on-termination.html)
3. Recheck that the account remains on Free. Record remaining credits and the resource inventory. Check Billing after usage posts before reporting actual credit consumption.

No AWS resources were created to prepare this plan.
