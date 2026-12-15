"""Provision short-lived Phase 6 hosts and run a locally supplied command."""
import argparse
import base64
import contextlib
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
LOCAL = ROOT / ".sparegrid-local" / "phase6"
RUN = "phase6-mumbai-v1"
TIMER = """#!/bin/bash
set -eu
deadline=$(date -u -d '+90 minutes' '+%Y-%m-%d %H:%M:%S UTC')
cat > /etc/systemd/system/sparegrid-expiry.service <<'UNIT'
[Service]
Type=oneshot
ExecStart=/usr/sbin/poweroff
UNIT
cat > /etc/systemd/system/sparegrid-expiry.timer <<UNIT
[Timer]
OnCalendar=$deadline
Persistent=true
AccuracySec=1s
[Install]
WantedBy=timers.target
UNIT
systemctl daemon-reload
systemctl enable --now sparegrid-expiry.timer
"""


def aws(service, action, *args, dry_run=False):
    result = subprocess.run(
        ["aws", service, action, *args, "--output", "json"],
        env=dict(os.environ, AWS_PROFILE="graybox-operator", AWS_DEFAULT_REGION="ap-south-1", AWS_PAGER=""),
        capture_output=True, text=True, check=False,
    )
    if dry_run and "DryRunOperation" in result.stderr:
        return None
    if result.returncode or dry_run:
        raise RuntimeError(f"{service} {action}: {result.stderr.split('Encoded authorization failure message:')[0].strip()}")
    return json.loads(result.stdout or "null")


def launch_request(subnet, group, public, instance_type):
    return dict(
        ImageId="ami-00dc9f6490c6c379b", InstanceType=instance_type, MinCount=1, MaxCount=1,
        KeyName="sparegrid-phase6-temporary", CreditSpecification={"CpuCredits": "standard"},
        MetadataOptions={"HttpTokens": "required"}, InstanceInitiatedShutdownBehavior="terminate",
        UserData=base64.b64encode(TIMER.encode()).decode(),
        BlockDeviceMappings=[dict(DeviceName="/dev/xvda",
                                  Ebs=dict(VolumeType="gp3", VolumeSize=8, DeleteOnTermination=True))],
        NetworkInterfaces=[dict(DeviceIndex=0, SubnetId=subnet, Groups=[group],
                                AssociatePublicIpAddress=public, DeleteOnTermination=True)],
        TagSpecifications=[dict(ResourceType=kind, Tags=[dict(Key="SpareGridRun", Value=RUN)])
                           for kind in ("instance", "volume")],
    )


def instances(*filters):
    results = aws("ec2", "describe-instances", "--filters", f"Name=tag:SpareGridRun,Values={RUN}", *filters)
    return [i for r in results["Reservations"] for i in r["Instances"]]


def cleanup():
    active = instances("Name=instance-state-name,Values=pending,running,stopping,stopped,shutting-down")
    live = [i["InstanceId"] for i in active if i["State"]["Name"] != "shutting-down"]
    if live:
        aws("ec2", "terminate-instances", "--instance-ids", *live)
    if active:
        aws("ec2", "wait", "instance-terminated", "--instance-ids", *(i["InstanceId"] for i in active))
    volumes = aws("ec2", "describe-volumes", "--filters", f"Name=tag:SpareGridRun,Values={RUN}")
    if volumes["Volumes"]:
        raise RuntimeError("Tagged volumes still present after termination; inspect before closing the run")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--instance-type", choices=("t4g.small", "t4g.micro"), default="t4g.small")
    parser.add_argument("--single-zone", choices=("ap-south-1a", "ap-south-1b", "ap-south-1c"))
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    plan = aws("freetier", "get-account-plan-state", "--region", "us-east-1")
    if (plan["accountPlanType"], plan["accountPlanStatus"]) != ("FREE", "ACTIVE"):
        raise SystemExit("AWS Free Plan must be active")
    groups = (LOCAL / "security-groups").read_text().splitlines()
    subnets = {r["zone"]: r["id"] for r in json.loads((LOCAL / "subnets.json").read_text())}
    requests = [launch_request(subnets[args.single_zone or zone], group, public, args.instance_type) for zone, group, public in (
        ("ap-south-1a", groups[0], True), ("ap-south-1a", groups[1], False),
        ("ap-south-1b", groups[1], False), ("ap-south-1b", groups[1], False),
    )]
    for request in requests:
        aws("ec2", "run-instances", "--cli-input-json", json.dumps(request), "--dry-run", dry_run=True)
    if not args.command:
        print("Four launch dry runs passed. No instances were launched.")
        return
    if instances("Name=instance-state-name,Values=pending,running,stopping,stopped,shutting-down"):
        raise SystemExit("A benchmark fleet already exists. Audit it before launching.")
    args.out.mkdir()
    hosts_file = args.out.resolve() / "hosts.json"
    with contextlib.ExitStack() as stack:
        stack.callback(cleanup)
        ids = []
        for n, request in enumerate(requests):
            request["ClientToken"] = f"{RUN}-{args.out.name}-{n}"
            response = aws("ec2", "run-instances", "--cli-input-json", json.dumps(request))
            ids.append(response["Instances"][0]["InstanceId"])
            (args.out / "instance-ids.json").write_text(json.dumps(ids) + "\n")
        aws("ec2", "wait", "instance-running", "--instance-ids", *ids)
        by_id = {i["InstanceId"]: i for i in instances()}
        hosts = [dict(id=i, private=by_id[i]["PrivateIpAddress"],
                      public=by_id[i].get("PublicIpAddress"), zone=by_id[i]["Placement"]["AvailabilityZone"]) for i in ids]
        hosts_file.write_text(json.dumps(hosts, indent=2) + "\n")
        subprocess.run(args.command, env=dict(os.environ, SPAREGRID_PHASE6_HOSTS=str(hosts_file)),
                       check=True, timeout=70 * 60)


if __name__ == "__main__":
    main()
