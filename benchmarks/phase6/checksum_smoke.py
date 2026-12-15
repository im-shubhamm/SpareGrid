"""Exercise a seeded lease handoff over private EC2 worker connections."""
import base64
from hashlib import sha256
import json
import os
from pathlib import Path
import random
import subprocess
import time

from hosts import aws
from smoke_hosts import main as verify_hosts

ROOT = Path(__file__).resolve().parents[2]
SOURCES = ("compute_api.py", "compute_queue.py", "compute_workloads.py", "protocol.py",
           "transaction_history.py")
REMOTE = """import json, os, secrets, subprocess, sys, time
from pathlib import Path
import compute_api as api
from urllib.error import HTTPError
from urllib.parse import urlsplit
command = json.load(sys.stdin)
os.environ["SPAREGRID_URL"] = command["url"]
token_file = Path("owner.token")
if command["op"] == "start":
    os.umask(0o077)
    token = secrets.token_urlsafe(32)
    token_file.write_text(token)
    env = dict(os.environ, SPAREGRID_OWNER_TOKEN=token, SPAREGRID_TRANSACTION_HISTORY="1",
               SPAREGRID_DB="queue.db", PORT="8080", BIND=urlsplit(command["url"]).hostname)
    with open("coordinator.log", "w") as log:
        process = subprocess.Popen([sys.executable, "compute_api.py", "serve"],
                      env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                      start_new_session=True)
    for _ in range(100):
        try:
            api.request("/pool", credentials={"token":token, "url":command["url"]})
            break
        except OSError:
            if process.poll() is not None:
                raise RuntimeError("Coordinator exited")
            time.sleep(.1)
    else:
        raise RuntimeError("Coordinator failed readiness probe")
    result = {"ready":True}
elif command["op"] == "owner":
    result = api.request(command["path"], command.get("body"),
                         credentials={"token":token_file.read_text(), "url":command["url"]})
elif command["op"] == "pair":
    result = api.request("/pair/redeem", command["body"], anonymous=True)
    os.umask(0o077)
    Path("worker.json").write_text(json.dumps(dict(result,url=command["url"])))
    result = {"worker":result["id"]}
elif command["op"] == "export":
    from transaction_history import export
    result = export(Path("queue.db"), Path("history.jsonl"))
else:
    credentials = json.loads(Path("worker.json").read_text())
    try:
        reply = api.request(command["path"], command["body"], credentials=credentials)
        result = {"status":200,"reply":reply}
    except HTTPError as error:
        result = {"status":error.code}
print(json.dumps(result))
"""


def provision_clients():
    verify_hosts()
    path = Path(os.environ["SPAREGRID_PHASE6_HOSTS"])
    hosts = json.loads(path.read_text())
    out = path.parent
    config = out / "ssh.config"

    def ssh(role, command, *, data=None, timeout=45):
        result = subprocess.run(["ssh", "-F", str(config), role, command], input=data,
                                capture_output=True, timeout=timeout)
        if result.returncode:
            diagnostic = result.stderr.decode(errors="replace")
            (out / f"{role}-error.log").write_text(diagnostic)
            raise RuntimeError(f"{role} command failed: {diagnostic.strip()}")
        return result.stdout

    for role in ("coordinator", "worker-1", "worker-2", "worker-3"):
        for name in SOURCES:
            ssh(role, f"mkdir -p sparegrid && cat > sparegrid/{name}", data=(ROOT / name).read_bytes())
        ssh(role, "cat > sparegrid/probe.py", data=REMOTE.encode())

    private = f"http://{hosts[0]['private']}:8080"

    def call(role, op, endpoint=None, body=None):
        data = json.dumps(dict(op=op, url=private,
                               path=endpoint, body=body)).encode()
        return json.loads(ssh(role, "cd sparegrid && python3 probe.py", data=data))

    call("coordinator", "start")
    for number in range(1,4):
        invite = call("coordinator","owner","/pair/create",{})["code"]
        call(f"worker-{number}","pair",body={"code":invite,"name":f"phase6-worker-{number}"})

    return out, hosts, ssh, call


def main():
    out, hosts, ssh, call = provision_clients()
    config = out / "ssh.config"
    repetitions = int(os.environ.get("SPAREGRID_PHASE6_REPETITIONS", "1"))
    if not 1 <= repetitions <= 20:
        raise ValueError("Set repetitions between one and twenty")
    results = []
    fault = os.environ.get("SPAREGRID_PHASE6_FAULT", "lease-expiry")
    controls = fault == "matched-controls"
    if controls:
        seeds = [*range(860201, 860204), *range(860301, 860304)]
    else:
        first_seed = {"lease-expiry": 860101, "vm-stop": 860201, "partition": 860301}[fault]
        seeds = range(first_seed, first_seed + repetitions)
    stop_vm = fault == "vm-stop"
    partition = fault == "partition"
    coordinator_ip = hosts[0]["private"]
    block_rule = f"priority 18060 to {coordinator_ip}/32 ipproto tcp dport 8080 prohibit"
    port_probe = (
        "python3 -c 'import socket; "
        f'socket.create_connection(("{coordinator_ip}", 8080), 3).close()' + "'"
    )
    for seed in seeds:
        print(f"seed={seed}",flush=True)
        data = random.Random(seed).randbytes(4096)
        checksum = sha256(data).hexdigest()
        batch = call("coordinator","owner","/batches",{"tasks":[
            {"kind":"checksum","label":str(seed),"input":base64.b64encode(data).decode()}
        ]})["id"]
        old = call("worker-1","worker","/claim",{"kinds":["checksum"]})["reply"]["job"]
        marker = time.monotonic()
        assert old["lease_seconds"] == 20
        if controls:
            body = {key:old[key] for key in ("id","lease","attempt","protocol_version")}
            completion = dict(body, result=checksum)
            assert call("worker-1","worker","/finish",completion)["status"] == 200
            completed = time.monotonic() - marker
            assert call("worker-1","worker","/finish",completion)["status"] == 200
            report = call("coordinator","owner",f"/batches/{batch}")
            assert sum(e["kind"] == "complete" for e in report["events"]) == 1
            result = call("coordinator","owner",f"/jobs/{old['id']}")
            assert result["result"] == checksum and result["attempts"] == 1
            row = dict(seed=seed, jobs=1, terminal_events=1, lease_s=20, checksum=checksum,
                       fault="uninterrupted-control", claim_reply_to_completion_reply_s=completed)
            results.append(row)
            with (out/"recovery.jsonl").open("a") as journal:
                journal.write(json.dumps(row) + "\n")
            continue
        assert call("worker-2","worker","/claim",{"kinds":["checksum"]})["reply"]["job"] is None
        stop_at = None
        stop_transition = None
        if stop_vm:
            stop_at = time.monotonic()
            response = aws("ec2", "stop-instances", "--instance-ids", hosts[1]["id"])
            stop_transition = response["StoppingInstances"][0]["CurrentState"]["Name"]
            assert stop_transition in ("stopping", "stopped")
        elif partition:
            ssh("worker-1", port_probe)
            ssh("worker-1", "sudo ip rule add " + block_rule)
            stop_at = time.monotonic()
            ssh("worker-1", f"if {port_probe} 2>/dev/null; then exit 1; fi")
        end = marker + 35
        while time.monotonic() < end:
            next_job = call("worker-2","worker","/claim",{"kinds":["checksum"]})["reply"]["job"]
            if next_job:
                break
            time.sleep(.25)
        else:
            raise RuntimeError("Second worker did not obtain the expired job")
        reclaim_at = time.monotonic()
        reclaim_observed = reclaim_at-marker

        def finish(role, job):
            body = {key:job[key] for key in ("id","lease","attempt","protocol_version")}
            return call(role,"worker","/finish",dict(body,result=checksum))["status"]

        assert next_job["id"] == old["id"] and next_job["attempt"] > old["attempt"]
        assert finish("worker-2", next_job) == 200
        completion_observed = time.monotonic() - stop_at if stop_at is not None else None
        assert finish("worker-2", next_job) == 200
        if stop_vm:
            aws("ec2", "wait", "instance-stopped", "--instance-ids", hosts[1]["id"])
            aws("ec2", "start-instances", "--instance-ids", hosts[1]["id"])
            aws("ec2", "wait", "instance-running", "--instance-ids", hosts[1]["id"])
            deadline = time.monotonic() + 120
            while True:
                probe = subprocess.run(["ssh", "-F", str(config), "worker-1",
                                        "systemctl is-active sparegrid-expiry.timer"],
                                       capture_output=True, check=False, timeout=10)
                if probe.returncode == 0:
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError("Restarted worker did not expose its active expiry timer")
                time.sleep(2)
        healed_at = None
        if partition:
            ssh("worker-1", f"if {port_probe} 2>/dev/null; then exit 1; fi")
            ssh("worker-1", "sudo ip rule del " + block_rule)
            healed_at = time.monotonic()
            ssh("worker-1", port_probe)
        assert finish("worker-1", old) == 409
        report = call("coordinator","owner",f"/batches/{batch}")
        assert sum(e["kind"] == "complete" for e in report["events"]) == 1
        assert call("coordinator","owner",f"/jobs/{old['id']}")["result"] == checksum
        row = dict(seed=seed, jobs=1, old_attempt=old["attempt"],
                   new_attempt=next_job["attempt"], stale_status=409,
                   terminal_events=1, lease_s=20,
                   claim_reply_to_reclaim_reply_s=reclaim_observed, checksum=checksum)
        if stop_vm:
            row.update(fault="ec2-stop", stop_transition=stop_transition,
                       stop_request_to_reclaim_reply_s=reclaim_at-stop_at,
                       stop_request_to_completion_reply_s=completion_observed)
        if partition:
            row.update(fault="network-partition", partition_duration_s=healed_at-stop_at,
                       isolation_to_reclaim_reply_s=reclaim_at-stop_at,
                       isolation_to_completion_reply_s=completion_observed)
        results.append(row)
        with (out/"recovery.jsonl").open("a") as journal:
            journal.write(json.dumps(row)+"\n")
    history = call("coordinator","export")
    (out/"history.jsonl").write_text("".join(json.dumps(row)+"\n" for row in history))
    subprocess.run(["python3", "tools/check_history.py", "--require-terminal",
                    str(out/"history.jsonl")], cwd=ROOT, check=True)
    (out/"checksum-smoke.json").write_text(json.dumps(results, indent=2)+"\n")
    print(f"Verified {len(results)} EC2 checksum trials ({fault})",flush=True)


if __name__ == "__main__":
    main()
