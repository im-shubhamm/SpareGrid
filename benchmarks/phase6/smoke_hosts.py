"""Validate the temporary host topology and expiry timers before a workload."""
import json
import os
from pathlib import Path
import subprocess
import time

ROOT = Path(__file__).resolve().parents[2]
KEY = ROOT / ".sparegrid-local" / "phase6" / "id_ed25519"


def main():
    hosts_path = Path(os.environ["SPAREGRID_PHASE6_HOSTS"])
    hosts = json.loads(hosts_path.read_text())
    output = hosts_path.parent
    config = output / "ssh.config"
    config.write_text(f"""Host *
    User ec2-user
    IdentityFile {KEY}
    IdentitiesOnly yes
    BatchMode yes
    StrictHostKeyChecking accept-new
    UserKnownHostsFile {output / 'known_hosts'}
    ConnectTimeout 5

Host coordinator
    HostName {hosts[0]['public']}
""")
    with config.open("a") as file:
        for number, host in enumerate(hosts[1:], 1):
            if host["public"]:
                raise RuntimeError("Unexpected public address on worker")
            file.write(f"\nHost worker-{number}\n    HostName {host['private']}\n    ProxyJump coordinator\n")

    probe = (
        "cloud-init status --wait >/dev/null && "
        "systemctl is-active sparegrid-expiry.timer && "
        "hostname && uname -smr && getconf _NPROCESSORS_ONLN && "
        "grep MemTotal /proc/meminfo && python3 --version && "
        "chronyc tracking"
    )
    results = []
    for role, host in zip(("coordinator", "worker-1", "worker-2", "worker-3"), hosts):
        deadline = time.monotonic() + 120
        while True:
            result = subprocess.run(["ssh", "-F", str(config), role, probe],
                                    capture_output=True, text=True, timeout=90)
            if result.returncode == 0:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(f"{role} host validation failed: {result.stderr.strip()}")
            time.sleep(4)
        results.append(dict(role=role, instance=host["id"], zone=host["zone"],
                            details=result.stdout.splitlines()))
        (output / "host-checks.json").write_text(json.dumps(results, indent=2) + "\n")
        print(f"{role}: connected; expiry timer active", flush=True)


if __name__ == "__main__":
    main()
