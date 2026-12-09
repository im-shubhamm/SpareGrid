"""Run a local SpareGrid benchmark suite. Credentials live in a temporary directory."""
import base64
from collections import Counter
import hashlib
import io
from http.client import HTTPException
import json
import os
from pathlib import Path
import platform
import random
import secrets
import subprocess as sp
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError

from PIL import Image

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from compute_api import request

OUT = Path(sys.argv[1]).resolve()
OUT.mkdir(parents=True, exist_ok=True)
rng = random.Random(8043)
os.chdir(ROOT)
PYTHON = sys.executable
PROCESSES = []
TOKEN = secrets.token_urlsafe(32)
os.environ.update(SPAREGRID_OWNER_TOKEN=TOKEN, SPAREGRID_OWNER_TOKEN_SHA256="",
                  SPAREGRID_URL="http://127.0.0.1:18099")

def write(file, value):
    with (OUT / file).open("a") as stream:
        stream.write(json.dumps(value) + "\n")

def cmd(*args):
    return sp.check_output(args, text=True).strip()

def wait(check, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.05)
    raise TimeoutError("Timed out waiting for benchmark condition")

def stop(process):
    if process.poll() is None:
        process.kill()
    process.wait()

def worker(directory, kind, hold=False):
    name = "worker-" + secrets.token_hex(6)
    credentials = directory / (name + ".json")
    marker = directory / (name + ".claim")
    invite = request("/pair/create", {})["code"]
    sp.run([PYTHON, "compute_api.py", "pair", name, "--credentials", str(credentials)],
           input=invite + "\n", text=True, check=True, capture_output=True)
    entry = ["benchmarks/worker.py", str(marker)] if hold else ["compute_api.py"]
    with (OUT / "workers.log").open("ab") as log:
        process = sp.Popen([PYTHON, *entry, "work", "--credentials", str(credentials),
                            "--kind", kind], stdout=log, stderr=log)
    PROCESSES.append(process)
    return process, credentials, marker

def submit(kind, payloads):
    tasks = [{"kind": kind, "input": base64.b64encode(data).decode(), "label": str(i)}
             for i, data in enumerate(payloads)]
    return request("/batches", {"tasks": tasks})["id"]

def batch(key):
    return request("/batches/" + key)

def finished(keys, count):
    snapshots = [batch(key) for key in keys]
    if any(s["counts"]["failed"] or s["counts"].get("cancelled") for s in snapshots):
        write("failure.jsonl", snapshots)
        raise RuntimeError("Unexpected failed or cancelled task")
    return snapshots if sum(s["counts"]["complete"] for s in snapshots) == count else None

def payloads(kind, n):
    gen = random.Random(271)
    for _ in range(n):
        if kind == "checksum":
            yield gen.randbytes(2 * 1024 * 1024)
        else:
            image = Image.frombytes("RGB", (768, 768), gen.randbytes(768 * 768 * 3))
            output = io.BytesIO()
            image.save(output, "JPEG", quality=90)
            yield output.getvalue()

def scaling(directory):
    for kind, count, chunk in [("checksum", 200, 5), ("thumbnail", 100, 20)]:
        files = list(payloads(kind, count))
        for trial in range(1, 6):
            order = list(range(1, 5))
            rng.shuffle(order)
            for n in order:
                workers = [worker(directory, kind)[0] for _ in range(n)]
                time.sleep(.3)
                start = time.time()
                keys = [submit(kind, files[i:i + chunk]) for i in range(0, count, chunk)]
                snapshots = wait(lambda: finished(keys, count))
                end = max(e["created"] for s in snapshots for e in s["events"]
                          if e["kind"] == "complete")
                write("scaling.jsonl", dict(kind=kind, tasks=count, workers=n, trial=trial,
                      seconds=end-start, tasks_per_second=count/(end-start),
                      payload_bytes=sum(map(len, files)), batches=keys,
                      events=[e for s in snapshots for e in s["events"]]))
                for p in workers:
                    stop(p)
                print(kind, trial, n, round(end-start, 3), flush=True)

def inject(victim):
    process, credentials, marker = victim
    wait(marker.exists)
    claim = json.loads(marker.read_text())
    killed = time.time()
    stop(process)
    return claim, killed, credentials

def failover(directory, lease):
    survivor = None
    for trial in range(1, 21):
        victim = worker(directory, "checksum", hold=True)
        key = submit("checksum", [b"failover synthetic fixture"])
        claim, killed, _ = inject(victim)
        if survivor is None:
            survivor = worker(directory, "checksum")[0]
        snapshot = wait(lambda: finished([key], 1))[0]
        handoff, complete = [next(e for e in snapshot["events"] if e["kind"] == state)
                             for state in ("reassigned", "complete")]
        assert snapshot["tasks"][0]["id"] == claim["id"]
        write("recovery.jsonl", dict(lease=lease, trial=trial, killed=killed,
              claim_seconds=handoff["created"]-killed,
              completion_seconds=complete["created"]-killed, events=snapshot["events"]))
        stop(survivor)
        survivor = None
        print("lease", lease, "trial", trial, flush=True)

def correctness(directory):
    for trial in range(1, 11):
        victims = [worker(directory, "checksum", hold=True) for _ in range(3)]
        files = [rng.randbytes(64 * 1024) for _ in range(100)]
        keys = [submit("checksum", files[i:i+25]) for i in range(0, 100, 25)]
        for _, _, marker in victims:
            wait(marker.exists)
        rng.shuffle(victims)
        killed = []
        for victim in victims:
            time.sleep(rng.uniform(.05, .45))
            killed.append(inject(victim))
            worker(directory, "checksum")
        snapshots = wait(lambda: finished(keys, 100))
        stale = {}
        for claim, kill_time, credentials in killed:
            try:
                request("/finish", dict(id=claim["id"], lease=claim["lease"],
                        result="intentionally invalid"), credentials=json.loads(credentials.read_text()))
            except HTTPError as error:
                stale[claim["id"]] = error.code
            else:
                stale[claim["id"]] = 200
        rows = []
        handoffs = 0
        for index, snapshot in enumerate(snapshots):
            events = snapshot["events"]
            handoffs += sum(e["kind"] == "reassigned" for e in events)
            completions = Counter(e["label"] for e in events if e["kind"] == "complete")
            for task in snapshot["tasks"]:
                job = request("/jobs/" + task["id"])
                expected = hashlib.sha256(files[index*25 + int(task["label"])]).hexdigest()
                rows.append(dict(id=task["id"], expected=expected, actual=job["result"],
                                 accepted_events=completions[task["label"]]))
        bad = sum(r["expected"] != r["actual"] or r["accepted_events"] != 1 for r in rows)
        write("correctness.jsonl", dict(trial=trial, tasks=len(rows), kills=len(killed),
              handoffs=handoffs, stale_status=stale, bad_results=bad, results=rows,
              kills_at=[t for _,t,_ in killed], batches=snapshots))
        if bad or len({r["id"] for r in rows}) != 100 or set(stale.values()) != {409}:
            raise RuntimeError("Correctness failure. See correctness.jsonl.")
        for p in PROCESSES:
            stop(p)
        print("correctness", trial, flush=True)

def main():
    import PIL
    hardware = (cmd("sysctl", "-n", "machdep.cpu.brand_string", "hw.physicalcpu",
                    "hw.logicalcpu", "hw.memsize") if sys.platform == "darwin"
                else cmd("lscpu"))
    write("machine.jsonl", dict(commit=cmd("git","rev-parse","HEAD"), hardware=hardware,
          os=platform.platform(), python=platform.python_version(), pillow=PIL.__version__,
          docker=cmd("docker","version","--format","{{.Server.Version}}"),
          compose=cmd("docker","compose","version"),
          docker_platform=cmd("docker","info","--format","{{.Architecture}} {{.NCPU}} {{.MemTotal}}")))
    with tempfile.TemporaryDirectory(prefix="sparegrid-bench-") as temp:
        directory = Path(temp)
        project = "sparegrid-bench-" + secrets.token_hex(4)
        for lease in (20, 5, 10):
            queue = directory / "compute_queue.py"
            source = (ROOT / "compute_queue.py").read_text()
            assert source.count("seconds=20") == 2
            queue.write_text(source.replace("seconds=20", f"seconds={lease}"))
            # Compose's override tag replaces the default port instead of merging it.
            override = directory / "override.yaml"
            override.write_text(f'services:\n  coordinator:\n    ports: !override\n'
                                f'      - "127.0.0.1:18099:8000"\n    volumes:\n'
                                f'      - "{queue}:/app/compute_queue.py:ro"\n')
            compose = ["docker","compose","-p",project,"-f","compose.compute.yaml","-f",str(override)]
            try:
                sp.run([*compose,"up","--build","-d"],check=True)
                def ready():
                    try:
                        return request("/pool")
                    except (URLError, HTTPException, OSError):
                        return None
                wait(ready, 30)
                if lease == 20:
                    scaling(directory)
                    correctness(directory)
                failover(directory, lease)
            finally:
                for process in PROCESSES:
                    stop(process)
                with (OUT / "coordinator.log").open("ab") as log:
                    sp.run([*compose,"logs","--no-color"],stdout=log,stderr=log)
                sp.run([*compose,"down","-v"],check=True)

if __name__ == "__main__":
    main()
