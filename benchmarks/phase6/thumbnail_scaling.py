"""Measure queue drain on one to three private EC2 worker VMs."""
import json
import os
from pathlib import Path
import random
import shlex
import subprocess
import sys
import time

from checksum_smoke import ROOT, provision_clients

LOCAL = ROOT / ".sparegrid-local" / "phase6"
FIXTURES = """import base64, io, json, random, sys
from hashlib import sha256
from pathlib import Path
from PIL import Image
from compute_workloads import THUMBNAIL_SIZE

seed = int(sys.argv[1])
rng = random.Random(seed)
expected, batches = {}, []
for block in range(3):
    tasks = []
    for index in range(48):
        tile = Image.frombytes("RGB", (24, 16), rng.randbytes(24 * 16 * 3))
        image = Image.new("RGB", (768, 768))
        for x in range(0, image.width, tile.width):
            for y in range(0, image.height, tile.height):
                image.paste(tile, (x, y))
        source = io.BytesIO()
        image.save(source, format="PNG")
        label = f"{seed}-{block}-{index}"
        tasks.append(dict(kind="thumbnail", label=label,
                          input=base64.b64encode(source.getvalue()).decode()))
        image.thumbnail(THUMBNAIL_SIZE)
        expected[label] = [list(image.size), sha256(image.tobytes()).hexdigest()]
    batches.append(tasks)
Path(f"expected-{seed}.json").write_text(json.dumps(expected))
for block, tasks in enumerate(batches):
    Path(f"input-{seed}-{block}.json").write_text(json.dumps({"tasks":tasks}))
"""

DRAIN = """import base64, io, json, sqlite3, sys, time
from collections import Counter
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from PIL import Image
from compute_api import request
from transaction_history import export
seed, url, *batches = sys.argv[1:]
creds = {"url":url, "token":Path("owner.token").read_text()}
deadline = time.monotonic() + 180
while True:
    statuses = [request("/batches/"+batch, credentials=creds) for batch in batches]
    counts = Counter()
    for status in statuses:
        counts.update(status["counts"])
    if counts["failed"] or counts["cancelled"] or time.monotonic() >= deadline:
        raise RuntimeError(f"Batch did not drain: {counts}")
    if counts["complete"] == 144:
        break
    time.sleep(.2)
expected = json.loads(Path(f"expected-{seed}.json").read_text())
tasks = [task for status in statuses for task in status["tasks"]]
assert len(tasks) == len(expected) == 144
assert {task["label"] for task in tasks} == set(expected)
ids = {task["id"] for task in tasks}
history = export("queue.db", "history.jsonl")
terminal = Counter(row["task"] for row in history if row["op"] == "terminal" and row["task"] in ids)
assert terminal == Counter({job:1 for job in ids})
claimed = [row for row in history if row["op"] == "update" and row["task"] in ids
           and row["new_state"]["state"] == "running" and row["old_state"]["state"] == "queued"]
assert len(claimed) == len(tasks)
workers = Counter(row["new_state"]["worker"] for row in claimed)
with closing(sqlite3.connect("queue.db")) as db:
    for task in tasks:
        result, attempts = db.execute("SELECT result,attempts FROM jobs WHERE id=?", (task["id"],)).fetchone()
        assert attempts == 1
        with Image.open(io.BytesIO(base64.b64decode(json.loads(result)))) as image:
            assert [list(image.size), sha256(image.tobytes()).hexdigest()] == expected[task["label"]]
first = min(row["at"] for row in claimed)
last = max(row["at"] for row in history if row["op"] == "terminal" and row["task"] in ids)
assert last > first
print(json.dumps(dict(tasks=len(tasks), seconds=last-first, tasks_per_second=len(tasks)/(last-first),
                      claims_by_worker=workers, verified=len(expected))))
"""


def pillow_wheel():
    candidates = sorted((LOCAL / "wheels").glob("pillow-11.3.0-cp39-cp39-*aarch64.whl"))
    if len(candidates) != 1:
        raise RuntimeError("Expected one pinned Pillow CPython 3.9 Arm64 wheel")
    return candidates[0]


def prepare():
    fixture_dir = LOCAL / "thumbnail-fixtures-v1"
    fixture_dir.mkdir(exist_ok=True)
    for seed in range(860400, 860406):
        subprocess.run([sys.executable, "-c", FIXTURES, str(seed)], cwd=fixture_dir,
                       env=dict(os.environ, PYTHONPATH=str(ROOT)), check=True)
    for path in fixture_dir.glob("input-*.json"):
        tasks = json.loads(path.read_text())["tasks"]
        assert sum(len(task["input"])*3//4 for task in tasks) < 11*1024*1024
    return fixture_dir


def main():
    if sys.argv[1:] == ["--prepare"]:
        print(prepare())
        return
    fixture_dir = LOCAL / "thumbnail-fixtures-v1"
    if len(tuple(fixture_dir.glob("*.json"))) != 24:
        raise RuntimeError("Run thumbnail_scaling.py --prepare before provisioning")
    wheel = pillow_wheel()
    out, hosts, ssh, call = provision_clients()
    coordinator = "coordinator"
    address = f"http://{hosts[0]['private']}:8080"
    roles = [f"worker-{i}" for i in range(1,4)]
    for role in [coordinator, *roles]:
        ssh(role, "cat > sparegrid/pillow.whl && cd sparegrid && python3 -m zipfile -e pillow.whl vendor",
            data=wheel.read_bytes())
    for path in sorted(fixture_dir.glob("*.json")):
        ssh(coordinator, f"cat > sparegrid/{path.name}", data=path.read_bytes())
    ssh(coordinator, "cat > sparegrid/drain.py", data=DRAIN.encode())
    import_version = "PYTHONPATH=sparegrid/vendor python3 -c 'import PIL; print(PIL.__version__)'"
    for role in [coordinator, *roles]:
        assert ssh(role, import_version).decode().strip() == "11.3.0"
    rtt = {}
    for role in roles:
        probe = """import json, socket, sys, time
samples = []
for _ in range(10):
    start = time.monotonic()
    with socket.create_connection((sys.argv[1], 8080), timeout=3):
        samples.append((time.monotonic()-start)*1000)
print(json.dumps(samples))
"""
        rtt[role] = json.loads(ssh(role, "python3 -c " + shlex.quote(probe) + " " + hosts[0]["private"]))
    (out/"rtt.json").write_text(json.dumps(rtt, indent=2)+"\n")

    rng = random.Random(860400)
    execution = [(True, 0, count) for count in (1,2,3)]
    for rep in range(1,6):
        execution.extend((False, rep, count) for count in rng.sample([1,2,3],3))
    for warmup, rep, count in execution:
        seed = 860400 + rep
        print(f"seed={seed} workers={count} warmup={warmup}", flush=True)
        batches = []
        for block in range(3):
            args = shlex.quote(json.dumps(dict(op="owner", url=address, path="/batches")))
            submit = (
                "import json,sys; from pathlib import Path; "
                "x=json.loads(sys.argv[1]); x['body']=json.loads(Path(sys.argv[2]).read_text()); "
                "print(json.dumps(x))"
            )
            cmd = f"cd sparegrid && python3 -c {shlex.quote(submit)} {args} input-{seed}-{block}.json | python3 probe.py"
            batches.append(json.loads(ssh(coordinator, cmd))["id"])
        processes = []
        try:
            start_at = time.time() + 5
            for role in roles[:count]:
                wait = f"import time; time.sleep(max(0,{start_at!r}-time.time()))"
                job = (f"python3 -c {shlex.quote(wait)}; "
                       "PYTHONPATH=vendor exec python3 compute_api.py work "
                       "--credentials worker.json --kind thumbnail")
                launch = ("cd sparegrid || exit; nohup sh -c " + shlex.quote(job)
                          + " </dev/null >> thumbnail.log 2>&1 & echo $!")
                pid = ssh(role, launch).decode().strip()
                processes.append((role, int(pid)))
            cmd = "cd sparegrid && PYTHONPATH=vendor python3 drain.py " + shlex.join([str(seed), address, *batches])
            row = json.loads(ssh(coordinator, cmd, timeout=240))
            if len(row["claims_by_worker"]) != count:
                raise RuntimeError(f"Expected {count} distinct completing workers; got {row['claims_by_worker']}")
            row.update(seed=seed, repetition=rep, workers=count, warmup=warmup)
            with (out/"thumbnail-runs.jsonl").open("a") as file:
                file.write(json.dumps(row)+"\n")
            print(f"verified={row['verified']} drain_s={row['seconds']:.3f}", flush=True)
        finally:
            for role, pid in processes:
                ssh(role, f"kill {pid}")
    history = call(coordinator, "export")
    (out/"history.jsonl").write_text("".join(json.dumps(row)+"\n" for row in history))
    subprocess.run(["python3", "tools/check_history.py", "--require-terminal", str(out/"history.jsonl")],
                   cwd=ROOT, check=True)


if __name__ == "__main__":
    main()
