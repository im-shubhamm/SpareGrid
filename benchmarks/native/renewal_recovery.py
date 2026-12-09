"""Record stock renewal-aware SIGKILL recovery on the coordinator host."""
from contextlib import closing
import hashlib
import json
import os
import sqlite3
from statistics import median, quantiles
import time
import sys
from threading import Event, Thread
from urllib.error import HTTPError

import run

seed = 3781
print(f"seed={seed}", flush=True)
commit = run.cmd("git", "rev-parse", "a3dabf2")
if run.cmd("git", "diff", "--name-only", commit, "--",
           "compute_api.py", "compute_queue.py", "compute_workloads.py", "protocol.py"):
    raise RuntimeError("Measured application files differ from a3dabf2")
run.write("machine.jsonl", dict(commit=commit, harness_commit=run.cmd("git","rev-parse","HEAD"),
          seed=seed, os=run.cmd("sw_vers"), hardware=run.cmd("sysctl","-n","machdep.cpu.brand_string",
          "hw.physicalcpu","hw.logicalcpu","hw.memsize")))
phases = ["after_claim","mid_task","after_compute"]
if "--smoke" not in sys.argv:
    phases = phases*7
    phases.pop()
run.rng.shuffle(phases)

def expiry(job):
    with closing(sqlite3.connect(run.db)) as connection:
        return connection.execute("SELECT expires FROM jobs WHERE id=?",(job,)).fetchone()[0]

for index, phase in enumerate(phases,1):
    with run.pool(20):
        before = run.memory()
        os.environ["BENCH_AFTER_COMPUTE_DELAY"] = "8"
        victim = run.worker("checksum",phase)
        fixture = run.rng.randbytes(256*1024)
        expected = hashlib.sha256(fixture).hexdigest()
        key = run.submit("checksum",[run.encode([fixture])])[0]
        run.wait(victim[2].exists)
        job = json.loads(victim[2].read_text())
        claimed_at = next(e["created"] for e in run.base.batch(key)["events"] if e["kind"]=="claimed")
        if phase == "mid_task":
            run.wait(lambda: expiry(job["id"]) > claimed_at+21,timeout=12)
        deadline = expiry(job["id"])
        if phase != "after_claim" and deadline <= claimed_at+21:
            raise RuntimeError(f"Trial {index} did not observe an extended lease")
        run.worker("checksum")
        done = Event()
        gaps = []
        def clock_samples():
            wall, mono = time.time(), time.monotonic()
            while not done.wait(.25):
                current_wall, current_mono = time.time(), time.monotonic()
                gap = (current_wall-wall)-(current_mono-mono)
                if abs(gap)>2:
                    gaps.append(gap)
                wall, mono = current_wall, current_mono
        monitor = Thread(target=clock_samples)
        monitor.start()
        try:
            held, killed, original = run.kill(victim)
            run.completed([key],1)
        finally:
            done.set()
            monitor.join()
        batch = run.base.batch(key)
        events = batch["events"]
        reclaim = [event for event in events if event["kind"]=="reassigned"]
        completion = [event for event in events if event["kind"]=="complete"]
        status = None
        try:
            run.request("/finish",dict(id=held["id"],lease=held["lease"],attempt=held["attempt"],
                        protocol_version=2,result="stale"),credentials=original)
        except HTTPError as error:
            status = error.code
        saved = run.request("/jobs/"+held["id"])
        run.sample("recovery.jsonl",dict(lease=20,phase=phase,trial=index,seed=seed,
                   killed=killed,deadline=deadline,claimed_at=claimed_at,events=events,
                   expected=expected,actual=saved["result"],stale_status=status,
                   interrupted=bool(gaps),clock_gaps=gaps,
                   claim_seconds=reclaim[0]["created"]-killed if reclaim else None,
                   completion_seconds=completion[0]["created"]-killed if completion else None),before)
        if len(reclaim)!=1 or len(completion)!=1 or status!=409 or saved["result"]!=expected:
            raise RuntimeError(f"Integrity failure in recovery trial {index}")
        print(index,phase,flush=True)
