"""Native benchmark driver. Run from the repository root with a fresh output path."""
import base64
from collections import Counter
from contextlib import contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import random
import re
import secrets
import socket
import sqlite3
import statistics
import subprocess as sp
import sys
import tempfile
import time
from urllib.error import HTTPError

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import importlib.util
helper = importlib.util.spec_from_file_location("bench_helpers", HERE.parent / "run.py")
base = importlib.util.module_from_spec(helper)
helper.loader.exec_module(base)

rng = random.Random(3781)
OUT = base.OUT
write = base.write
request = base.request
wait = base.wait
stop = base.stop
cmd = base.cmd
SUBMIT_TIMEOUT = 30
SWAPOUT_FLAG = 1024
directory = None
db = None
workers = []

def memory():
    vm = cmd("vm_stat")
    pressure = cmd("memory_pressure")
    return dict(swapouts=int(re.search(r"Swapouts:\s+(\d+)", vm)[1]),
                free_pages=int(re.search(r"Pages free:\s+(\d+)", vm)[1]),
                free_percent=int(re.search(r"free percentage:\s+(\d+)", pressure)[1]))

def sample(file, row, before):
    after = memory()
    write(file, dict(**row, memory_before=before, memory_after=after,
                     swap_flag=after["swapouts"]-before["swapouts"] >= SWAPOUT_FLAG))

@contextmanager
def pool(lease):
    global directory, db
    with tempfile.TemporaryDirectory(prefix="sparegrid-native-") as temp:
        directory = Path(temp)
        db = directory / "compute.db"
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        os.environ.update(SPAREGRID_URL=f"http://127.0.0.1:{port}",
                          SPAREGRID_OWNER_TOKEN=secrets.token_urlsafe(32))
        env = dict(os.environ, SPAREGRID_DB=str(db), BIND="127.0.0.1",
                   PORT=str(port), BENCH_LEASE=str(lease))
        with (OUT / "native-processes.log").open("ab") as log:
            server = sp.Popen([sys.executable,str(HERE/"server.py")],env=env,stdout=log,stderr=log)
            try:
                def ready():
                    if server.poll() is not None:
                        raise RuntimeError("Coordinator exited. See native-processes.log.")
                    try:
                        return request("/pool")
                    except OSError:
                        return None
                wait(ready, 10)
                yield
            finally:
                for p in workers:
                    stop(p)
                workers.clear()
                stop(server)

def worker(kind, phase=None):
    if phase is None:
        p, auth, marker = base.worker(directory, kind)
    else:
        name = "fault-" + secrets.token_hex(5)
        auth = directory / (name+".json")
        marker = directory / (name+".claim")
        code = request("/pair/create",{})["code"]
        sp.run([sys.executable,"compute_api.py","pair",name,"--credentials",str(auth)],
               input=code+"\n",text=True,capture_output=True,check=True)
        with (OUT/"native-processes.log").open("ab") as log:
            p = sp.Popen([sys.executable,str(HERE/"fault_worker.py"),str(marker),"work",
                          "--kind",kind,"--credentials",str(auth)],
                         env=dict(os.environ,BENCH_PHASE=phase,BENCH_SPLIT=str(rng.randrange(1,65536))),
                         stdout=log,stderr=log)
    workers.append(p)
    return p, auth, marker

def submit(kind, groups):
    keys = []
    for group in groups:
        tag = secrets.token_hex(8)
        body = json.dumps({"tasks":[dict(kind=kind,label=f"{tag}-{index}",input=data)
                                   for index,data in enumerate(group)]}).encode()
        port = int(os.environ["SPAREGRID_URL"].rsplit(":",1)[1])
        connection = http.client.HTTPConnection("127.0.0.1",port,timeout=SUBMIT_TIMEOUT)
        try:
            connection.request("POST","/batches",body,
                               {"Authorization":"Bearer "+os.environ["SPAREGRID_OWNER_TOKEN"]})
            response = connection.getresponse()
            payload = response.read()
            if response.status != 201:
                write("failure.jsonl", dict(tag=tag,status=response.status,response=payload.decode()))
                raise RuntimeError("Unexpected submission response")
            keys.append(json.loads(payload)["id"])
        except (OSError,http.client.HTTPException) as error:
            with sqlite3.connect(db) as check:
                audit = check.execute("SELECT batch,count(*) FROM batch_tasks WHERE label GLOB ? GROUP BY batch",
                                      (tag+"-*",)).fetchall()
            write("submission-errors.jsonl",dict(tag=tag,expected=len(group),audit=audit,error=repr(error)))
            raise
        finally:
            connection.close()
    return keys

def encode(files):
    return [base64.b64encode(data).decode() for data in files]

def groups(files, chunk):
    return [files[i:i+chunk] for i in range(0,len(files),chunk)]

def completed(keys, count):
    # Read-only progress avoids turning benchmark observation into SQLite writer traffic.
    def check():
        with sqlite3.connect(db) as connection:
            states = dict(connection.execute("SELECT state,count(*) FROM jobs GROUP BY state"))
        if states.get("failed") or states.get("cancelled"):
            write("failure.jsonl",dict(states=states,batches=[base.batch(key) for key in keys]))
            raise RuntimeError("Unexpected terminal task state")
        return states.get("complete") == count
    try:
        wait(check, 180)
    except TimeoutError:
        write("failure.jsonl",dict(batches=[base.batch(key) for key in keys]))
        raise
    with sqlite3.connect(db) as connection:
        return connection.execute("SELECT max(created) FROM task_events WHERE kind='complete'").fetchone()[0]

def scale_once(kind, files, n, mode, trial, warmup=False):
    with pool(20):
        before = memory()
        chunk = 20 if kind == "thumbnail" else 32
        batches = groups(files,chunk)
        if mode == "drain":
            keys = submit(kind,batches)
            started = time.time()
        for _ in range(n):
            worker(kind)
        if mode == "end_to_end":
            wait(lambda: len([w for w in request("/pool")["workers"] if w["state"]=="ready"])==n)
            started = time.time()
            keys = submit(kind,batches)
        end = completed(keys,len(files))
        seconds = end-started
        sample("warmup.jsonl" if warmup else "scaling.jsonl",
               dict(kind=kind,mode=mode,workers=n,trial=trial,tasks=len(files),seconds=seconds,
                    tasks_per_second=len(files)/seconds,payload_bytes=sum(len(base64.b64decode(x)) for x in files)),before)
        return seconds

def scaling():
    for kind in ("thumbnail","compress","checksum"):
        if kind == "thumbnail":
            fixture = encode(list(base.payloads(kind,32)))
        else:
            fixture = encode([rng.randbytes(256*1024) for _ in range(16)])
        count = 200 if kind == "checksum" else 256
        while True:
            data = [fixture[i%len(fixture)] for i in range(count)]
            elapsed = scale_once(kind,data,1,"drain",0,True)
            if kind == "checksum" or elapsed >= 22:
                break
            count *= 2
        scale_once(kind,data,1,"end_to_end",0,True)
        for trial in range(1,6):
            configurations = [(n,mode) for n in (1,2,3,4) for mode in ("drain","end_to_end")]
            rng.shuffle(configurations)
            for n,mode in configurations:
                elapsed = scale_once(kind,data,n,mode,trial)
                print("scaling",kind,mode,n,trial,round(elapsed,3),flush=True)

def kill(victim):
    p, auth, marker = victim
    wait(marker.exists)
    claim = json.loads(marker.read_text())
    timestamp = time.time()
    stop(p)
    return claim, timestamp, json.loads(auth.read_text())

def recovery():
    prior = OUT / "recovery.jsonl"
    saved = [json.loads(line) for line in prior.read_text().splitlines()] if prior.exists() else []
    completed_trials = {(row["lease"], row["trial"]): row for row in saved}
    if len(saved) != len(completed_trials) or any(
        row["stale_status"] != 409 or row["expected"] != row["actual"]
        or row["stored_results"] != 1 or row["completion_events"] != 1 for row in saved
    ):
        raise RuntimeError("Invalid saved recovery observations")
    for lease in (20,5,10):
        phases = ["after_claim","mid_task","after_compute"]*7
        phases.pop()
        rng.shuffle(phases)
        for trial,phase in enumerate(phases,1):
            checkpoint_state = rng.getstate()
            rng.randrange(1,65536)
            rng.randbytes(256*1024)
            key = lease,trial
            if key in completed_trials:
                if completed_trials[key]["phase"] != phase:
                    raise RuntimeError("Saved trial timing differs from the seeded schedule")
                continue
            rng.setstate(checkpoint_state)
            with pool(lease):
                before = memory()
                victim = worker("checksum",phase)
                fixture = rng.randbytes(256*1024)
                keys = submit("checksum",[encode([fixture])])
                wait(victim[2].exists)
                worker("checksum")
                claim,timestamp,original = kill(victim)
                completed(keys,1)
                snapshot = base.batch(keys[0])
                if snapshot["tasks"][0]["id"] != claim["id"]:
                    raise RuntimeError("Recovery observed an unexpected job")
                times = {e["kind"]: e["created"]-timestamp for e in snapshot["events"]}
                stale_status = None
                try:
                    request("/finish",dict(id=claim["id"],lease=claim["lease"],
                            result="deliberately invalid"),credentials=original)
                except HTTPError as error:
                    stale_status = error.code
                expected = hashlib.sha256(fixture).hexdigest()
                actual = request("/jobs/"+claim["id"])["result"]
                with sqlite3.connect(db) as connection:
                    stored = connection.execute("SELECT count(*) FROM jobs WHERE id=? AND state='complete' AND result IS NOT NULL",(claim["id"],)).fetchone()[0]
                completions = sum(e["kind"]=="complete" for e in snapshot["events"])
                sample("recovery.jsonl",dict(lease=lease,trial=trial,phase=phase,killed=timestamp,
                       claim_seconds=times["reassigned"],completion_seconds=times["complete"],
                       events=snapshot["events"],stale_status=stale_status,expected=expected,
                       actual=actual,stored_results=stored,completion_events=completions),before)
                if stale_status!=409 or expected!=actual or stored!=1 or completions!=1:
                    raise RuntimeError("Recovery correctness failure. See recovery.jsonl.")
                print("recovery",lease,trial,flush=True)

def correctness():
    for trial in range(1,11):
        with pool(20):
            before = memory()
            victims = [worker("checksum",rng.choice(["after_claim","mid_task","after_compute"])) for _ in range(3)]
            files = [rng.randbytes(256*1024) for _ in range(100)]
            keys = submit("checksum",groups(encode(files),25))
            for _,_,marker in victims:
                wait(marker.exists)
            rng.shuffle(victims)
            killed = []
            for victim in victims:
                time.sleep(rng.uniform(.05,.45))
                killed.append(kill(victim))
                worker("checksum")
            completed(keys,100)
            stale = {}
            for claim,_,auth in killed:
                try:
                    request("/finish",dict(id=claim["id"],lease=claim["lease"],attempt=claim["attempt"],protocol_version=2,
                                                      result="invalid stale result"),
                            credentials=auth)
                except HTTPError as error:
                    stale[claim["id"]] = error.code
                else:
                    stale[claim["id"]] = 200
            rows = []
            handoffs = 0
            for index,key in enumerate(keys):
                snapshot = base.batch(key)
                events = snapshot["events"]
                handoffs += sum(e["kind"]=="reassigned" for e in events)
                done = Counter(e["label"] for e in events if e["kind"]=="complete")
                for task in snapshot["tasks"]:
                    offset = int(task["label"].split("-")[-1])
                    expected = hashlib.sha256(files[index*25+offset]).hexdigest()
                    actual = request("/jobs/"+task["id"])["result"]
                    rows.append(dict(id=task["id"],expected=expected,actual=actual,accepted_events=done[task["label"]]))
            bad = sum(r["actual"]!=r["expected"] or r["accepted_events"]!=1 for r in rows)
            sample("correctness.jsonl",dict(trial=trial,tasks=len(rows),kills=len(killed),handoffs=handoffs,
                   stale_status=stale,bad_results=bad,results=rows,kills_at=[t for _,t,_ in killed]),before)
            if bad or len({r["id"] for r in rows})!=100 or set(stale.values())!={409}:
                raise RuntimeError("Correctness failure. See correctness.jsonl.")
            print("correctness",trial,flush=True)

if __name__ == "__main__":
    import PIL
    write("machine.jsonl",dict(commit=cmd("git","rev-parse","HEAD"),os=cmd("sw_vers"),
          cpu=cmd("sysctl","-n","machdep.cpu.brand_string"),cores=cmd("sysctl","-n","hw.physicalcpu","hw.logicalcpu"),
          ram_bytes=int(cmd("sysctl","-n","hw.memsize")),python=sys.version,pillow=PIL.__version__,
          docker=False,submit_timeout=SUBMIT_TIMEOUT,swap_flag_pages=SWAPOUT_FLAG))
    selected = sys.argv[2:] or ["scaling", "recovery", "correctness"]
    stages = {"scaling": scaling, "recovery": recovery, "correctness": correctness}
    for name in selected:
        stages[name]()
