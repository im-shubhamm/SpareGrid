"""Run reproducible worker fault schedules with an independent output oracle."""
import argparse
import base64
from collections import Counter
from contextlib import ExitStack
import hashlib
from http.server import ThreadingHTTPServer
import json
import os
from pathlib import Path
import platform
import random
import secrets
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import time
from unittest.mock import patch
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import compute_api
from compute_queue import ComputeQueue
from coordinator_history import snapshot
from tools.check_history import check, Violation

LEASE = 0.8
CHILD = """
import json,os,sys,time
from pathlib import Path
import compute_api

credentials=json.loads(os.environ["SPAREGRID_TRIAL_CREDENTIALS"])
marker=Path(sys.argv[1])
mode=sys.argv[2]
send=compute_api.request
execute=compute_api.execute
def request(path,*args,**kwargs):
    reply=send(path,*args,**kwargs)
    if path=="/claim" and reply["job"]:
        job=reply["job"]
        path=marker.with_suffix(".tmp")
        path.write_text(json.dumps({key:job[key] for key in ("id","lease","attempt","protocol_version")}))
        path.replace(marker)
    return reply
def scheduled(kind,data):
    if mode=="hold":
        while not marker.with_suffix(".release").exists():
            time.sleep(.01)
    elif mode=="slow":
        time.sleep(1.2)
    return execute(kind,data)
compute_api.request=request
compute_api.execute=scheduled
compute_api.work_once(credentials,["checksum"])
"""


def execute_seed(seed, out):
    rng = random.Random(seed)
    out.mkdir()
    history = out/"history.jsonl"
    mode = rng.choice(("kill","pause","slow"))
    fixture = rng.randbytes(8192)
    expected = hashlib.sha256(fixture).hexdigest()
    faults = Counter()
    with ExitStack() as stack:
        temp = Path(stack.enter_context(TemporaryDirectory()))
        database = temp/"queue.db"
        stack.enter_context(patch.dict(os.environ,dict(SPAREGRID_DB=str(database),
            SPAREGRID_HISTORY=str(history.resolve()),SPAREGRID_OWNER_TOKEN=secrets.token_urlsafe(32),
            SPAREGRID_OWNER_TOKEN_SHA256="")))
        claim, renew = ComputeQueue.claim, ComputeQueue.renew
        stack.enter_context(patch.object(ComputeQueue,"claim", lambda q,w,k,**kw:claim(q,w,k,LEASE,**kw)))
        stack.enter_context(patch.object(ComputeQueue,"renew", lambda q,j,w,l,**kw:renew(q,j,w,l,LEASE,**kw)))
        with patch.object(compute_api,"serve") as capture:
            compute_api.coordinator()
        server = ThreadingHTTPServer(("127.0.0.1",0),capture.call_args.args[0])
        thread = Thread(target=server.serve_forever,kwargs={"poll_interval":.01})
        thread.start()
        stack.callback(lambda:(server.shutdown(),thread.join(),server.server_close()))
        url = f"http://127.0.0.1:{server.server_port}"
        stack.enter_context(patch.dict(os.environ,dict(SPAREGRID_URL=url)))

        def pair(name):
            invite = compute_api.request("/pair/create",{})["code"]
            return dict(compute_api.request("/pair/redeem",dict(name=name,code=invite),
                                            anonymous=True),url=url)

        def start(worker, name, child_mode):
            marker = temp/name
            log = stack.enter_context((out/(name+".log")).open("wb"))
            proc = subprocess.Popen([sys.executable,"-c",CHILD,str(marker),child_mode],
                cwd=ROOT,stdout=log,stderr=log,
                env=dict(os.environ,SPAREGRID_TRIAL_CREDENTIALS=json.dumps(worker)))
            def cleanup():
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
            stack.callback(cleanup)
            return proc,marker

        def wait_marker(marker):
            end = time.monotonic()+5
            while not marker.exists() and time.monotonic()<end:
                time.sleep(.01)
            if not marker.exists():
                raise RuntimeError("Worker never reached its claim checkpoint")
            return json.loads(marker.read_text())

        def finish(identity, worker, result):
            try:
                compute_api.request("/finish",dict(identity,result=result),credentials=worker)
                return 200
            except HTTPError as error:
                return error.code

        batch = compute_api.request("/batches",dict(tasks=[dict(kind="checksum",label="seed",
                                input=base64.b64encode(fixture).decode())]))["id"]
        first = pair("original")
        proc,marker = start(first,"original","slow" if mode=="slow" else "hold")
        original = wait_marker(marker)
        final, winner = original, first
        if mode=="slow":
            faults["slow_tasks"] += 1
            if proc.wait(timeout=5):
                raise RuntimeError("Slow worker failed")
        else:
            time.sleep(rng.uniform(.01,.06))
            if mode=="kill":
                faults["injected_worker_crashes"] += 1
                proc.kill()
                proc.wait(timeout=5)
            else:
                faults["injected_worker_pauses"] += 1
                os.kill(proc.pid,signal.SIGSTOP)
                _, stopped = os.waitpid(proc.pid,os.WUNTRACED)
                if not os.WIFSTOPPED(stopped):
                    raise RuntimeError("Worker did not stop")
            expires = snapshot(database)[original["id"]]["expires"]
            time.sleep(max(0,expires-time.time())+.025)
            winner = pair("successor")
            job = compute_api.request("/claim",{"kinds":["checksum"]},credentials=winner)["job"]
            final = {key:job[key] for key in original}
            if final["attempt"] != original["attempt"]+1:
                raise RuntimeError("Successor did not get the next attempt")
            reorder = rng.choice((True,False))
            if reorder:
                faults["reordered_finishes"] += 1
                if finish(original,first,"stale")!=409:
                    raise RuntimeError("Reordered stale finish accepted")
            replacement,_ = start(winner,"successor","normal")
            if replacement.wait(timeout=5):
                raise RuntimeError("Successor process failed")
            if not reorder and finish(original,first,"stale")!=409:
                raise RuntimeError("Late stale finish accepted")
            if mode=="pause":
                os.kill(proc.pid,signal.SIGCONT)
                # Let the resumed heartbeat observe expiry before releasing compute.
                time.sleep(LEASE/3+.1)
                marker.with_suffix(".release").touch()
                if proc.wait(timeout=5):
                    raise RuntimeError("Resumed worker failed")
            else:
                faults["worker_restarts"] += 1
                restarted,_ = start(first,"restarted","normal")
                if restarted.wait(timeout=5):
                    raise RuntimeError("Restarted worker failed")
        for _ in range(rng.randint(1,3)):
            faults["duplicate_finish_requests"] += 1
            if finish(final,winner,expected)!=200:
                raise RuntimeError("Identical accepted finish did not replay")
        current = compute_api.request("/jobs/"+original["id"])
        compute_api.request("/pool")
        records = [json.loads(line) for line in history.read_text().splitlines()]
        try:
            verdict = check(records,require_terminal=True)
        except Violation as error:
            (out/"first-invalid-prefix.jsonl").write_text(
                "".join(json.dumps(row)+"\n" for row in records[:error.line]))
            raise
        if current["result"] != expected or verdict != {"tasks":1,"terminal":1}:
            raise RuntimeError("Output mismatch or lost task")
        if mode=="slow" and not any(row["op"]=="renew" and row["decision"]=="accepted"
                                    for row in records):
            raise RuntimeError("Slow task completed without an observed renewal")
        return dict(seed=seed, mode=mode,tasks=verdict["tasks"],faults=dict(faults),
                    expected=expected,actual=current["result"],
                    handoffs=sum(row["op"]=="claim" and row.get("attempt",0)==2
                                 and bool(row.get("changes")) for row in records),
                    stale_rejected=sum(row["op"] in ("finish","renew") and row.get("status")==409
                                       for row in records),
                    violations=0,history=str(history.relative_to(out.parent)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination",type=Path)
    parser.add_argument("--seed",type=int,default=73001)
    parser.add_argument("--runs",type=int,default=200)
    args = parser.parse_args()
    args.destination.mkdir(parents=True,exist_ok=False)
    machine = dict(commit=subprocess.check_output(["git","rev-parse","HEAD"],cwd=ROOT,text=True).strip(),
                   os=platform.platform(),python=platform.python_version(),cpu=platform.machine(),
                   cores=os.cpu_count(),lease_seconds=LEASE,first_seed=args.seed)
    (args.destination/"machine.json").write_text(json.dumps(machine,indent=2)+"\n")
    for seed in range(args.seed,args.seed+args.runs):
        print(f"seed={seed}",flush=True)
        directory = args.destination/str(seed)
        try:
            row = execute_seed(seed,directory)
        except Exception as error:
            (args.destination/"failure.json").write_text(json.dumps(dict(seed=seed,error=repr(error)))+"\n")
            raise
        with (args.destination/"runs.jsonl").open("a") as log:
            log.write(json.dumps(row)+"\n")


if __name__=="__main__":
    main()
