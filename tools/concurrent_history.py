"""Run seeded concurrent worker fault schedules and replay committed effects."""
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
from transaction_history import export
from tools.check_history import check, Violation
from tools.randomized_history import CHILD

LEASE = 1.2
CHILD = CHILD.replace('    return execute(kind,data)',
                      '    elif mode=="loop":\n        time.sleep(.10)\n    return execute(kind,data)')
CHILD = CHILD.replace('compute_api.work_once(credentials,["checksum"])', '''
if mode=="loop":
    while True:
        if not compute_api.work_once(credentials, ["checksum"]):
            time.sleep(.05)
else:
    compute_api.work_once(credentials, ["checksum"])
''')


def until(predicate, *, seconds=10):
    deadline = time.monotonic()+seconds
    while time.monotonic()<deadline:
        result = predicate()
        if result:
            return result
        time.sleep(.01)
    raise TimeoutError("Expected fault checkpoint did not appear")


def one(seed, out):
    out.mkdir()
    rng = random.Random(seed)
    count, initial_workers = rng.randint(10,20),rng.randint(3,6)
    fixtures = [rng.randbytes(rng.randint(2048,8192)) for _ in range(count)]
    expected = [hashlib.sha256(data).hexdigest() for data in fixtures]
    faults = Counter()
    external = []
    with ExitStack() as stack:
        temp = Path(stack.enter_context(TemporaryDirectory()))
        database = temp/"queue.db"
        stack.enter_context(patch.dict(os.environ,dict(SPAREGRID_DB=str(database),
            SPAREGRID_TRANSACTION_HISTORY="1",SPAREGRID_HISTORY="",
            SPAREGRID_OWNER_TOKEN=secrets.token_urlsafe(32), SPAREGRID_OWNER_TOKEN_SHA256="")))
        claim,renew = ComputeQueue.claim, ComputeQueue.renew
        stack.enter_context(patch.object(ComputeQueue,"claim", lambda q,w,k,**kw:claim(q,w,k,LEASE,**kw)))
        stack.enter_context(patch.object(ComputeQueue,"renew", lambda q,j,w,l,**kw:renew(q,j,w,l,LEASE,**kw)))
        with patch.object(compute_api,"serve") as capture:
            compute_api.coordinator()
        server = ThreadingHTTPServer(("127.0.0.1",0),capture.call_args.args[0])
        thread = Thread(target=server.serve_forever,kwargs={"poll_interval":.01})
        thread.start()
        stack.callback(lambda:(server.shutdown(),thread.join(),server.server_close()))
        url = f"http://127.0.0.1:{server.server_port}"
        stack.enter_context(patch.dict(os.environ,{"SPAREGRID_URL":url}))
        workers = {}

        def pair(name):
            code = compute_api.request("/pair/create",{})["code"]
            worker = dict(compute_api.request("/pair/redeem",dict(name=name,code=code),anonymous=True),url=url)
            workers[worker["id"]] = worker
            return worker

        def start(worker,name,mode):
            marker = temp/name
            log = stack.enter_context((out/(name+".log")).open("wb"))
            proc = subprocess.Popen([sys.executable,"-c",CHILD,str(marker),mode],
                cwd=ROOT,stdout=log,stderr=log,
                env=dict(os.environ,SPAREGRID_TRIAL_CREDENTIALS=json.dumps(worker)))
            def cleanup():
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
            stack.callback(cleanup)
            return proc,marker

        def finish(identity, worker, result):
            try:
                compute_api.request("/finish",dict(identity,result=result),credentials=worker)
                status = 200
            except HTTPError as error:
                status = error.code
            external.append(dict(task=identity["id"],attempt=identity["attempt"],status=status))
            return status

        batch = compute_api.request("/batches",dict(tasks=[
            dict(kind="checksum",label=str(i),input=base64.b64encode(data).decode())
            for i,data in enumerate(fixtures)]))["id"]
        identities = [pair(f"worker-{i}") for i in range(initial_workers)]
        victims = [(identities[i],*start(identities[i],f"victim-{i}","hold")) for i in range(2)]
        old = [(worker,proc,marker,json.loads(until(lambda: marker.read_text() if marker.is_file() else None)))
               for worker,proc,marker in victims]
        rng.shuffle(old)
        killed, paused = old
        try:
            running = [start(w,f"worker-{i}","loop") for i,w in enumerate(identities[2:],2)]
            for proc,marker in running:
                until(marker.is_file)
            loops = [proc for proc,_ in running]
            if any(proc.poll() is not None for _,proc,_,_ in old):
                raise RuntimeError("Fault victim exited before the concurrent workload started")
            for worker,proc,marker,token in old:
                time.sleep(rng.uniform(.01,.04))
                if proc is killed[1]:
                    proc.kill()
                    proc.wait(timeout=3)
                    faults["injected_worker_crashes"]+=1
                else:
                    os.kill(proc.pid,signal.SIGSTOP)
                    _,status=os.waitpid(proc.pid,os.WUNTRACED)
                    if not os.WIFSTOPPED(status):
                        raise RuntimeError("Expected SIGSTOP")
                    faults["injected_worker_pauses"]+=1
            for worker,_,_,token in old:
                def handed_off():
                    info=snapshot(database)[token["id"]]
                    return info if info["attempts"]>token["attempt"] else None
                info=until(handed_off)
                if info["state"]=="running":
                    faults["reordered_finishes"]+=1
                if finish(token,worker,"stale")!=409:
                    raise RuntimeError("Stale completion accepted")
                faults["stale_rejections"]+=1

            loops.append(start(killed[0],"restarted","loop")[0])
            faults["worker_restarts"] += 1

            os.kill(paused[1].pid,signal.SIGCONT)
            time.sleep(LEASE/3+.05)
            paused[2].with_suffix(".release").touch()
            if paused[1].wait(timeout=5):
                raise RuntimeError("Resumed worker failed")

            def all_complete():
                statuses=snapshot(database)
                if any(proc.poll() is not None for proc in loops):
                    raise RuntimeError("Worker exited before drain")
                return statuses if len(statuses)==count and all(j["state"]=="complete" for j in statuses.values()) else None
            jobs=until(all_complete)
            for proc in loops:
                proc.terminate()
                proc.wait(timeout=5)
            batch_info=compute_api.request("/batches/"+batch)
            checks=[]
            for task in batch_info["tasks"]:
                key=task["id"]
                result=compute_api.request("/jobs/"+key)["result"]
                digest=expected[int(task["label"])]
                checks.append(dict(task=key,expected=digest,actual=result))
                final=jobs[key]
                if rng.choice((True,False)):
                    token=dict(id=key,lease=final["lease"],attempt=final["attempts"],protocol_version=2)
                    if finish(token,workers[final["worker"]],digest)!=200:
                        raise RuntimeError("Identical completion replay rejected")
                    faults["duplicate_finish_requests"]+=1
            rows=export(database,out/"history.jsonl")
            try:
                verdict=check(rows,require_terminal=True)
            except Violation as error:
                (out/"first-invalid-prefix.jsonl").write_text(
                    "".join(json.dumps(row)+"\n" for row in rows[:error.line]))
                raise
            if verdict!={"tasks":count,"terminal":count} or any(c["expected"]!=c["actual"] for c in checks):
                raise RuntimeError("Output mismatch or lost task")
            handoffs=sum(row["op"]=="update" and row["old_state"]["attempt"]>=1
                         and row["new_state"]["attempt"]>row["old_state"]["attempt"] for row in rows)
            return dict(seed=seed,tasks=count,workers=initial_workers,faults=dict(faults),
                        handoffs=handoffs,checks=checks,violations=0)
        except BaseException:
            if not (out/"history.jsonl").exists():
                export(database,out/"history.jsonl")
            raise
        finally:
            (out/"client-observations.json").write_text(json.dumps(external)+"\n")


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out",type=Path)
    parser.add_argument("--seed",type=int,default=74001)
    parser.add_argument("--runs",type=int,default=100)
    args=parser.parse_args()
    args.out.mkdir(parents=True,exist_ok=False)
    (args.out/"machine.json").write_text(json.dumps(dict(commit=subprocess.check_output(
        ["git","rev-parse","HEAD"],cwd=ROOT,text=True).strip(),os=platform.platform(),
        cores=os.cpu_count(),python=platform.python_version(),lease_seconds=LEASE))+"\n")
    for seed in range(args.seed,args.seed+args.runs):
        print(f"seed={seed}",flush=True)
        try:
            row=one(seed,args.out/str(seed))
        except Exception as error:
            (args.out/"failure.json").write_text(json.dumps(dict(seed=seed,error=repr(error)))+"\n")
            raise
        with (args.out/"runs.jsonl").open("a") as stream:
            stream.write(json.dumps(row)+"\n")


if __name__=="__main__":
    main()
