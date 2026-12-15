"""Seeded loopback network smoke trials with matched clean runs."""
import argparse
import base64
from collections import Counter
from contextlib import ExitStack, closing
from hashlib import sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import platform
import random
import secrets
import socket
import sqlite3
import struct
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, Lock, Thread
import time
from types import SimpleNamespace

from smoke import ROOT, append, api, check, close_process, export, wait_for
from reply_matrix import start
from tools.check_history import Violation
from gate_checks import audit_gate

LEASE = int(os.environ.get("P4_LEASE", "4"))
MODES = ("concurrent", "serialized")


def child():
    role = sys.argv.pop(1)
    if role == "coordinator":
        if LEASE == 20:
            api.main()
            return
        from unittest.mock import patch
        from compute_queue import ComputeQueue
        claim, renew = ComputeQueue.claim, ComputeQueue.renew
        with patch.object(ComputeQueue, "claim", lambda q,w,k,**kw: claim(q,w,k,LEASE,**kw)), \
             patch.object(ComputeQueue, "renew", lambda q,j,w,l,**kw: renew(q,j,w,l,LEASE,**kw)):
            api.main()
        return

    trace = Path(os.environ["P4_CLIENT_TRACE"])
    seconds = float(os.environ["P4_COMPUTE"])
    skew = float(os.environ["P4_SKEW"])
    skew_seconds = float(os.environ["P4_DURATION"])
    request, execute, heartbeat = api.request, api.execute, api.heartbeat_guard
    first_compute = True
    offset = 0

    def wall():
        return time.time() + offset

    if skew:
        api.time = SimpleNamespace(time=wall, monotonic=time.monotonic, sleep=time.sleep)

    def observed(path, body=None, **kwargs):
        begin = time.monotonic()
        append(trace, event="send", path=path, start=begin,
               task=(body or {}).get("id"), attempt=(body or {}).get("attempt"),
               timeout=kwargs.get("timeout", 5))
        try:
            reply = request(path, body, **kwargs)
        except Exception as error:
            append(trace, event="error", path=path, start=begin, kind=type(error).__name__,
                   status=getattr(error, "code", None))
            raise
        metadata = {}
        if path == "/renew":
            metadata = dict(task=body["id"], attempt=body["attempt"],
                            deadline=begin + reply["remaining_seconds"])
        append(trace, event="reply", path=path, start=begin, **metadata)
        if path == "/finish" and reply["accepted"]:
            append(trace.parent / "acknowledged.jsonl", endpoint=path, job=body["id"], result=body["result"])
        return reply

    def computed(kind, source):
        nonlocal first_compute, offset
        if first_compute:
            first_compute = False
            if skew:
                offset = skew
                begin = time.monotonic()
                append(trace, event="skew-start", offset=wall()-time.time())
                time.sleep(skew_seconds)
                offset = 0
                append(trace, event="skew-end", start=begin)
            time.sleep(seconds)
        result = execute(kind, source)
        append(trace, event="computed", result=result)
        return result

    def guarded(credentials, job, identity, deadline, stopped, abandoned):
        append(trace, event="heartbeat-start", task=job["id"], attempt=job["attempt"],
               deadline=deadline[0])
        heartbeat(credentials, job, identity, deadline, stopped, abandoned)
        append(trace, event="heartbeat-end", task=job["id"], attempt=job["attempt"],
               abandoned=abandoned.is_set())

    api.request, api.execute, api.heartbeat_guard = observed, computed, guarded
    api.main()


def scenario(number, ordinal, expanded=False):
    if expanded:
        cell = ordinal // 2
        route = ("/claim", "/renew", "/finish")[cell % 3]
        if number in (1, 3):
            return route, "latency-jitter" if number == 1 else "lost-reply"
        if number == 2:
            return route, ("request-drop", "request-reset")[(cell // 3) % 2]
        if number == 8:
            return route, "duplicate-reordered"
        if number == 9:
            kinds = ("partial", "html-502", "html-504", "empty", "truncated",
                     "empty-object", "wrong-shape", "missing-field", "wrong-type")
            return route, kinds[(cell // 3) % len(kinds)]
    route = ("/claim", "/renew", "/finish")[ordinal % 3]
    if number == 9:
        return [("/claim", "empty"), ("/renew", "partial"), ("/finish", "wrong-shape"),
                ("/finish", "html-502"), ("/renew", "html-504")][ordinal]
    if number == 2:
        return "/finish", "request-reset" if ordinal % 2 else "request-drop"
    if number == 8:
        return ("/finish" if ordinal % 2 else "/claim"), "duplicate-reordered"
    fixed = {
        4: ("/finish", "held-pre-submit"),
        5: ("/claim", "slow-compute"),
        6: ("/renew", "partition"),
        7: ("/claim", "wall-clock-skew"),
        10: ("/claim", "trickle"),
    }
    if number == 1:
        return route, "latency-jitter"
    if number == 3:
        return route, "lost-reply"
    return fixed[number]


def read_jsonl(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.endswith("}")]


def rpc(port, path, token, body, timeout=max(8, LEASE + 6)):
    conn = HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        headers = {"Content-Type":"application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        conn.request("POST", path, body, headers)
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


class MissedGate(RuntimeError):
    """The intended fault boundary was not exercised."""


class Fault:
    def __init__(self, out, route, variant, duration, control):
        self.out = out
        self.route = route
        self.variant = variant
        self.duration = duration
        self.control = control
        self.release_peers = Event()
        self.armed = Event()
        self.lock = Lock()
        self.window = None
        self.done = Event()
        self.blocked_until = 0
        self.worker_ids = {}
        self.handoff = None
        self.upstream_job = None
        self.events = out / "proxy.jsonl"
        self.faults = out / "fault.jsonl"

    def partition_active(self):
        with self.lock:
            return (not self.control and self.variant in ("held-pre-submit", "partition")
                    and self.window is not None and not self.done.is_set())

    def wait_for_handoff(self, db, original):
        def observed_handoff():
            with closing(sqlite3.connect(db)) as connection:
                row = connection.execute("SELECT worker, attempts, lease FROM jobs WHERE id=?",
                                         (original["id"],)).fetchone()
            if not row or row[0] == self.worker_ids[0] or row[1] <= original["attempt"]:
                return None
            for event in read_jsonl(self.events):
                if (event["worker"] != 0 and self.worker_ids[event["worker"]] == row[0]
                        and event["endpoint"] == "/claim" and event["upstream"] == 200
                        and (event["task"], event["attempt"], event["lease"]) ==
                            (original["id"], row[1], row[2])):
                    return dict(worker_id=row[0], attempt=row[1], lease=row[2],
                                task=original["id"], proxy_request=event["request"])
            return None
        try:
            proof = wait_for(observed_handoff, 5)
        except TimeoutError as error:
            raise MissedGate("No higher attempt held by a distinct worker in both logs") from error
        append(self.faults, event="handoff", **proof)

    def mark(self, path, request_id, job=None, *, request=None):
        with self.lock:
            if self.window is not None or path != self.route:
                return False
            if path == "/claim" and job is None and self.variant not in ("trickle", "request-drop", "request-reset"):
                return False
            begin = time.monotonic()
            self.window = [begin, None]
            append(self.faults, event="start", endpoint=path, request=request_id,
                   variant=self.variant, control=self.control, start=begin,
                   planned_s=self.duration, task=job)
            if self.variant not in ("slow-compute", "wall-clock-skew"):
                self.release_peers.set()
            return True

    def finish(self, start_override=None, end_override=None):
        if self.done.is_set():
            return
        end = end_override if end_override is not None else time.monotonic()
        if start_override is not None:
            self.window[0] = start_override
        self.window[1] = end
        append(self.faults, event="heal", start=self.window[0], end=end,
               duration_s=end-self.window[0], control=self.control)
        self.done.set()


def stream_request(port, path, token, body, fault, db):
    start_at = time.monotonic()
    headers = (f"POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\n"
               f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n"
               "Connection: close\r\n\r\n").encode()
    with socket.create_connection(("127.0.0.1", port), timeout=max(8, LEASE + 6)) as conn:
        conn.sendall(headers)
        if fault.variant in ("request-reset", "request-drop"):
            conn.sendall(body[:len(body)//2])
            if fault.variant == "request-reset":
                conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            else:
                conn.shutdown(socket.SHUT_WR)
            append(fault.faults, event="request-cut", bytes_forwarded=len(body)//2, total=len(body))
            return None, b""
        conn.sendall(body[:1])
        with closing(sqlite3.connect(db, timeout=.25)) as probe:
            mark = time.monotonic()
            try:
                probe.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as error:
                append(fault.faults, event="writer-probe", acquired=False, error=str(error),
                       elapsed_s=time.monotonic()-mark)
                raise
            else:
                probe.rollback()
                append(fault.faults, event="writer-probe", acquired=True, elapsed_s=time.monotonic()-mark)
        for index, byte in enumerate(body[1:], 1):
            target = start_at + fault.duration * index/(len(body)-1)
            time.sleep(max(0, target-time.monotonic()))
            conn.sendall(bytes([byte]))
        append(fault.faults, event="body-finished", bytes_forwarded=len(body))
        from http.client import HTTPResponse
        response = HTTPResponse(conn)
        response.begin()
        return response.status, response.read()


def make_proxy(fault, port, index, db):
    class Forward(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            started = time.monotonic()
            body = self.rfile.read(int(self.headers["Content-Length"]))
            request = json.loads(body)
            token = self.headers["Authorization"].removeprefix("Bearer ")
            path = self.path
            identity = secrets.token_hex(5)
            status = delivered = response_write_at = None
            upstream = None
            hit = blocked_retry = False
            job = None
            try:
                if index and not fault.release_peers.wait(LEASE + 12):
                    raise TimeoutError("Peer gate never released")
                if index == 0 and (fault.partition_active() or time.monotonic() < fault.blocked_until):
                    blocked_retry = True
                    return
                if index==0 and fault.variant=="trickle" and not fault.armed.wait(10):
                    raise TimeoutError("Trickle was never armed")
                pre = fault.variant in ("request-drop", "request-reset", "held-pre-submit", "trickle", "partition")
                if index == 0 and pre and (path != "/claim" or fault.upstream_job is None):
                    hit = fault.mark(path, identity, request.get("id"), request=request)
                    if not hit and fault.partition_active():
                        blocked_retry = True
                        return
                if hit and not fault.control:
                    if fault.variant in ("request-drop","request-reset"):
                        stream_request(port, path, token, body, fault, db)
                        time.sleep(fault.duration)
                        fault.finish()
                        return
                    if fault.variant in ("partition", "held-pre-submit"):
                        time.sleep(fault.duration)
                        if fault.duration > LEASE:
                            try:
                                fault.wait_for_handoff(db, request)
                            except MissedGate as error:
                                fault.handoff = error
                                fault.finish()
                                return
                        if fault.variant == "partition":
                            fault.finish()
                            return
                    if fault.variant == "trickle":
                        status, payload = stream_request(port, path, token, body, fault, db)
                    else:
                        status, payload = rpc(port, path, token, body)
                else:
                    status, payload = rpc(port, path, token, body)
                upstream = status
                reply = json.loads(payload) if status == 200 else {}
                job = reply.get("job")
                if index == 0 and job:
                    fault.upstream_job = fault.upstream_job or job["id"]
                if index == 0 and not pre:
                    hit = fault.mark(path, identity, job["id"] if job else request.get("id"))
                if hit and fault.variant not in ("slow-compute", "wall-clock-skew"):
                    if fault.control:
                        pass
                    elif fault.variant == "latency-jitter":
                        time.sleep(fault.duration)
                    elif fault.variant == "lost-reply":
                        fault.blocked_until = time.monotonic()+fault.duration
                        time.sleep(fault.duration)
                        fault.finish()
                        return
                    elif fault.variant == "duplicate-reordered":
                        def duplicate():
                            time.sleep(fault.duration)
                            code, result = rpc(port, path, token, body)
                            copy = json.loads(result)
                            append(fault.faults, event="duplicate", request=identity,
                                   endpoint=path, status=code, job=copy.get("job"), accepted=copy.get("accepted"))
                            fault.finish()
                        Thread(target=duplicate, daemon=True).start()
                    elif fault.variant in ("empty","partial","wrong-shape","html-502","html-504",
                                           "truncated","empty-object","missing-field","wrong-type"):
                        time.sleep(fault.duration)
                        if fault.variant == "empty":
                            payload = b""
                        elif fault.variant == "wrong-shape":
                            payload = b"[]"
                        elif fault.variant == "truncated":
                            payload = payload[:max(1, len(payload)//2)]
                        elif fault.variant == "empty-object":
                            payload = b"{}"
                        elif fault.variant in ("missing-field", "wrong-type"):
                            field = "job" if path == "/claim" else "accepted"
                            if fault.variant == "missing-field":
                                reply.pop(field, None)
                            else:
                                reply[field] = "invalid"
                            payload = json.dumps(reply).encode()
                        elif fault.variant == "partial":
                            declared = len(payload)
                            payload = payload[:len(payload)//2]
                        else:
                            status = int(fault.variant[-3:])
                            payload = b"<html>Bad gateway</html>"
                    if fault.variant != "duplicate-reordered" or fault.control:
                        fault.finish()
                self.send_response(status)
                self.send_header("Content-Length", str(locals().get("declared", len(payload))))
                self.send_header("Content-Type", "application/json")
                # end_headers flushes the first response bytes to the client.
                response_write_at = time.monotonic()
                self.end_headers()
                self.wfile.write(payload)
                delivered = status
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                append(fault.events, worker=index, endpoint=path, request=identity, start=started,
                       upstream=upstream, status=delivered, response_write_at=response_write_at,
                       fault=hit, blocked_retry=blocked_retry,
                       task=job["id"] if job else request.get("id"),
                       lease=job["lease"] if job else request.get("lease"),
                       attempt=job["attempt"] if job else request.get("attempt"))

    return ThreadingHTTPServer(("127.0.0.1", 0), Forward)


def check_trickle(mode, decisions, begin, heal):
    # Serialized audit intentionally holds its observer lock while reading the body.
    if mode == "concurrent":
        assert any(event["worker"] and event["endpoint"] == "/finish" and event["status"] == 200
                   and begin <= event["at"] <= heal for event in decisions), "No peer finish during trickle"


def one(out, seed, number, ordinal, mode, control, *, expanded=False):
    out.mkdir()
    rng = random.Random(seed)
    count, workers = rng.randint(10,20), rng.randint(3,6)
    inputs = [rng.randbytes(256) for _ in range(count)]
    arm = "short" if ordinal % 2 == 0 else "long"
    duration = rng.uniform(.35,.48) if arm == "short" else LEASE + rng.uniform(.35,.55)
    route, variant = scenario(number, ordinal, expanded)
    print(f"seed={seed} scenario={number} endpoint={route} variant={variant} {arm} {mode} control={control}",
          flush=True)
    db = out/"queue.db"
    fault = Fault(out, route, variant, duration, control)
    expected = {str(i):sha256(data).hexdigest() for i,data in enumerate(inputs)}
    (out/"expected.json").write_text(json.dumps(expected)+"\n")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        port = sock.getsockname()[1]
    token = secrets.token_urlsafe(32)
    owner = dict(url=f"http://127.0.0.1:{port}",token=token)
    env = dict(os.environ, SPAREGRID_DB=str(db), SPAREGRID_OWNER_TOKEN=token,
               SPAREGRID_OWNER_TOKEN_SHA256="", PORT=str(port), BIND="127.0.0.1",
               SPAREGRID_HISTORY=str(out/"history.jsonl") if mode=="serialized" else "",
               SPAREGRID_TRANSACTION_HISTORY="1" if mode=="concurrent" else "0")
    with ExitStack() as stack:
        private = Path(stack.enter_context(TemporaryDirectory()))
        processes = []
        def spawn(name, *args, **updates):
            log = stack.enter_context((out/(name+".log")).open("wb"))
            process = subprocess.Popen([sys.executable, __file__, *args],
                                       cwd=ROOT, env=dict(env,**updates), stdout=log, stderr=log)
            stack.callback(close_process, process)
            return process

        server = spawn("coordinator","coordinator","serve")
        def ready():
            if server.poll() is not None:
                raise RuntimeError("Coordinator exited")
            try:
                with socket.create_connection(("127.0.0.1",port),timeout=.15):
                    return True
            except OSError:
                return False
        wait_for(ready)
        for index in range(workers):
            url = f"http://127.0.0.1:{start(stack,make_proxy(fault,port,index,db))}"
            code = api.request("/pair/create", {}, credentials=owner)["code"]
            status, payload = rpc(port,"/pair/redeem",None,json.dumps(
                dict(code=code,name=f"worker-{index}")).encode())
            assert status == 201
            path = private/str(index)
            credentials = json.loads(payload)
            fault.worker_ids[index] = credentials["id"]
            path.write_text(json.dumps(dict(credentials,url=url)))
            path.chmod(0o600)
            delay = LEASE + 1.5 if route=="/renew" else 0
            if number == 5:
                delay = .02 if control else duration
            if number == 7:
                delay = 0 if not control else duration
            processes.append(spawn(f"worker-{index}","worker","work","--credentials",str(path),
                "--kind","checksum",P4_CLIENT_TRACE=str(out/f"worker-{index}.jsonl"),
                P4_COMPUTE=str(delay if index==0 else .02),
                P4_SKEW=str((600 if ordinal%2==0 else -600) if number==7 and not index and not control else 0),
                P4_DURATION=str(duration)))
        tasks = [dict(kind="checksum",label=str(i),input=base64.b64encode(data).decode())
                 for i,data in enumerate(inputs)]
        begin = time.monotonic()
        batch = api.request("/batches",dict(tasks=tasks),credentials=owner)["id"]
        append(out/"acknowledged.jsonl",endpoint="/batches",batch=batch)
        fault.armed.set()
        def alive():
            for index, process in enumerate(processes):
                log = (out/f"worker-{index}.log").read_text(errors="replace")
                if process.poll() is not None or "Traceback (most recent call last)" in log:
                    raise RuntimeError(f"Worker {index} exited or reported an unhandled exception")
            return True
        def done():
            alive()
            if fault.handoff is not None:
                raise fault.handoff
            if number in (5,7) and fault.window and not fault.done.is_set():
                trace = read_jsonl(out/"worker-0.jsonl")
                event = next((e for e in trace if e["event"] == (
                    "skew-end" if number==7 and not control else "computed")), None)
                if event:
                    fault.finish(event.get("start"), event["at"])
                    fault.release_peers.set()
            return fault.done.is_set() and api.request("/batches/"+batch,credentials=owner)["counts"]["complete"] == count
        def history(require_terminal):
            path = out/"history.jsonl"
            if mode=="serialized":
                api.request("/pool",credentials=owner)
                records = read_jsonl(path)
                # Polls after the snapshot are outside this checked prefix.
                end = max(i for i,r in enumerate(records,1) if r["op"]=="snapshot")
                records = records[:end]
                (out/"checked-history.jsonl").write_text("".join(json.dumps(r)+"\n" for r in records))
            else:
                records = export(db,path)
            try:
                return check(records,require_terminal=require_terminal)
            except Violation as error:
                (out/"affected-prefix.jsonl").write_text("".join(
                    json.dumps(r)+"\n" for r in records[:error.line]))
                raise
        try:
            wait_for(done, 3 * LEASE + 20)
            completed_at = time.monotonic()
            begin_fault, measured_heal = fault.window
            heal = begin_fault+duration if control else measured_heal
            wait_for(lambda: alive() and time.monotonic() >= heal+1, duration+4)
            checked = history(True)
            with closing(sqlite3.connect(db)) as conn:
                rows = conn.execute("""SELECT jobs.id, batch_tasks.label, jobs.input, jobs.result,
                    (SELECT count(*) FROM task_events WHERE job=jobs.id AND kind IN ('complete','failed'))
                    FROM jobs JOIN batch_tasks ON batch_tasks.job=jobs.id""").fetchall()
                ids = conn.execute("SELECT id FROM batches").fetchall()
            assert ids == [(batch,)] and len(rows)==count
            for _, label, data, result, events in rows:
                assert events==1 and expected[label]==sha256(base64.b64decode(json.loads(data))).hexdigest()==json.loads(result)
            expected_acks = {job:json.loads(result) for job,_,_,result,_ in rows}
            matches = read_jsonl(out/"acknowledged.jsonl")
            acknowledged = [r for r in matches if r["endpoint"]=="/finish"]
            assert acknowledged and all(expected_acks.get(r["job"])==r["result"]
                                        for r in acknowledged)
            clients = {i:read_jsonl(out/f"worker-{i}.jsonl") for i in range(workers)}
            remaining = Counter()
            for i, entries in clients.items():
                for event in entries:
                    if event["event"]=="heartbeat-start":
                        remaining[i,event["task"],event["attempt"]]+=1
                    if event["event"]=="heartbeat-end":
                        remaining[i,event["task"],event["attempt"]]-=1
            assert not any(remaining.values()), remaining
            interval = heal-begin_fault
            decisions = read_jsonl(fault.events)
            marker = next(e for e in read_jsonl(fault.faults) if e["event"]=="start")
            hits = [e for e in decisions if e["fault"]]
            assert hits, "Fault gate had no correlated request"
            if not control and number == 3 and route == "/claim" and arm == "short":
                hit = hits[0]
                repeat = next((e for e in decisions if e["worker"]==0 and e["endpoint"]=="/claim"
                               and e["task"]==hit["task"] and e["status"]==200),None)
                assert repeat and (repeat["lease"],repeat["attempt"])==(hit["lease"],hit["attempt"])
            if not control and number == 3 and route == "/finish" and arm == "short":
                hit = hits[0]
                assert any(e["worker"] == 0 and e["endpoint"] == "/finish" and
                           e["task"] == hit["task"] and e["lease"] == hit["lease"] and
                           e["attempt"] == hit["attempt"] and e["status"] == 200
                           for e in decisions), "No successful same-lease finish retry"
            if not control and number == 4:
                original = hits[0]
                assert original["upstream"] == (409 if arm=="long" else 200), hits
                retries = [event for event in decisions if event["worker"] == 0
                           and event["endpoint"] == "/finish" and event["request"] != original["request"]
                           and (event["task"], event["lease"], event["attempt"]) ==
                               (original["task"], original["lease"], original["attempt"])
                           and begin_fault <= event["start"] < heal]
                assert all(event["blocked_retry"] and event["upstream"] is None for event in retries), retries
            if not control and number == 5 and arm=="long":
                assert any(e["worker"]==0 and e["endpoint"]=="/renew" and e["status"]==200
                           and e["task"]==marker["task"] for e in decisions)
            if not control and number == 6 and arm=="long":
                original = next(e for e in clients[0] if e["event"]=="heartbeat-start")
                assert any(e["event"]=="heartbeat-end" and e["task"]==original["task"] and
                           e["attempt"]==original["attempt"] and e["abandoned"] for e in clients[0])
                assert not any(e["event"]=="send" and e.get("path")=="/finish"
                               and e["task"]==original["task"] and e["attempt"]==original["attempt"]
                               for e in clients[0])
            if not control and number == 10:
                check_trickle(mode, decisions, begin_fault, heal)
            confirmed = next((e["deadline"]-begin_fault for e in reversed(clients[0])
                              if "deadline" in e and e["task"]==marker["task"]
                              and e["at"] <= begin_fault), LEASE)
            budget = confirmed if route!="/claim" and 0<confirmed<=LEASE else LEASE
            retry = {}
            for i, entries in clients.items():
                sends = [e["at"] for e in entries if e["event"]=="send"]
                bins = Counter(int((at-heal)*10) for at in sends if heal<=at<heal+1)
                retry[i] = dict(during_rps=sum(begin_fault<=at<heal for at in sends)/max(interval,.001),
                                first_second=sum(bins.values()), busiest_100ms=max(bins.values(),default=0))
            result = dict(seed=seed, scenario=number, endpoint=route, variant=variant, arm=arm,
                          realized=("short" if interval<budget else "long"), control=control,
                          audit=mode, tasks=count, workers=workers, lease_s=LEASE,
                          duration_s=interval, budget_at_gate_s=budget, missed_gates=0, checker=checked,
                          retry_load=retry, elapsed_s=completed_at-begin)
            reasons = audit_gate(result, read_jsonl(fault.faults), decisions)
            if reasons:
                raise MissedGate("; ".join(reasons))
            (out/"result.json").write_text(json.dumps(result,indent=2)+"\n")
            return result
        except BaseException as error:
            append(out/"failure.jsonl", seed=seed, scenario=number, error=repr(error),
                   missed_gate=fault.window is None or isinstance(error, MissedGate), control=control)
            if not (out/"affected-prefix.jsonl").exists():
                try:
                    history(False)
                except (Violation,OSError,TimeoutError):
                    pass
            raise
        finally:
            fault.release_peers.set()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out",type=Path)
    parser.add_argument("--one",nargs=2,type=int,metavar=("SCENARIO","ORDINAL"))
    args=parser.parse_args()
    out=args.out.resolve()
    out.mkdir()
    (out/"machine.json").write_text(json.dumps(dict(machine=platform.platform(),
        cores=os.cpu_count(),python=platform.python_version(),lease_s=LEASE,
        commit=subprocess.check_output(["git","rev-parse","HEAD"],cwd=ROOT,text=True).strip()),indent=2)+"\n")
    schedule = [tuple(args.one)] if args.one else [(n,i) for n in range(1,11) for i in range(5)]
    for number, ordinal in schedule:
        seed = 79000 + number*10 + ordinal
        modes = MODES if ordinal==0 and number in (1,3,9) else ("concurrent",)
        for mode in modes:
            for control in (False,True):
                folder = out/f"{seed}-{mode}-{'control' if control else 'fault'}"
                result = one(folder,seed,number,ordinal,mode,control)
                append(out/"runs.jsonl",**result)


if __name__=="__main__":
    if len(sys.argv)>1 and sys.argv[1] in ("coordinator","worker"):
        child()
    else:
        main()
