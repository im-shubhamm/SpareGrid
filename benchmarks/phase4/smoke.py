"""Run the first malformed-response smoke gate and its same-lease replay."""
import argparse
import base64
from contextlib import ExitStack
from hashlib import sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import platform
import random
import secrets
import signal
import socket
import sqlite3
from contextlib import closing
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, Lock, Thread
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "benchmarks" / "phase5"))
from launch import append
import compute_api as api
from tools.check_history import check
from transaction_history import export


def wait_for(probe, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = probe()
        if value:
            return value
        time.sleep(0.01)
    raise TimeoutError("Smoke gate timed out")


def close_process(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def proxy(port, target, fault, polled, trace):
    lock = Lock()

    class Forward(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            conn = HTTPConnection("127.0.0.1", port, timeout=5)
            try:
                conn.request("POST", self.path, body=body,
                             headers={"Authorization": self.headers["Authorization"],
                                      "Content-Type": "application/json"})
                upstream = conn.getresponse()
                payload = upstream.read()
            finally:
                conn.close()
            status = upstream.status
            job = json.loads(payload).get("job") if self.path == "/claim" and status == 200 else None
            with lock:
                inject = bool(target and job and not fault.is_set())
                if inject:
                    fault.set()
            started = time.monotonic()
            returned = b"" if inject else payload
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(returned)))
            self.end_headers()
            self.wfile.write(returned)
            if inject:
                append(trace, scenario="9b", endpoint=self.path, fault="empty HTTP 200",
                       start=started, status=status, upstream_bytes=len(payload),
                       client_bytes=len(returned), job=job["id"], attempt=job["attempt"],
                       lease=job["lease"], remaining_seconds=job["remaining_seconds"])
            elif target and job and fault.is_set():
                append(trace.parent / "replay.jsonl", endpoint=self.path, status=status,
                       job=job["id"], lease=job["lease"], attempt=job["attempt"])
            if self.path == "/finish" and status == 200:
                request = json.loads(body)
                append(trace.parent / "acknowledged.jsonl", endpoint=self.path,
                       job=request["id"], result=request["result"])
            polled.set()

    return ThreadingHTTPServer(("127.0.0.1", 0), Forward)


def run(out, seed):
    out.mkdir()
    rng = random.Random(seed)
    payloads = [rng.randbytes(256) for _ in range(rng.randint(10, 20))]
    workers = rng.randint(3, 6)
    print(f"scenario=9b seed={seed} arm=short audit=concurrent workers={workers} tasks={len(payloads)}",
          flush=True)
    db = out / "queue.db"
    fault = Event()
    marker = out / "proxy.jsonl"
    (out / "machine.json").write_text(json.dumps(dict(
        commit=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        host=platform.platform(), cores=os.cpu_count(), python=platform.python_version()), indent=2))
    with ExitStack() as stack:
        private = Path(stack.enter_context(TemporaryDirectory()))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        token = secrets.token_urlsafe(32)
        owner = dict(url=f"http://127.0.0.1:{port}", token=token)
        env = dict(os.environ, SPAREGRID_OWNER_TOKEN=token, SPAREGRID_OWNER_TOKEN_SHA256="",
                   SPAREGRID_DB=str(db), SPAREGRID_TRANSACTION_HISTORY="1", SPAREGRID_HISTORY="",
                   BIND="127.0.0.1", PORT=str(port))

        def spawn(name, *args):
            log = stack.enter_context((out / (name + ".log")).open("wb"))
            process = subprocess.Popen([sys.executable, str(ROOT / "compute_api.py"), *args],
                                       cwd=ROOT, env=env, stdout=log, stderr=log)
            stack.callback(close_process, process)
            return process

        server = spawn("coordinator", "serve")

        def ready():
            if server.poll() is not None:
                raise RuntimeError("Coordinator exited before listening")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=.2):
                    return True
            except OSError:
                return False

        wait_for(ready)
        processes, polls = [], []
        for index in range(workers):
            polled = Event()
            listener = proxy(port, index == 0, fault, polled, marker)
            thread = Thread(target=listener.serve_forever, kwargs={"poll_interval": .02}, daemon=True)
            thread.start()
            stack.callback(listener.server_close)
            stack.callback(listener.shutdown)
            invitation = api.request("/pair/create", {}, credentials=owner)["code"]
            conn = HTTPConnection("127.0.0.1", port, timeout=5)
            try:
                conn.request("POST", "/pair/redeem", json.dumps({"code": invitation,
                             "name": f"phase4-{index}"}), {"Content-Type":"application/json"})
                response = conn.getresponse()
                credential = json.loads(response.read())
                assert response.status == 201
            finally:
                conn.close()
            credential["url"] = f"http://127.0.0.1:{listener.server_port}"
            path = private / str(index)
            path.write_text(json.dumps(credential))
            path.chmod(0o600)
            processes.append(spawn(f"worker-{index}", "work", "--credentials", str(path), "--kind", "checksum"))
            polls.append(polled)

        wait_for(lambda: all(item.is_set() for item in polls))
        # Make the recipient of the first grant deterministic. Healthy peers
        # resume immediately after the targeted reply has been replaced.
        for process in processes[1:]:
            process.send_signal(signal.SIGSTOP)
        expected = {str(i): sha256(data).hexdigest() for i, data in enumerate(payloads)}
        (out / "input-checksums.json").write_text(json.dumps(expected))
        tasks = [dict(kind="checksum", label=str(i), input=base64.b64encode(data).decode())
                 for i, data in enumerate(payloads)]
        batch = api.request("/batches", {"tasks": tasks}, credentials=owner)["id"]
        append(out / "acknowledged.jsonl", endpoint="/batches", batch=batch, tasks=len(tasks))
        def alive():
            for index, process in enumerate(processes):
                log = (out / f"worker-{index}.log").read_text(errors="replace")
                if process.poll() is not None or "Traceback (most recent call last)" in log:
                    raise RuntimeError(f"Worker {index} exited or logged an exception")
            return True

        try:
            wait_for(lambda: alive() and marker.exists())
            wait_for(lambda: alive() and (out / "replay.jsonl").exists())
            def first_json(path):
                return json.loads(path.read_text().splitlines()[0])

            first = first_json(marker)
            replay = first_json(out / "replay.jsonl")
            assert all(first[key] == replay[key] for key in ("job", "lease", "attempt"))
            for process in processes[1:]:
                process.send_signal(signal.SIGCONT)
            wait_for(lambda: alive() and
                     api.request("/batches/" + batch, credentials=owner)["counts"].get("complete") == len(tasks))
            records = export(db, out / "history.jsonl")
            checked = check(records, require_terminal=True)
            with closing(sqlite3.connect(db)) as conn:
                rows = conn.execute("""SELECT jobs.id, batch_tasks.label, jobs.input, jobs.result
                    FROM jobs JOIN batch_tasks ON batch_tasks.job=jobs.id""").fetchall()
            assert len(rows) == len(tasks)
            assert {label: sha256(base64.b64decode(json.loads(value))).hexdigest()
                    for _,label,value,_ in rows} == expected
            actual = {job: json.loads(result) for job,_,_,result in rows}
            assert all(actual[job] == expected[label] for job,label,_,_ in rows)
            def acknowledged():
                rows = [json.loads(line) for line in (out/"acknowledged.jsonl").read_text().splitlines()
                        if line.endswith("}")]
                return {row["job"]: row["result"] for row in rows if row["endpoint"] == "/finish"} == actual
            wait_for(lambda: alive() and acknowledged())
            (out/"result.json").write_text(json.dumps(dict(seed=seed, arm="short", audit="concurrent",
                lease_s=first["remaining_seconds"], workers=workers, tasks=len(tasks), checker=checked,
                workers_alive=alive(), retry_gap_s=replay["at"]-first["at"]), indent=2)+"\n")
        except BaseException:
            records = export(db, out/"history.jsonl")
            from tools.check_history import Violation
            try:
                check(records)
            except Violation as error:
                records = records[:error.line]
            else:
                if marker.exists():
                    job = json.loads(marker.read_text().splitlines()[0])["job"]
                    end = next(i for i,row in enumerate(records,1) if
                               row.get("task") == job and row["op"] == "update")
                    records = records[:end]
            (out/"affected-prefix.jsonl").write_text("".join(json.dumps(row)+"\n" for row in records))
            raise
        finally:
            for process in processes[1:]:
                if process.poll() is None:
                    process.send_signal(signal.SIGCONT)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    run(parser.parse_args().output.resolve(), 77001)
