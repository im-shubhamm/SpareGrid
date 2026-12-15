"""One isolated loopback trial per endpoint and response variant."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from hashlib import sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
import os
from pathlib import Path
import platform
import secrets
import sqlite3
import subprocess
import sys
from threading import Lock, Thread
import time
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
BASE = "3bf458e18346edfe6cb6bebfe23cfb6422152723"
ENDPOINTS = ("claim", "renew", "finish", "pair", "submit", "submit-batch", "status", "download")
VARIANTS = ("empty", "truncated-json", "list", "missing", "wrong-type", "non-utf8",
            "html-502", "html-504", "partial-delivery")
FIXTURE = b"SpareGrid response matrix fixture"
LEASE = 5
SETUP_LOCK = Lock()


def load_api(source):
    sys.path.insert(0, str(ROOT))
    spec = importlib.util.spec_from_file_location("matrix_compute_api", source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def child():
    api = load_api(os.environ["MATRIX_SOURCE"])
    sys.argv = [sys.argv[0], *sys.argv[2:]]
    if sys.argv[1] == "pair":
        api.getpass.getpass = lambda _: os.environ["MATRIX_INVITE"]
    if sys.argv[1] == "work":
        execute = api.execute

        def observed(kind, data):
            time.sleep(float(os.environ["MATRIX_COMPUTE_DELAY"]))
            result = execute(kind, data)
            print("MATRIX_COMPUTED", flush=True)
            return result

        api.execute = observed
    if os.environ.get("MATRIX_OBSERVE_BUDGET") == "1":
        request = api.request

        def timed_request(path, *args, **kwargs):
            started = time.monotonic()
            try:
                return request(path, *args, **kwargs)
            finally:
                event = dict(path=path, start=started, end=time.monotonic(),
                             timeout=kwargs.get("timeout", 5))
                print("MATRIX_REQUEST " + json.dumps(event), flush=True)

        api.request = timed_request
    try:
        api.main()
    except Exception as error:
        invalid_reply = getattr(api, "InvalidReply", None)
        if invalid_reply is not None and isinstance(error, invalid_reply):
            raise SystemExit(str(error)) from None
        raise


def decode_call(port, path, token=None, body=None):
    status, payload = upstream(port, "GET" if body is None else "POST", path,
                               "Bearer " + token if token else None,
                               None if body is None else json.dumps(body).encode())
    if status >= 400:
        raise RuntimeError((path, status, payload))
    return json.loads(payload)


def upstream(port, method, path, auth, body):
    conn = HTTPConnection("127.0.0.1", port, timeout=4)
    headers = {"Content-Type": "application/json"}
    if auth:
        headers["Authorization"] = auth
    try:
        conn.request(method, path, body, headers)
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def substitute(endpoint, variant, status, payload):
    if variant == "partial-delivery":
        return status, payload[:max(1, len(payload)//2)], len(payload)
    if variant.startswith("html-"):
        raw = b"<html>gateway error</html>"
        return int(variant[-3:]), raw, len(raw)
    wrong = {
        "claim": {"job": ["invalid"]}, "renew": {"accepted": True, "remaining_seconds": "bad"},
        "finish": {"accepted": "bad"}, "pair": 123, "submit": {"id": 123},
        "submit-batch": {"id": 123}, "status": {"state": 123},
        "download": {"state": "complete", "kind": "checksum", "result": 123},
    }
    raw = {"empty": b"", "truncated-json": b'{"', "list": b"[]", "missing": b"{}",
           "wrong-type": json.dumps(wrong[endpoint]).encode(), "non-utf8": b"\xff"}[variant]
    return 200, raw, len(raw)


def start(stack, server):
    thread = Thread(target=server.serve_forever, kwargs={"poll_interval": .01}, daemon=True)
    thread.start()
    stack.callback(server.server_close)
    stack.callback(server.shutdown)
    return server.server_port


def proxy_handler(port, target, endpoint, variant, trace, persistent=False):
    lock = Lock()

    class Proxy(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def handle_request(self):
            started = time.monotonic()
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length) if length else None
            status, payload = upstream(port, self.command, self.path,
                                       self.headers.get("Authorization"),
                                       body)
            with lock:
                inject = self.path == target and (persistent or not any(row["injected"] for row in trace))
                original = status
                declared = len(payload)
                if inject:
                    status, payload, declared = substitute(endpoint, variant, status, payload)
                trace.append(dict(at=time.monotonic(), start=started, path=self.path, injected=inject,
                                  upstream_status=original, status=status, delivered=len(payload),
                                  declared=declared, request_identity=None if self.path not in ("/renew", "/finish") else json.loads(body)))
            self.send_response(status)
            self.send_header("Content-Type", "text/html" if inject and variant.startswith("html-")
                             else "application/json")
            self.send_header("Content-Length", str(declared))
            self.end_headers()
            self.wfile.write(payload)
            self.close_connection = True

        do_POST = do_GET = handle_request
    return Proxy


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def run(source, out, endpoint, variant, seed, *, persistent=False, long_compute=False, until_complete=False):
    print(f"seed={seed} endpoint={endpoint} response={variant}", flush=True)
    folder = out / f"{seed}-{endpoint}-{variant}"
    folder.mkdir()
    api = load_api(source)
    db = folder / "queue.db"
    token = secrets.token_urlsafe(32)
    with SETUP_LOCK, patch.dict(os.environ, {
        "SPAREGRID_DB": str(db), "SPAREGRID_OWNER_TOKEN": token, "SPAREGRID_OWNER_TOKEN_SHA256": "",
        "SPAREGRID_TRANSACTION_HISTORY": "0", "SPAREGRID_HISTORY": "",
    }), patch.object(api, "serve") as capture:
        api.coordinator()
    original_handler = capture.call_args.args[0]
    source_input = dict(kind="checksum", input=base64.b64encode(FIXTURE).decode())
    with ExitStack() as stack:
        port = start(stack, ThreadingHTTPServer(("127.0.0.1", 0), original_handler))

        def call(path, body=None, auth=token):
            return decode_call(port, path, auth, body)

        code = call("/pair/create", {})["code"]
        credential = {} if endpoint == "pair" else call(
            "/pair/redeem", dict(code=code, name="matrix"), auth=None)
        worker = endpoint in ("claim", "renew", "finish")
        job = None
        if worker or endpoint in ("status", "download"):
            job = call("/jobs", source_input)["id"]
        if endpoint in ("status", "download"):
            lease = call("/claim", {"kinds": ["checksum"]}, credential["token"])["job"]
            call("/finish", dict(id=job, lease=lease["lease"], result="fixture"), credential["token"])
        target = {"pair": "/pair/redeem", "submit": "/jobs", "submit-batch": "/batches",
                  "status": f"/jobs/{job}", "download": f"/jobs/{job}"}.get(endpoint, "/" + endpoint)
        trace = []
        proxy = start(stack, ThreadingHTTPServer(("127.0.0.1", 0),
                       proxy_handler(port, target, endpoint, variant, trace, persistent)))
        url = f"http://127.0.0.1:{proxy}"
        credentials = folder / "worker-private.json"
        credential["url"] = url
        if endpoint != "pair":
            credentials.write_text(json.dumps(credential))
        fixture = folder / "input.bin"
        fixture.write_bytes(FIXTURE)
        args = {"pair": ["pair", "matrix", "--credentials", str(credentials)],
                "submit": ["submit", "checksum", str(fixture)],
                "submit-batch": ["submit-batch", "checksum", str(fixture)],
                "status": ["status", str(job)],
                "download": ["download", str(job), str(folder / "download.bin")]}.get(
                    endpoint, ["work", "--credentials", str(credentials), "--kind", "checksum"])
        env = dict(os.environ, MATRIX_SOURCE=str(source), MATRIX_INVITE=code,
                   MATRIX_OBSERVE_BUDGET="1" if persistent else "0",
                   MATRIX_COMPUTE_DELAY=("7.5" if long_compute else "6.2" if persistent else "2.7")
                   if endpoint == "renew" else "0",
                   SPAREGRID_OWNER_TOKEN=token, SPAREGRID_URL=url)
        log = folder / "client.log"
        try:
            with log.open("wb") as stream:
                process = subprocess.Popen([sys.executable, __file__, "--child", *args],
                                           cwd=ROOT, env=env, stdout=stream, stderr=stream)
                stack.callback(stop, process)
                deadline = time.monotonic() + (10 if long_compute else 6.4 if persistent else 5.3 if worker else 4)
                while process.poll() is None and time.monotonic() < deadline:
                    if until_complete:
                        relevant = [row for row in trace if row["path"] == target]
                        if len(relevant) >= 2 and any(row["path"] == "/finish" for row in trace):
                            latest_finish = max(row["at"] for row in trace if row["path"] == "/finish")
                            observed = any(row["path"] == "/claim" and row["at"] > latest_finish
                                           for row in trace)
                            if observed:
                                break
                    time.sleep(.025)
                text = log.read_text(errors="replace")
                with closing(sqlite3.connect(db)) as conn:
                    tasks = conn.execute("SELECT state,attempts,result FROM jobs").fetchall()
                    terminals = conn.execute("SELECT COUNT(*) FROM task_events WHERE kind='complete'").fetchone()[0]
                    paired = conn.execute("SELECT COUNT(*) FROM compute_workers").fetchone()[0]
                injected = next(row for row in trace if row["injected"])
                assert injected["upstream_status"] in (200, 201)
                computed = text.count("MATRIX_COMPUTED")
                completed = sum(row[0] == "complete" for row in tasks)
                result = dict(seed=seed, endpoint=endpoint, variant=variant, arm="short", worker_alive=(
                    process.poll() is None if worker else None), exit=process.poll(),
                    heartbeat=("crashed" if "Exception in thread" in text else
                               "survived handling" if endpoint == "renew" else "not targeted"),
                    jobs=[dict(state=s, attempt=a, result=r) for s,a,r in tasks],
                    terminal_events=terminals, completed_computations=computed if worker else None,
                    waste=max(0, computed-completed) if worker else None,
                    paired=paired if endpoint == "pair" else None,
                    credentials_written=credentials.exists() if endpoint == "pair" else None,
                    target_requests=sum(row["path"] == target for row in trace),
                    download_bytes=(folder / "download.bin").stat().st_size
                                   if (folder / "download.bin").exists() else None,
                    long_compute=long_compute, traceback=next((line for line in reversed(text.splitlines())
                                    if "Error:" in line or "IncompleteRead:" in line or "Exception:" in line), None))
                if worker:
                    assert terminals <= 1 and all(
                        s != "complete" or json.loads(r) == sha256(FIXTURE).hexdigest()
                        for s,a,r in tasks)
                (folder / "proxy.json").write_text(json.dumps(trace, indent=2)+"\n")
                (folder / "result.json").write_text(json.dumps(result, indent=2)+"\n")
                return result
        finally:
            stop(process)
            credentials.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out", type=Path)
    parser.add_argument("--source", type=Path)
    parser.add_argument("--source-commit", default=BASE)
    parser.add_argument("--long-renew-only", action="store_true")
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir()
    source = out / "stock.py"
    source.write_bytes(args.source.read_bytes() if args.source else subprocess.check_output(
        ["git", "show", f"{BASE}:compute_api.py"], cwd=ROOT))
    load_api(source)
    from compute_queue import ComputeQueue
    claim, renew = ComputeQueue.claim, ComputeQueue.renew
    cases = ([("renew", "empty")] if args.long_renew_only else
             [(endpoint, variant) for endpoint in ENDPOINTS for variant in VARIANTS])
    with patch.object(ComputeQueue, "claim", lambda q,w,k,**kw: claim(q,w,k,LEASE,**kw)), \
         patch.object(ComputeQueue, "renew", lambda q,j,w,l,**kw: renew(q,j,w,l,LEASE,**kw)), \
         ThreadPoolExecutor(max_workers=3) as pool:
        futures = [pool.submit(run, source, out, e, v, (78300 if args.long_renew_only else 77100)+i,
                               long_compute=args.long_renew_only)
                   for i, (e,v) in enumerate(cases)]
        with (out / "runs.jsonl").open("w") as stream:
            for f in futures:
                stream.write(json.dumps(f.result()) + "\n")
                stream.flush()
    (out / "machine.json").write_text(json.dumps(dict(
        commit=args.source_commit, source_sha256=sha256(source.read_bytes()).hexdigest(),
        machine=platform.platform(), cores=os.cpu_count(),
        python=platform.python_version(), sqlite=sqlite3.sqlite_version, lease_s=LEASE,
        treatments=len(cases), per_cell=1), indent=2)+"\n")


if __name__ == "__main__":
    if sys.argv[1] == "--child":
        child()
    else:
        main()
