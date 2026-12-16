"""HTTP contract and transaction tests against an isolated PostgreSQL cluster."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from io import BytesIO
import base64
import hashlib
from http.client import HTTPConnection, RemoteDisconnected
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier, Thread
import time
import unittest
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from zipfile import ZipFile

from coordinator_proxy import Upstreams, handler
from postgres_queue import PostgresQueue, migrate
from tools.check_history import check

ROOT = Path(__file__).resolve().parents[1]


def free_port():
    with closing(socket.socket()) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def stop_process(process):
    process.terminate()
    try:
        process.wait(5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


class PostgresIntegration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dsn = os.environ["SPAREGRID_TEST_POSTGRES_DSN"]
        cls.stack = ExitStack()
        cls.addClassCleanup(cls.stack.close)
        cls.scratch = Path(cls.stack.enter_context(TemporaryDirectory()))
        migrate(cls.dsn)
        cls.audit = os.getenv("SPAREGRID_TEST_NO_AUDIT") != "1"
        if cls.audit:
            migrate(cls.dsn, history=True)
        cls.queue = PostgresQueue(cls.dsn, history=cls.audit)
        with cls.queue.transaction(write=False) as db:
            installed = db.execute("""SELECT EXISTS (SELECT 1 FROM pg_trigger
                WHERE tgname='sparegrid_audit_jobs') AS installed""").fetchone()["installed"]
            if installed != cls.audit:
                raise AssertionError("Unexpected database history trigger configuration")
        cls.token = secrets.token_urlsafe(24)
        cls.a, cls.b = (cls.start("compute_api.py", name, ["serve"]) for name in ("a", "b"))
        cls.proxy = cls.start("coordinator_proxy.py", "proxy",
                              extra={"SPAREGRID_UPSTREAMS": f"127.0.0.1:{cls.a},127.0.0.1:{cls.b}"})

    @classmethod
    def start(cls, script, name, args=(), extra=None):
        port = free_port()
        log = cls.scratch / f"{name}.log"
        env = dict(os.environ, BIND="127.0.0.1", PORT=str(port),
                   SPAREGRID_POSTGRES_DSN=cls.dsn, SPAREGRID_POSTGRES_HISTORY=str(int(cls.audit)),
                   SPAREGRID_OWNER_TOKEN=cls.token)
        for key in ("SPAREGRID_OWNER_TOKEN_SHA256", "SPAREGRID_HISTORY", "SPAREGRID_TRANSACTION_HISTORY"):
            env.pop(key, None)
        with log.open("wb") as stream:
            process = subprocess.Popen([sys.executable, script, *args], cwd=ROOT,
                                       env={**env, **(extra or {})}, stdout=stream, stderr=stream)
        cls.stack.callback(stop_process, process)
        end = time.monotonic() + 8
        while time.monotonic() < end and process.poll() is None:
            try:
                with urlopen(f"http://127.0.0.1:{port}/ready", timeout=0.4) as response:
                    if json.load(response)["ready"]:
                        return port
            except (URLError, TimeoutError):
                time.sleep(0.05)
        raise RuntimeError(f"{name} failed readiness: {log.read_text()}")

    def setUp(self):
        with self.queue.transaction() as db:
            db.execute("""TRUNCATE jobs, batches, batch_tasks, batch_retries, pairing_codes,
                compute_workers, revoked_workers, worker_presence, task_events RESTART IDENTITY""")
            if self.audit:
                db.execute("TRUNCATE transaction_history RESTART IDENTITY")

    def request(self, path, data=None, *, worker=None, port=None, status=200):
        token = self.token if worker is None else worker["token"]
        req = Request(f"http://127.0.0.1:{port or self.proxy}{path}",
                      data=None if data is None else json.dumps(data).encode(),
                      headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
        try:
            response = urlopen(req, timeout=5)
        except HTTPError as error:
            response = error
        with response:
            self.assertIn(response.code, status if isinstance(status, tuple) else (status,), response.url)
            return json.load(response) if response.headers.get_content_type() == "application/json" else response.read()

    def pair(self, name="worker"):
        code = self.request("/pair/create", {}, port=self.a, status=201)["code"]
        return self.request("/pair/redeem", dict(name=name, code=code), port=self.b, status=201)

    @staticmethod
    def task(label=None, kind="checksum"):
        task = dict(kind=kind, input=base64.b64encode(b"phase seven").decode())
        if label:
            task["label"] = label
        return task

    @staticmethod
    def identity(job):
        return dict(id=job["id"], attempt=job["attempt"], lease=job["lease"], protocol_version=2)

    def claim(self, worker, port=None, availability="ready"):
        return self.request("/claim", dict(kinds=["checksum"], availability=availability),
                            worker=worker, port=port)["job"]

    def event_count(self, job, kind):
        with self.queue.transaction(write=False) as db:
            return db.execute("SELECT COUNT(*) AS n FROM task_events WHERE job=? AND kind=?",
                              (job, kind)).fetchone()["n"]

    def test_http_contract_and_cross_coordinator_completion(self):
        worker = self.pair()
        single = self.request("/jobs", self.task(), status=201)["id"]
        batch = self.request("/batches", {"tasks": [self.task("file")]}, status=201)["id"]
        self.assertEqual(self.request(f"/jobs/{single}")["state"], "queued")
        acquired = self.claim(worker, self.a)
        self.assertEqual(acquired["id"], single)
        self.assertEqual(self.request(f"/jobs/{single}", port=self.b)["state"], "running")
        self.assertTrue(self.request("/renew", self.identity(acquired), worker=worker, port=self.b)["accepted"])
        result = hashlib.sha256(b"phase seven").hexdigest()
        completed = dict(self.identity(acquired), result=result)
        self.assertTrue(self.request("/finish", completed, worker=worker, port=self.b)["accepted"])
        self.assertTrue(self.request("/finish", completed, worker=worker, port=self.a)["accepted"])
        self.request("/finish", dict(completed, result="conflict"), worker=worker, port=self.a, status=409)
        self.assertEqual(self.event_count(single, "complete"), 1)
        second = self.claim(worker)
        self.request("/finish", dict(self.identity(second), result=result), worker=worker)
        self.assertEqual(self.request(f"/batches/{batch}")["counts"]["complete"], 1)
        with ZipFile(BytesIO(self.request(f"/batches/{batch}/archive"))) as archive:
            self.assertIn(result.encode(), archive.read(archive.namelist()[0]))
        if self.audit:
            self.assertEqual(check(self.queue.export_history(), require_terminal=True), {"tasks": 2, "terminal": 2})

    def test_competing_workers_assign_one_live_lease(self):
        workers = [self.pair(str(i)) for i in range(8)]
        job = self.request("/jobs", self.task(), status=201)["id"]
        gate = Barrier(len(workers))
        def claim(i):
            gate.wait(3)
            return self.claim(workers[i], self.a if i % 2 == 0 else self.b)
        with ThreadPoolExecutor(max_workers=8) as executor:
            jobs = [result for result in executor.map(claim, range(8)) if result]
        self.assertEqual([item["id"] for item in jobs], [job])
        self.assertEqual(self.event_count(job, "claimed"), 1)

    def test_simultaneous_claims_with_same_credentials_replay(self):
        worker = self.pair()
        for _ in range(2):
            self.request("/jobs", self.task(), status=201)
        gate = Barrier(2)
        def claim(port):
            gate.wait(3)
            return self.identity(self.claim(worker, port))
        with ThreadPoolExecutor(max_workers=2) as executor:
            first, second = executor.map(claim, [self.a, self.b])
        self.assertEqual(first, second)
        self.assertEqual(self.event_count(first["id"], "claimed"), 1)
        self.assertIsNone(self.claim(worker, self.b, availability="paused"))

    def test_revocation_requeues_and_fences_old_lease(self):
        first, second = self.pair(), self.pair()
        original = self.request("/jobs", self.task(), status=201)["id"]
        held = self.claim(first, self.a)
        self.request(f"/workers/{first['id']}/revoke", {}, port=self.b)
        self.assertEqual(self.request(f"/jobs/{original}")["state"], "queued")
        self.request("/renew", self.identity(held), worker=first, port=self.a, status=401)
        self.request("/finish", dict(self.identity(held), result="old"), worker=first, port=self.a, status=401)
        replacement = self.claim(second, self.b)
        self.assertEqual(replacement["id"], original)
        self.assertEqual(replacement["attempt"], held["attempt"] + 1)
        self.assertNotEqual(replacement["lease"], held["lease"])
        if self.audit:
            self.assertEqual(check(self.queue.export_history())["tasks"], 1)

    def test_expiry_during_job_lock_wait_rejects_finish(self):
        worker = self.pair()
        job = self.request("/jobs", self.task(), status=201)["id"]
        response = self.queue.claim(worker["id"], ["checksum"], seconds=1)
        with ThreadPoolExecutor(1) as executor:
            with self.queue.transaction() as lock:
                lock.execute("SELECT id FROM jobs WHERE id=? FOR UPDATE", (job,))
                future = executor.submit(self.request, "/finish", dict(self.identity(response), result="late"),
                                         worker=worker, port=self.b, status=409)
                end = time.monotonic() + 0.7
                while time.monotonic() < end:
                    with self.queue.transaction(write=False) as monitor:
                        row = monitor.execute("""SELECT 1 FROM pg_stat_activity
                            WHERE wait_event_type='Lock' AND query LIKE 'SELECT state,expires,%'""").fetchone()
                    if row:
                        break
                    time.sleep(0.02)
                self.assertTrue(row, "finish never reached its row lock")
                time.sleep(1.05)
            self.assertFalse(future.result()["accepted"])
        self.assertEqual(self.event_count(job, "complete"), 0)

    def test_locked_finish_returns_503_then_accepts_one_result(self):
        worker = self.pair()
        job = self.request("/jobs", self.task(), status=201)["id"]
        claim = self.claim(worker, self.a)
        completion = dict(self.identity(claim), result="locked then accepted")
        with self.queue.transaction() as db:
            db.execute("SELECT id FROM jobs WHERE id=? FOR UPDATE", (job,))
            self.assertEqual(self.request("/finish", completion, worker=worker, port=self.b, status=503),
                             {"error": "database unavailable"})
        self.assertTrue(self.request("/finish", completion, worker=worker, port=self.a)["accepted"])
        self.assertEqual(self.event_count(job, "complete"), 1)

    def test_stale_attempt_and_cancelled_batch(self):
        first, second = self.pair(), self.pair()
        batch = self.request("/batches", {"tasks": [self.task("one")]}, status=201)["id"]
        old = self.queue.claim(first["id"], ["checksum"], seconds=0.01)
        time.sleep(0.03)
        new = self.claim(second, self.b)
        self.assertEqual(new["attempt"], old["attempt"] + 1)
        self.request("/finish", dict(self.identity(old), result="stale"), worker=first,
                     port=self.a, status=409)
        self.assertEqual(self.request(f"/batches/{batch}/cancel", {})["cancelled"], 1)
        self.request("/finish", dict(self.identity(new), result="cancelled"), worker=second,
                     port=self.b, status=409)
        self.assertEqual(self.request(f"/jobs/{new['id']}")["state"], "cancelled")
        self.assertEqual(self.event_count(new["id"], "cancelled"), 1)
        if self.audit:
            self.assertEqual(check(self.queue.export_history(), require_terminal=True)["terminal"], 1)

    def test_failed_retry_is_idempotent_and_presence_shared(self):
        worker = self.pair()
        self.assertIsNone(self.claim(worker, self.a, availability="paused"))
        self.assertEqual(self.request("/pool", port=self.b)["workers"][0]["state"], "paused")
        batch = self.request("/batches", {"tasks": [self.task("one")]}, status=201)["id"]
        job = self.claim(worker, self.b)
        self.request("/finish", dict(self.identity(job), result="bad input", failed=True),
                     worker=worker, port=self.a)
        self.assertEqual(self.request(f"/jobs/{job['id']}")["state"], "failed")
        self.assertEqual(self.event_count(job["id"], "failed"), 1)
        with ThreadPoolExecutor(2) as executor:
            replies = list(executor.map(lambda port: self.request(f"/batches/{batch}/retry", {}, port=port),
                                        [self.a, self.b]))
        self.assertEqual(replies[0], replies[1])
        self.assertEqual(self.request(f"/batches/{replies[0]['id']}")["retry_of"], batch)

    def test_finish_and_cancel_race_have_one_terminal_event(self):
        worker = self.pair()
        batch = self.request("/batches", {"tasks": [self.task("one")]}, status=201)["id"]
        job = self.claim(worker, self.a)
        barrier = Barrier(2)

        def finish():
            barrier.wait(3)
            return self.request("/finish", dict(self.identity(job), result="done"),
                                worker=worker, port=self.b, status=(200, 409))["accepted"]

        with ThreadPoolExecutor(1) as executor:
            result = executor.submit(finish)
            barrier.wait(3)
            cancelled = self.request(f"/batches/{batch}/cancel", {}, port=self.a)["cancelled"]
            accepted = result.result()
        self.assertEqual(int(accepted) + cancelled, 1)
        state = "complete" if accepted else "cancelled"
        self.assertEqual(self.request(f"/jobs/{job['id']}")["state"], state)
        self.assertEqual(self.event_count(job["id"], "complete") + self.event_count(job["id"], "cancelled"), 1)

    def test_stock_cli_worker_and_download_use_shared_url(self):
        env = dict(os.environ, SPAREGRID_URL=f"http://127.0.0.1:{self.proxy}",
                   SPAREGRID_OWNER_TOKEN=self.token)
        def cli(*args, stdin=None):
            result = subprocess.run([sys.executable, "compute_api.py", *map(str, args)], cwd=ROOT,
                                    env=env, input=stdin, text=True, capture_output=True, timeout=8)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            return result.stdout.strip()

        source = self.scratch / "input.txt"
        source.write_bytes(b"actual CLI checksum")
        credentials = self.scratch / "actual-worker.json"
        output = self.scratch / "output.sha256"
        cli("pair", "actual-worker", "--credentials", credentials, stdin=cli("invite") + "\n")
        job = cli("submit", "checksum", source)
        self.assertEqual(json.loads(cli("status", job))["state"], "queued")
        cli("work", "--once", "--kind", "checksum", "--credentials", credentials)
        self.assertEqual(json.loads(cli("status", job))["state"], "complete")
        cli("download", job, output)
        self.assertEqual(output.read_text().strip(), hashlib.sha256(source.read_bytes()).hexdigest())
        batch = cli("submit-batch", "checksum", source)
        cli("work", "--once", "--kind", "checksum", "--credentials", credentials)
        self.assertEqual(json.loads(cli("batch-status", batch))["counts"]["complete"], 1)
        bundle = self.scratch / "actual-batch.zip"
        cli("download-batch", batch, bundle)
        self.assertTrue(bundle.is_file())

    def test_pairing_invite_can_be_used_once(self):
        code = self.request("/pair/create", {}, status=201)["code"]
        barrier = Barrier(2)
        def redeem(port):
            request = Request(f"http://127.0.0.1:{port}/pair/redeem",
                              data=json.dumps(dict(name="worker", code=code)).encode())
            barrier.wait(3)
            try:
                reply = urlopen(request, timeout=5)
            except HTTPError as error:
                reply = error
            with reply:
                return reply.code
        with ThreadPoolExecutor(2) as executor:
            self.assertEqual(sorted(executor.map(redeem, [self.a, self.b])), [201, 403])


class ProxyContract(unittest.TestCase):
    def test_does_not_replay_post_when_upstream_drops_reply(self):
        calls = []
        class Upstream(BaseHTTPRequestHandler):
            def do_POST(self):
                calls.append(self.rfile.read(int(self.headers["Content-Length"])))
                self.close_connection = True
        with ExitStack() as stack:
            first = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Upstream))
            second = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Upstream))
            addresses = tuple(f"127.0.0.1:{server.server_port}" for server in (first, second))
            upstreams = Upstreams(addresses)
            upstreams.ready.update(addresses)
            proxy = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), handler(upstreams)))
            for server in (first, second, proxy):
                thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.025})
                thread.start()
                stack.callback(thread.join)
                stack.callback(server.shutdown)
            with closing(HTTPConnection("127.0.0.1", proxy.server_port, timeout=3)) as connection:
                connection.request("POST", "/jobs", b"payload")
                with self.assertRaises(RemoteDisconnected):
                    connection.getresponse()
        self.assertEqual(calls, [b"payload"])
