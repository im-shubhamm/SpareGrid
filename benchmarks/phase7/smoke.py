"""Seeded, local-only Phase 7 process-failure smoke campaign."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import hashlib
from http.client import HTTPException
import json
import os
from pathlib import Path
import platform
import random
import secrets
import signal
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event
import time
from urllib.error import HTTPError, URLError

ROOT = Path(__file__).resolve().parents[2]

PRODUCT = "1ed4525b1f3551a8f47c762a51a04066b606368f"
CASES = (
    ("claim", "before"), ("claim", "after"),
    ("renew", "before"), ("renew", "after"),
    ("finish", "before"), ("finish", "after"),
    ("renew", "budget"), ("database", "unavailable"),
)


def insist(condition, message):
    if not condition:
        raise AssertionError(message)


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def write_jsonl(path, rows):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))


def local_port():
    with closing(socket.socket()) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def await_value(action, *, timeout=8):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = action()
        if result:
            return result
        time.sleep(0.02)
    raise TimeoutError("Timed out waiting for " + action.__name__)


def cleanup(process):
    if process.poll() is None:
        process.terminate()
    try:
        process.wait(3)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def pg(path, action):
    command = ["pg_ctl", "-D", str(path / "data"), "-w"]
    if action == "start":
        command += ["-l", str(path / "postgres.log"), "-o",
                    f"-k {path} -c listen_addresses=''"]
    else:
        command += ["-m", "fast"]
    subprocess.run([*command, action], check=True, capture_output=True)


class Trial:
    def __init__(self, seed, operation, boundary, directory, database, product):
        self.seed, self.operation, self.boundary = seed, operation, boundary
        self.directory, self.database, self.product = directory, database, product
        self.queue = PostgresQueue(f"host={database} dbname=postgres user=sparegrid", history=True)
        self.owner = secrets.token_urlsafe(32)
        self.manifest = {}
        self.statuses = []
        self.kill = None
        self.fixture = {}
        self.expected = {}
        self.route = self.directory / "route"
        self.pin("")
        self.proxy_trace = self.directory / "proxy.jsonl"
        self.gate = self.directory / "gate.json"
        self.base = dict(os.environ, BIND="127.0.0.1", SPAREGRID_POSTGRES_DSN=self.queue.dsn,
                         SPAREGRID_POSTGRES_HISTORY="1", SPAREGRID_OWNER_TOKEN=self.owner)
        for key in ("SPAREGRID_OWNER_TOKEN_SHA256", "SPAREGRID_HISTORY", "SPAREGRID_TRANSACTION_HISTORY"):
            self.base.pop(key, None)

    def pin(self, route):
        tmp = self.route.with_suffix(".tmp")
        tmp.write_text(route)
        tmp.replace(self.route)

    def start(self, name, port, options=None, extra=None):
        if options:
            # Only the benchmark wrapper comes from the harness checkout.
            args = [sys.executable, str(Path(__file__).with_name("smoke_node.py")), *options]
        else:
            args = [sys.executable, "compute_api.py", "serve"]
        env = {**self.base, "PORT": str(port), "SPAREGRID_SMOKE_PRODUCT": str(self.product), **(extra or {})}
        with (self.directory / (name + ".log")).open("wb") as log:
            process = subprocess.Popen(args, cwd=self.product, env=env, stdout=log, stderr=log)
        self.stack.callback(cleanup, process)

        def ready():
            if process.poll() is not None:
                raise RuntimeError(f"{name} exited with {process.returncode}")
            try:
                return request("/ready", credentials=dict(url=f"http://127.0.0.1:{port}", token=self.owner),
                               timeout=0.5).get("ready")
            except (OSError, URLError):
                return False

        await_value(ready)
        return process

    def send(self, path, data=None, worker=None):
        auth = worker or {"url": self.url, "token": self.owner}
        return request(path, data, credentials=auth)

    def pair(self, name):
        invite = self.send("/pair/create", {})["code"]
        worker = self.send("/pair/redeem", dict(name=name, code=invite))
        return dict(worker, url=self.url)

    def claim(self, worker):
        return self.send("/claim", {"kinds": ["checksum"]}, worker)["job"]

    def job(self, job):
        with self.queue.transaction(write=False) as db:
            return db.execute("SELECT * FROM jobs WHERE id=?", (job,)).fetchone()

    @staticmethod
    def identity(job):
        return dict(id=job["id"], lease=job["lease"], attempt=job["attempt"], protocol_version=2)

    def trace(self):
        if not self.proxy_trace.exists():
            return []
        # A reader can race a final append. Only consume whole JSONL records.
        raw = self.proxy_trace.read_text()
        return [json.loads(line) for line in raw.split("\n")[:-1]]

    def create_work(self):
        rng = random.Random(self.seed)
        tasks = []
        for index in range(12):
            source = rng.randbytes(256 + rng.randrange(384))
            label = f"checksum-{index:02d}"
            self.fixture[label] = source
            tasks.append(dict(kind="checksum", label=label, input=base64.b64encode(source).decode()))
        write_json(self.directory / "inputs.json", tasks)
        self.batch = self.send("/batches", dict(tasks=tasks))["id"]
        planned = self.send("/batches/" + self.batch)["tasks"]
        self.expected = {row["id"]: hashlib.sha256(self.fixture[row["label"]]).hexdigest() for row in planned}
        insist(len(self.expected) == len(tasks), "acknowledged batch is missing tasks")

    def cut(self, victim, survivor, pending):
        gate = await_value(lambda: json.loads(self.gate.read_text()) if self.gate.exists() else None,
                           timeout=12)
        insist(gate["pid"] == victim.pid and gate["op"] == self.operation and gate["boundary"] == self.boundary,
               "missed crash gate")
        request_path = "/" + self.operation
        forwarded = [row for row in self.trace() if row.get("operation") == request_path]
        insist(forwarded[-1]["destination"] != survivor, "faulted request used the survivor")
        insist(not pending.done(), "reply escaped the crash boundary")
        with self.queue.transaction(write=False) as db:
            if self.operation == "claim":
                observed = db.execute("SELECT COUNT(*) AS n FROM jobs WHERE state='running'").fetchone()["n"]
                insist(observed == int(self.boundary == "after"), "claim visibility disagrees with commit gate")
            elif self.operation == "finish":
                observed = db.execute("SELECT state FROM jobs WHERE id=?", (forwarded[-1]["job"],)).fetchone()
                insist(observed["state"] == ("complete" if self.boundary == "after" else "running"),
                       "finish visibility disagrees with commit gate")
        self.kill = time.monotonic()
        self.pin("drop" if self.operation == "renew" else survivor)
        victim.send_signal(signal.SIGKILL)
        insist(victim.wait(4) == -signal.SIGKILL, "coordinator did not die from SIGKILL")
        return gate

    def recover(self, worker, victim, survivor):
        op = self.operation
        if op == "claim":
            with ThreadPoolExecutor(1) as executor:
                pending = executor.submit(self.claim, worker)
                gate = self.cut(victim, survivor, pending)
                try:
                    pending.result(5)
                except (OSError, HTTPException):
                    pass
                else:
                    raise AssertionError("faulted claim replied successfully")
            row = self.claim(worker)
            committed = gate["result"]
            if committed is not None:
                insist(self.identity(row) == self.identity(committed), "replayed claim changed the lease")
            insist(row["attempt"] == 1, "claim advanced the attempt after coordinator loss")
            self.statuses.append(dict(result="claim retry", job=row["id"], attempt=row["attempt"],
                                      same_committed_lease=committed is not None))
            self.finish(worker, row)
        elif op == "renew":
            self.pin(survivor)
            started = time.monotonic()
            row = self.claim(worker)
            identity = self.identity(row)
            prior = self.job(row["id"])["expires"]
            self.pin(self.victim_address)
            deadline = [started + row["remaining_seconds"]]
            first_deadline = deadline[0]
            stopped, abandoned = Event(), Event()
            with ThreadPoolExecutor(1) as executor:
                pending = executor.submit(keep_lease, worker, row, identity, deadline, stopped, abandoned)
                try:
                    self.cut(victim, survivor, pending)
                    # Before commit, the old expiration remains visible. After
                    # commit, the unseen renewal already extended it.
                    at_cut = self.job(row["id"])["expires"]
                    insist((at_cut > prior) == (self.boundary == "after"),
                           "renewal database visibility disagrees with the gate")
                    self.pin(survivor)
                    await_value(lambda: deadline[0] > first_deadline, timeout=5)
                    insist(not abandoned.is_set(), "heartbeat abandoned an unexpired lease")
                finally:
                    stopped.set()
                pending.result(5)
            self.statuses.append(dict(result="stock heartbeat retry", job=row["id"],
                                      committed_before_retry=at_cut > prior, confirmed_budget_extended=True))
            self.finish(worker, row)
        else:
            with ThreadPoolExecutor(1) as executor:
                pending = executor.submit(work_once, worker, ["checksum"])
                gate = self.cut(victim, survivor, pending)
                insist(pending.result(8), "stock worker did not process its task")
            forwards = [row for row in self.trace() if row.get("operation") == "/finish"]
            insist(len(forwards) == 2 and forwards[0]["digest"] == forwards[1]["digest"]
                   and forwards[1]["destination"] == survivor,
                   "stock worker did not replay the identical finish on the surviving coordinator")
            job = forwards[1]["job"]
            insist(self.job(job)["state"] == "complete", "stock finish retry did not persist")
            insist(gate["result"] is True if self.boundary == "after" else gate["result"] is None,
                   "unexpected finish decision at the gate")
            insist(self.trace()[-1].get("status") == 200, "stock finish retry did not receive HTTP 200")
            self.manifest[job] = self.expected[job]
            self.statuses.append(dict(result="stock finish retry", job=job, status=200, identical=True))

    def finish(self, worker, job):
        digest = self.expected[job["id"]]
        reply = self.send("/finish", dict(self.identity(job), result=digest), worker)
        insist(reply["accepted"], "valid completion not acknowledged")
        self.manifest[job["id"]] = digest

    def budget(self, worker, replacement):
        started = time.monotonic()
        job = self.claim(worker)
        stopped, abandoned = Event(), Event()
        deadline = [started + job["remaining_seconds"]]
        self.pin("drop")
        keep_lease(worker, job, self.identity(job), deadline, stopped, abandoned)
        insist(abandoned.is_set() and time.monotonic() >= deadline[0] - 0.05,
               "heartbeat did not abandon at its last confirmed deadline")
        self.pin("")
        takeover = await_value(lambda: self.claim(replacement), timeout=3)
        insist(takeover["id"] == job["id"] and takeover["attempt"] == job["attempt"] + 1,
               "expired lease was not reassigned")
        for op in ("/renew", "/finish"):
            payload = dict(self.identity(job), result=self.expected[job["id"]])
            try:
                self.send(op, payload, worker)
            except HTTPError as error:
                insist(error.code == 409, f"stale {op} returned {error.code}")
                self.statuses.append(dict(result="stale rejection", op=op, status=error.code))
            else:
                raise AssertionError("superseded lease request succeeded")
        self.finish(replacement, takeover)

    def database_outage(self, worker, ports):
        job = self.claim(worker)
        pg(self.database, "stop")
        try:
            for port in (*ports, self.proxy_port):
                address = f"http://127.0.0.1:{port}"
                try:
                    request("/renew", self.identity(job), credentials=dict(worker, url=address))
                except HTTPError as error:
                    insist(error.code == 503, f"database outage returned {error.code}")
                    self.statuses.append(dict(result="database unavailable", port=port, status=error.code))
                else:
                    raise AssertionError("renew succeeded while database was stopped")
        finally:
            pg(self.database, "start")
        reply = await_value(lambda: self.renew_ready(worker, job))
        insist(reply["accepted"], "worker did not renew its lease after database restart")
        self.finish(worker, job)

    def renew_ready(self, worker, job):
        try:
            return self.send("/renew", self.identity(job), worker)
        except HTTPError as error:
            if error.code != 503:
                raise
            return None

    def run(self):
        with ExitStack() as stack:
            self.stack = stack
            a, b, self.proxy_port = (local_port() for _ in range(3))
            addresses = [f"127.0.0.1:{port}" for port in (a, b)]
            index = random.Random(self.seed).randrange(2)
            self.victim_address, survivor = addresses[index], addresses[1 - index]
            ports = (a, b)
            gates = self.boundary in ("before", "after")
            victim_options = ("coordinator", str(self.gate), "--operation", self.operation,
                              "--boundary", self.boundary)
            nodes = [self.start(f"coordinator-{i}", port, victim_options if gates and i == index else None)
                     for i, port in enumerate(ports)]
            self.start("proxy", self.proxy_port, ("proxy", str(self.proxy_trace), "--route", str(self.route)),
                       dict(SPAREGRID_UPSTREAMS=",".join(addresses)))
            self.url = f"http://127.0.0.1:{self.proxy_port}"
            workers = [self.pair(f"worker-{n}") for n in range(3)]
            self.create_work()
            if gates:
                self.pin(self.victim_address)
                self.recover(workers[0], nodes[index], survivor)
                self.start("coordinator-rejoined", ports[index])
                self.pin(self.victim_address)
                await_value(lambda: self.ready_through_proxy())
                self.pin(self.victim_address)
                # A claim through the restarted node must see shared pending work.
                reused = self.claim(workers[1])
                insist(reused is not None, "rejoined coordinator did not claim shared work")
                insist(self.trace()[-2]["destination"] == self.victim_address, "rejoin probe routed elsewhere")
                self.finish(workers[1], reused)
                self.pin("")
            elif self.boundary == "budget":
                self.budget(*workers[:2])
            else:
                self.database_outage(workers[0], ports)
            for index in range(len(self.expected)):
                worker = workers[index % len(workers)]
                job = self.claim(worker)
                if job:
                    self.finish(worker, job)
            self.verify()

    def ready_through_proxy(self):
        try:
            return self.send("/ready")["ready"]
        except HTTPError as error:
            if error.code != 503:
                raise
            return False

    def verify(self):
        with self.queue.transaction(write=False) as db:
            rows = db.execute("""SELECT j.id,j.input,j.state,j.result,count(e.sequence) AS terminals
                FROM jobs j LEFT JOIN task_events e ON e.job=j.id AND e.kind IN
                    ('complete','failed','cancelled') GROUP BY j.id ORDER BY j.ordinal""").fetchall()
        insist({row["id"] for row in rows} == self.expected.keys(), "submitted tasks missing or duplicated")
        insist(self.manifest == self.expected, "acknowledged completion manifest is incomplete")
        for row in rows:
            recomputed = hashlib.sha256(base64.b64decode(json.loads(row["input"]))).hexdigest()
            insist(row["terminals"] == 1 and row["state"] == "complete", "invalid terminal outcome count")
            insist(json.loads(row["result"]) == recomputed == self.manifest[row["id"]], "corrupted result")
        write_json(self.directory / "outcomes.json", rows)
        verdict = check(self.queue.export_history(), require_terminal=True)
        insist(verdict == dict(tasks=len(rows), terminal=len(rows)), "history verdict differs from database")

    def preserve(self, error=None):
        write_json(self.directory / "manifest.json", self.manifest)
        records = self.queue.export_history()
        write_jsonl(self.directory / "history.jsonl", records)
        if isinstance(error, Violation):
            write_jsonl(self.directory / "failure-prefix.jsonl", records[:error.line])
        forwards = [row for row in self.trace() if row["phase"] == "forward"]
        return dict(seed=self.seed, operation=self.operation, boundary=self.boundary, commit=PRODUCT,
                    acknowledged=len(self.manifest), checksums=len(self.expected), history_records=len(records),
                    coordinator_kills=int(self.kill is not None), request_count=len(forwards),
                    observations=self.statuses, verdict="fail" if error else "pass",
                    error=str(error) if error else None)


def main():
    global keep_lease, request, work_once, PostgresQueue, migrate, Violation, check
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--product", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--seed", type=int, default=87001)
    args = parser.parse_args()
    product = args.product.resolve()
    actual = subprocess.check_output(["git", "-C", str(product), "rev-parse", "HEAD"], text=True).strip()
    dirty = subprocess.check_output(["git", "-C", str(product), "status", "--porcelain", "-uno"], text=True)
    insist(actual == PRODUCT and not dirty, "measured checkout must be clean and exactly " + PRODUCT)
    sys.path.insert(0, str(product))
    from compute_api import keep_lease, request, work_once
    from postgres_queue import PostgresQueue, migrate
    from tools.check_history import Violation, check

    args.output.mkdir(parents=True)
    write_json(args.output / "machine.json", dict(commit=PRODUCT, machine=platform.platform(),
               cpu=subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip(),
               logical_cores=os.cpu_count(), ram_bytes=int(subprocess.check_output(["sysctl", "-n", "hw.memsize"])),
               python=sys.version, postgres=subprocess.check_output(["postgres", "--version"], text=True).strip(),
               seeds=list(range(args.seed, args.seed + len(CASES)))))
    for index, (operation, boundary) in enumerate(CASES):
        seed = args.seed + index
        print(f"seed={seed} operation={operation} boundary={boundary}", flush=True)
        directory = args.output / str(seed)
        directory.mkdir()
        with TemporaryDirectory(prefix="sg7-", dir="/tmp") as folder:
            db = Path(folder)
            subprocess.run(["initdb", "-D", str(db / "data"), "-A", "trust", "-U", "sparegrid",
                            "--no-locale", "--encoding=UTF8"], check=True, stdout=subprocess.DEVNULL)
            pg(db, "start")
            trial = Trial(seed, operation, boundary, directory, db, product)
            try:
                migrate(trial.queue.dsn, history=True)
                try:
                    trial.run()
                except Exception as error:
                    result = trial.preserve(error)
                    write_json(directory / "result.json", result)
                    print(json.dumps(result), flush=True)
                    raise
                result = trial.preserve()
                write_json(directory / "result.json", result)
                with (args.output / "runs.jsonl").open("a") as summary:
                    summary.write(json.dumps(result) + "\n")
                print(json.dumps(result), flush=True)
            finally:
                pg(db, "stop")
                (directory / "postgres.log").write_bytes((db / "postgres.log").read_bytes())


if __name__ == "__main__":
    main()
