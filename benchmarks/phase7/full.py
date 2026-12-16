"""Paired local Phase 7 campaign. Preserves each arm and stops at the first failure."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from http.client import HTTPException
import json
import os
from pathlib import Path
import platform
import random
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event
import time
from unittest.mock import patch
from urllib.error import HTTPError

import smoke
from smoke import CASES, PRODUCT, await_value, insist, local_port, pg, write_json

DEFAULT_REPS = 5


class FullTrial(smoke.Trial):
    def __init__(self, *args, arm):
        super().__init__(*args)
        self.arm = arm
        self.compute_count = 0
        self.target_finished_at = None
        self.finished_at = None
        self.started = None
        self.fault_end = None
        self.retry_results = []

    def pin(self, route):
        # Base cut selects a survivor. Release the gate after the actual kill
        # instead, so the original production routing policy makes the choice.
        if getattr(self, "kill", None) is not None and route == getattr(self, "survivor", None):
            route = ""
        super().pin(route)

    def finish(self, worker, job):
        # This is a benchmark-driven finish with a known lease. The proxy
        # can still route one request to the dead node before the next poll.
        # Reuse the exact body and retry transport errors only.
        with self.queue.transaction(write=False) as db:
            started = time.monotonic()
            row = db.execute("SELECT expires FROM jobs WHERE id=?", (job["id"],)).fetchone()
            deadline = started + row["expires"] - self.queue.read_time(db)
        payload = dict(self.identity(job), result=self.expected[job["id"]])
        self.compute_count += 1
        while True:
            try:
                reply = smoke.request("/finish", payload, credentials=worker,
                                      timeout=min(5, max(0.001, deadline - time.monotonic())))
                insist(reply["accepted"], "valid benchmark completion not acknowledged")
                self.manifest[job["id"]] = payload["result"]
                break
            except HTTPError:
                raise
            except (OSError, HTTPException):
                if deadline - time.monotonic() <= 0.25:
                    raise
                time.sleep(0.25)
        if self.target_finished_at is None:
            self.target_finished_at = time.monotonic()

    def timed_stock_work(self, worker):
        def count(kind, source):
            self.compute_count += 1
            return stock_execute(kind, source)
        with patch.object(api, "execute", count):
            return api.work_once(worker, ["checksum"])

    def recover(self, worker, victim, survivor):
        if self.operation == "claim":
            with ThreadPoolExecutor(1) as executor:
                pending = executor.submit(self.claim, worker)
                gate = self.cut(victim, survivor, pending)
                try:
                    pending.result(5)
                except (OSError, HTTPException):
                    pass
                else:
                    raise AssertionError("faulted claim replied successfully")

            def replay():
                try:
                    return self.claim(worker)
                except (OSError, HTTPException):
                    return None

            row = await_value(replay, timeout=5)
            if gate["result"] is not None:
                insist(self.identity(row) == self.identity(gate["result"]), "lost claim replay changed lease")
            insist(row["attempt"] == 1, "unexpected attempt increment on claim replay")
            self.finish(worker, row)
            self.statuses.append(dict(result="claim retry", job=row["id"], attempt=row["attempt"]))
        elif self.operation == "renew":
            super().recover(worker, victim, survivor)
        else:
            with ThreadPoolExecutor(1) as executor:
                pending = executor.submit(self.timed_stock_work, worker)
                gate = self.cut(victim, survivor, pending)
                insist(pending.result(8), "stock worker did not process its task")
            self.target_finished_at = time.monotonic()
            attempts = [row for row in self.trace() if row.get("operation") == "/finish" and row["phase"] == "forward"]
            replies = [row["status"] for row in self.trace() if row.get("operation") == "/finish" and row["phase"] == "reply"]
            insist(len(attempts) >= 2 and len({row["digest"] for row in attempts}) == 1,
                   "finish was not retried with identical payload")
            insist(attempts[-1]["destination"] == survivor and replies == [200],
                   "finish retry did not receive one HTTP 200 from the survivor")
            job = attempts[-1]["job"]
            insist(self.job(job)["state"] == "complete", "stock finish retry did not persist")
            insist(gate["result"] == (True if self.boundary == "after" else None), "unexpected gate decision")
            self.manifest[job] = self.expected[job]
            self.retry_results = replies
            self.statuses.append(dict(result="stock finish retry", identical=len(attempts) - 1, statuses=replies, job=job))

    def cut(self, victim, survivor, pending):
        # The stock harness keeps renew gated until it has inspected commit
        # visibility. Other operations are immediately released after the kill.
        gate = super().cut(victim, survivor, pending)
        self.fault_end = time.monotonic()
        return gate

    def run_control(self, worker):
        if self.operation == "finish":
            insist(self.timed_stock_work(worker), "control worker did not process its task")
            finish = [row for row in self.trace() if row.get("operation") == "/finish" and row["phase"] == "forward"][-1]
            self.manifest[finish["job"]] = self.expected[finish["job"]]
            self.target_finished_at = time.monotonic()
            return
        started = time.monotonic()
        job = self.claim(worker)
        if self.operation == "renew":
            deadline = [started + job["remaining_seconds"]]
            first = deadline[0]
            stopped, abandoned = Event(), Event()
            with ThreadPoolExecutor(1) as executor:
                pending = executor.submit(api.keep_lease, worker, job, self.identity(job), deadline, stopped, abandoned)
                try:
                    await_value(lambda: deadline[0] > first, timeout=10)
                finally:
                    stopped.set()
                pending.result(5)
            insist(not abandoned.is_set(), "uninterrupted heartbeat unexpectedly abandoned")
        elif self.operation == "database":
            insist(self.send("/renew", self.identity(job), worker)["accepted"], "control renewal failed")
        self.finish(worker, job)

    def budget(self, worker, replacement):
        started = time.monotonic()
        job = self.claim(worker)
        source = base64.b64decode(job["input"])
        stopped, abandoned = Event(), Event()
        deadline = [started + job["remaining_seconds"]]
        initial_deadline = deadline[0]
        self.pin("drop")
        with ThreadPoolExecutor(1) as executor:
            pending = executor.submit(api.keep_lease, worker, job, self.identity(job), deadline, stopped, abandoned)
            # Complete the first computation, but simulate a long-running
            # computation's publication checkpoint after its budget is spent.
            self.compute_count += 1
            insist(stock_execute("checksum", source) == self.expected[job["id"]], "bad pre-abandonment output")
            pending.result(23)
        insist(abandoned.is_set() and deadline[0] == initial_deadline
               and time.monotonic() >= initial_deadline - 0.05, "heartbeat did not abandon at its confirmed deadline")
        self.pin("")
        self.fault_end = time.monotonic()
        takeover = await_value(lambda: self.claim(replacement), timeout=3)
        insist(takeover["id"] == job["id"] and takeover["attempt"] == job["attempt"] + 1,
               "expired lease was not reassigned")
        insist(self.job(job["id"])["worker"] == replacement["id"] != worker["id"], "takeover worker mismatch")
        for op in ("/renew", "/finish"):
            try:
                self.send(op, dict(self.identity(job), result=self.expected[job["id"]]), worker)
            except HTTPError as error:
                insist(error.code == 409, f"stale {op} returned {error.code}")
                self.statuses.append(dict(result="stale rejection", op=op, status=error.code))
            else:
                raise AssertionError("superseded lease request succeeded")
        self.finish(replacement, takeover)

    def run(self):
        with ExitStack() as stack:
            self.stack = stack
            ports = (local_port(), local_port())
            self.proxy_port = local_port()
            addresses = [f"127.0.0.1:{port}" for port in ports]
            index = random.Random(self.seed).randrange(2)
            self.victim_address, self.survivor = addresses[index], addresses[1 - index]
            gates = self.arm == "fault" and self.boundary in ("before", "after")
            options = ("coordinator", str(self.gate), "--operation", self.operation, "--boundary", self.boundary)
            nodes = [self.start(f"coordinator-{i}", port, options if gates and i == index else None)
                     for i, port in enumerate(ports)]
            self.start("proxy", self.proxy_port, ("proxy", str(self.proxy_trace), "--route", str(self.route)),
                       dict(SPAREGRID_UPSTREAMS=",".join(addresses)))
            self.url = f"http://127.0.0.1:{self.proxy_port}"
            workers = [self.pair(f"worker-{i}") for i in range(3)]
            self.create_work()
            self.started = time.monotonic()
            if gates:
                self.pin(self.victim_address)
                self.recover(workers[0], nodes[index], self.survivor)
                self.start("coordinator-rejoined", ports[index])
                self.pin(self.victim_address)
                await_value(self.ready_through_proxy)
                reused = self.claim(workers[1])
                insist(reused is not None and self.trace()[-2]["destination"] == self.victim_address,
                       "rejoined process did not claim shared pending work")
                self.finish(workers[1], reused)
                self.pin("")
            elif self.arm == "control":
                self.run_control(workers[0])
            elif self.boundary == "budget":
                self.budget(*workers[:2])
            else:
                self.database_outage(workers[0], ports)
            for i in range(len(self.expected)):
                worker = workers[i % len(workers)]
                job = self.claim(worker)
                if job:
                    self.finish(worker, job)
            self.finished_at = time.monotonic()
            self.verify()
            insist(all(node.poll() is None for i, node in enumerate(nodes) if not gates or i != index),
                   "unexpected coordinator process exit")

    def preserve(self, error=None):
        result = super().preserve(error)
        trace = self.trace()
        replies = [r for r in trace if r["phase"] == "reply" and r["status"] == 200 and self.kill is not None
                   and r["at"] >= self.kill and r["operation"] == "/" + self.operation]
        retry = [r for r in trace if r["phase"] == "forward" and self.kill is not None
                 and r["at"] >= self.kill and r["operation"] == "/" + self.operation
                 and (self.target_finished_at is None or r["at"] <= self.target_finished_at)]
        if error is None and self.kill is not None:
            insist(replies and replies[0]["destination"] == self.survivor,
                   "missing accepted survivor request after SIGKILL")
        result.update(arm=self.arm, victim=self.victim_address, survivor=self.survivor, kill_at=self.kill,
                      completion_s=self.finished_at - self.started if self.finished_at else None,
                      target_completion_s=self.target_finished_at - self.started if self.target_finished_at else None,
                      kill_to_first_success_s=replies[0]["at"] - self.kill if replies else None,
                      first_success_at=replies[0]["at"] if replies else None,
                      kill_to_target_completion_s=self.target_finished_at - self.kill
                      if self.target_finished_at and self.kill else None,
                      fault_end_to_target_completion_s=self.target_finished_at - self.fault_end
                      if self.target_finished_at and self.fault_end else None,
                      after_kill_request_attempts=len(retry), compute_count=self.compute_count,
                      wasted_computations=self.compute_count - len(self.manifest), retry_results=self.retry_results)
        return result


def configure(product):
    global api, stock_execute
    checked = subprocess.check_output(["git", "-C", str(product), "rev-parse", "HEAD"], text=True).strip()
    dirty = subprocess.check_output(["git", "-C", str(product), "status", "--porcelain", "-uno"], text=True)
    insist(checked == PRODUCT and not dirty, "product checkout must be clean and at " + PRODUCT)
    sys.path.insert(0, str(product))
    import compute_api as api
    from postgres_queue import PostgresQueue, migrate
    from tools.check_history import Violation, check

    stock_execute = api.execute
    smoke.keep_lease, smoke.request, smoke.work_once = api.keep_lease, api.request, api.work_once
    smoke.PostgresQueue, smoke.migrate, smoke.Violation, smoke.check = PostgresQueue, migrate, Violation, check


def one_arm(seed, operation, boundary, arm, product, directory):
    directory = directory.resolve()
    directory.mkdir(parents=True)
    with TemporaryDirectory(prefix="sg7-", dir="/tmp") as folder:
        db = Path(folder)
        subprocess.run(["initdb", "-D", str(db / "data"), "-A", "trust", "-U", "sparegrid",
                        "--no-locale", "--encoding=UTF8"], check=True, stdout=subprocess.DEVNULL)
        pg(db, "start")
        trial = FullTrial(seed, operation, boundary, directory, db, product, arm=arm)
        try:
            smoke.migrate(trial.queue.dsn, history=True)
            try:
                trial.run()
                result = trial.preserve()
            except Exception as error:
                result = trial.preserve(error)
                write_json(directory / "result.json", result)
                raise
            write_json(directory / "result.json", result)
            return result
        finally:
            pg(db, "stop")
            (directory / "postgres.log").write_bytes((db / "postgres.log").read_bytes())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--product", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=87101)
    parser.add_argument("--repetitions", type=int, default=DEFAULT_REPS)
    args = parser.parse_args()
    configure(args.product.resolve())
    args.output.mkdir(parents=True)
    schedule = []
    for repetition in range(args.repetitions):
        cases = list(CASES)
        random.Random(args.seed + repetition).shuffle(cases)
        for operation, boundary in cases:
            schedule.append((args.seed + len(schedule), operation, boundary))
    write_json(args.output / "machine.json", dict(commit=PRODUCT, machine=platform.platform(),
               cpu=subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip(),
               logical_cores=os.cpu_count(), ram_bytes=int(subprocess.check_output(["sysctl", "-n", "hw.memsize"])),
               python=sys.version, postgres=subprocess.check_output(["postgres", "--version"], text=True).strip(),
               schedule=schedule))
    for order, (seed, operation, boundary) in enumerate(schedule):
        arms = ("control", "fault") if order % 2 == 0 else ("fault", "control")
        print(f"seed={seed} {operation}:{boundary} order={','.join(arms)}", flush=True)
        pair = {arm: one_arm(seed, operation, boundary, arm, args.product.resolve(),
                             args.output / str(seed) / arm) for arm in arms}
        fixtures = [(args.output / str(seed) / arm / "inputs.json").read_bytes() for arm in arms]
        insist(fixtures[0] == fixtures[1], "paired input mismatch")
        result = dict(seed=seed, operation=operation, boundary=boundary, arm_order=arms, **pair,
                      paired_completion_delay_s=pair["fault"]["completion_s"] - pair["control"]["completion_s"],
                      paired_target_delay_s=pair["fault"]["target_completion_s"] - pair["control"]["target_completion_s"])
        with (args.output / "pairs.jsonl").open("a") as stream:
            stream.write(json.dumps(result) + "\n")
        print(f"seed={seed} PASS", flush=True)


if __name__ == "__main__":
    main()
