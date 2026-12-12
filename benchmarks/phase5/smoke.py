"""Run one isolated, restart-spanning campaign and retain evidence per seed."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
import base64
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import secrets
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from unittest.mock import patch

from launch import ROOT, append, api
from tools.check_history import check, Violation
from transaction_history import export

GATES = ("/batches:before", "/batches:after", "/claim:before", "/claim:after",
         "/renew:before", "/renew:after", "/finish:before", "/finish:after",
         "audit-before", "startup-repeat")
LEASE = 4


def jsonlines(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines(keepends=True)
            if line.endswith("\n")]


def until(function, seconds=40):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        answer = function()
        if answer:
            return answer
        time.sleep(.02)
    raise TimeoutError("Missing checkpoint: " + str(function))


def stop(process):
    if process.poll() is None:
        process.kill()
    return process.wait(timeout=5)


def read(db, query, parameters=()):
    with closing(sqlite3.connect(db, timeout=1)) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute(query, parameters)]


def jsonfile(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def one(out, seed, gate, *, outage=None, lease=LEASE, control=False, stock=None, mutation=""):
    print(f"seed={seed} boundary={gate}", flush=True)
    out.mkdir()
    db = out / "queue.db"
    rng = random.Random(seed)
    workers = rng.randint(3, 6)
    count = rng.randint(10, 20)
    inputs = [rng.randbytes(rng.randint(2048, 8192)) for _ in range(count)]
    labels = [f"{seed}-{i}" for i in range(count)]
    expected = dict(zip(labels, (hashlib.sha256(data).hexdigest() for data in inputs)))
    payload = {"tasks": [dict(kind="checksum", label=label,
                             input=base64.b64encode(data).decode())
                         for label, data in zip(labels, inputs)]}
    jsonfile(out / "manifest.json", expected)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = str(sock.getsockname()[1])
    url = "http://127.0.0.1:" + port
    env = dict(os.environ, BIND="127.0.0.1", PORT=port, SPAREGRID_URL=url,
               SPAREGRID_OWNER_TOKEN=secrets.token_urlsafe(32),
               SPAREGRID_OWNER_TOKEN_SHA256="", SPAREGRID_HISTORY="",
               SPAREGRID_TRANSACTION_HISTORY="1", SPAREGRID_DB=str(db),
               P5_OUT=str(out), P5_LEASE=str(lease), P5_STOCK_WORKER=str(stock or ""),
               P5_MUTATION=mutation)
    log = out / "driver.jsonl"
    launcher = str(Path(__file__).with_name("launch.py"))
    kills = []
    logs = [out / f"worker-{i}.jsonl" for i in range(workers)]
    worker_list = []
    with ExitStack() as stack:
        stack.enter_context(patch.dict(os.environ, env))
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=1))

        def call(path, body=None, **kwargs):
            try:
                result = api.request(path, body, timeout=30, **kwargs)
                append(log, path=path, acknowledged=True, result=result)
                return result
            except Exception as error:
                append(log, path=path, acknowledged=False, error=type(error).__name__)
                raise

        def spawn(args, log_path, **settings):
            output = stack.enter_context(log_path.open("wb"))
            process = subprocess.Popen([sys.executable, launcher, *args],
                                       cwd=ROOT, env=dict(env, **settings),
                                       stdout=output, stderr=output)
            stack.callback(stop, process)
            return process

        def start_coordinator(generation, point, resume=False):
            if resume:
                cols = read(db, "PRAGMA table_info(transaction_history)")
                assert [col["name"] for col in cols] == [
                    "seq", "op", "task", "at", "old_state", "new_state", "request"]
            append(log, started=generation, point=point)
            return spawn(["serve"], out / (generation + ".log"), P5_GENERATION=generation,
                         SPAREGRID_PHASE5_HOOK=point, P5_RESUME="1" if resume else "0")

        def wait_ready(proc, generation):
            def connect():
                if proc.poll() is not None:
                    raise RuntimeError(f"{generation} exited, inspect its log")
                try:
                    with socket.create_connection(("127.0.0.1", int(port)), timeout=.1):
                        return True
                except OSError:
                    return False
            until(connect)
            append(log, ready=generation)

        def kill(proc, generation):
            def marker():
                if proc.poll() is not None:
                    raise RuntimeError(f"{generation} exited before gate")
                try:
                    return json.loads((out / (generation + ".gate.json")).read_text())
                except (FileNotFoundError, json.JSONDecodeError):
                    return None
            location = until(marker)
            observed = time.monotonic()
            assert stop(proc) == -9
            kills.append(dict(**location, kill_at=observed, generation=generation))
            append(log, killed=kills[-1])

        repeated = gate == "startup-repeat"
        proc = start_coordinator("original", "observe-only" if control else "/claim:after" if repeated else gate)
        wait_ready(proc, "original")
        credentials = []
        for i in range(workers):
            code = api.request("/pair/create", {})["code"]
            cred = dict(api.request("/pair/redeem", dict(name=f"worker-{i}", code=code),
                                   anonymous=True), url=url)
            credentials.append(cred)
            # The worker credential file lives outside the retained evidence.
        from tempfile import TemporaryDirectory
        private = Path(stack.enter_context(TemporaryDirectory()))
        for i, (cred, worker_log) in enumerate(zip(credentials, logs)):
            path = private / str(i)
            path.write_text(json.dumps(cred))
            path.chmod(0o600)
            worker_list.append(spawn(
                ["observe-worker", "work", "--credentials", str(path), "--kind", "checksum"],
                out / f"worker-{i}.stderr", P5_WORKER_LOG=str(worker_log),
                P5_COMPUTE=str(max(5, lease / 3 + 1.5)) if gate.startswith("/renew") else ".18"))
        workload_start = time.monotonic()
        submit = pool.submit(call, "/batches", payload)
        long = outage == "long" if outage else gate in ("/renew:before", "/claim:after", "startup-repeat")
        before = []
        first_seq = 0
        if control:
            submit.result()
        else:
            kill(proc, "original")
            before = read(db, "SELECT id,state,worker,lease,attempts,expires,result FROM jobs")
            first_seq = read(db, "SELECT COALESCE(MAX(seq),0) AS seq FROM transaction_history")[0]["seq"]
            jsonfile(out / "pre-restart.json", before)
            if repeated:
                boot = start_coordinator("interrupted-startup", "startup", True)
                kill(boot, "interrupted-startup")
            if long:
                expiry = max((row["expires"] or 0 for row in before), default=0)
                elapsed = time.monotonic() - kills[0]["kill_at"]
                time.sleep(max(0, expiry - time.time() + .55,
                               lease + .55 - elapsed if outage else 0))
            if gate == "early-finish":
                # Preserve the external acknowledgement before freezing workers,
                # so recomputation cannot hide the missing committed effect.
                ack = until(lambda: next((row for path in logs for row in jsonlines(path)
                    if row.get("path") == "/finish" and row.get("reply") == {"accepted": True}), None))
                for worker in worker_list:
                    worker.send_signal(signal.SIGSTOP)
            proc = start_coordinator("restarted", "observe-only", True)
            wait_ready(proc, "restarted")
            if mutation in ("reset-attempt", "live-reassign"):
                records = export(db, out / "history.jsonl")
                check(records)
                raise AssertionError("Restart mutation survived the checker")
            if gate.startswith("/batches"):
                try:
                    submit.result()
                except (OSError, api.HTTPException):
                    pass
                present = read(db, "SELECT label FROM batch_tasks")
                if gate.endswith(":before"):
                    assert present == [], present
                    call("/batches", payload)
                else:
                    assert sorted(row["label"] for row in present) == sorted(labels), present
            else:
                submit.result()

        def observations():
            return [(index, row) for index, path in enumerate(logs) for row in jsonlines(path)]

        if gate == "early-finish":
            acknowledged = ack["body"]["id"]
            restored = read(db, "SELECT id,state,lease,attempts,result FROM jobs WHERE id=?",
                            (acknowledged,))
            jsonfile(out / "post-restart-acknowledged-job.json", restored)
            if not any(row["state"] == "complete" for row in restored):
                jsonfile(out / "mutation-caught.json", dict(check="acknowledged_finish_missing",
                         seed=seed, job=acknowledged, acknowledgement=ack, post_restart=restored))
                return dict(seed=seed, mutation_caught="acknowledged_finish_missing")
            raise AssertionError("Early success survived without commit boundary check")

        def drained():
            jobs = read(db, """SELECT batch_tasks.label,jobs.* FROM jobs
                           JOIN batch_tasks ON jobs.id=batch_tasks.job""")
            if any(row["state"] == "failed" for row in jobs):
                raise AssertionError("Unexpected failed job")
            return jobs if len(jobs) == count and all(row["state"] == "complete" for row in jobs) else None

        jobs = until(drained, seconds=120)
        completion_s = time.monotonic() - workload_start
        records = export(db, out / "history.jsonl")
        preserved = {row["id"]: row for row in jobs}
        for row in before:
            if row["state"] == "complete":
                assert all(preserved[row["id"]][k] == row[k] for k in ("state","result","lease","attempts")), row["id"]
        assert len(read(db, "SELECT id FROM jobs")) == count
        assert len(read(db, "SELECT id FROM batches")) == 1
        assert Counter(row["label"] for row in jobs) == Counter(labels)
        for row in jobs:
            actual = hashlib.sha256(base64.b64decode(json.loads(row["input"]))).hexdigest()
            assert actual == expected[row["label"]] == json.loads(row["result"]), row["id"]
            events = read(db, "SELECT kind FROM task_events WHERE job=? AND kind IN ('complete','failed')",
                          (row["id"],))
            assert events == [{"kind": "complete"}], (row["id"], events)
        assert all(worker.poll() is None for worker in worker_list)
        observed = observations()
        for _, req in observed:
            if req.get("path") == "/finish" and req.get("reply") == {"accepted": True}:
                assert any(row["id"] == req["body"]["id"] and row["state"] == "complete" and
                           json.loads(row["result"]) == req["body"]["result"] for row in jobs)
        replay = None
        if gate == "/finish:after" and not control:
            lost = next((item for item in observed if item[1].get("path") == "/finish"
                         and item[1].get("error") and any(
                             row["id"] == item[1]["body"]["id"] and row["state"] == "complete"
                             and row["lease"] == item[1]["body"]["lease"] for row in before)), None)
            assert lost, "No worker observed the dropped accepted finish"
            i, row = lost
            identical = [r for j, r in observed if j == i and r.get("path") == "/finish"
                         and r.get("body") == row["body"] and r["start"] > row["start"]]
            next_poll = next((r for j, r in observed if j == i and r.get("path") == "/claim"
                              and r["start"] > row["at"]), None)
            if next_poll is None:
                next_poll = until(lambda: next((r for j,r in observations() if j == i
                    and r.get("path") == "/claim" and r["start"] > row["at"]), None))
            event_total = read(db, "SELECT COUNT(*) AS n FROM task_events")[0]["n"]
            replay = dict(stock_exact_retries=len(identical), transport=row["error"],
                          next_poll_s=next_poll["start"] - row["at"],
                          separate_http_200=call("/finish",row["body"],credentials=credentials[i]))
            assert replay["separate_http_200"] == {"accepted": True}
            assert read(db, "SELECT COUNT(*) AS n FROM task_events")[0]["n"] == event_total

        records = export(db, out / "history.jsonl")
        assert check(records, require_terminal=True) == dict(tasks=count, terminal=count)
        corrupted = None
        if gate == "/claim:after" and not control and outage is None:
            for record in records:
                old, new = record.get("old_state"), record.get("new_state")
                if record["seq"] > first_seq and old and old["attempt"] and new and new["state"] == "running" and new["attempt"] > old["attempt"]:
                    new["attempt"] = old["attempt"] - 1
                    try:
                        check(records, require_terminal=True)
                    except Violation as error:
                        corrupted = str(error)
                        (out / "corrupt-prefix.jsonl").write_text("".join(
                            json.dumps(r) + "\n" for r in records[:record["seq"]]))
                        break
                    raise AssertionError("Checker missed corrupted attempt")
            assert corrupted, "No post-restart reassignment could be mutated"
        observed = observations()
        finished = {(row["id"], row["lease"]) for row in jobs}
        wasted = sum((row["computed"]["id"], row["computed"]["lease"]) not in finished
                     for _,row in observed if "computed" in row)
        renewed = [row for _,row in observed if row.get("path") == "/renew"
                   and row.get("reply", {}).get("accepted") and kills and row["start"] > kills[-1]["kill_at"]
                   and any(job["lease"] == row["body"]["lease"] for job in before)]
        first_ok = min((row["at"] for _, row in observed if kills and row.get("reply") is not None
                        and row["start"] >= kills[-1]["kill_at"]),default=None)
        if gate == "/renew:after" and not control and not long:
            assert renewed, "Short restart did not observe continued renewal"
        summary = dict(seed=seed, boundary=gate, tasks=count, workers=workers, kills=kills,
                       lease_s=lease, control=control, completion_s=completion_s,
                       outage="long" if long else "short", wasted=wasted,
                       old_lease_renewals=len(renewed), checker_corruption=corrupted,
                       first_worker_reply_s=first_ok-kills[-1]["kill_at"] if first_ok else None,
                       replay=replay, handoffs=sum(row["attempts"]-1 for row in jobs),
                       computed=sum("computed" in row for _,row in observed))
        return summary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out", type=Path)
    parser.add_argument("--mutation", action="store_true")
    parser.add_argument("--finish-after-only", action="store_true")
    args = parser.parse_args()
    args.out = args.out.resolve()
    args.out.mkdir()
    jsonfile(args.out / "machine.json", dict(
        commit=subprocess.check_output(["git","rev-parse","HEAD"],cwd=ROOT,text=True).strip(),
        machine=platform.platform(), python=sys.version, cores=os.cpu_count(), sqlite=sqlite3.sqlite_version))
    schedule = enumerate(GATES, 75001)
    if args.mutation:
        schedule = [(75100, "early-finish")]
    if args.finish_after_only:
        schedule = [(75008, "/finish:after")]
    for seed, gate in schedule:
        try:
            folder = args.out / str(seed)
            summary = one(folder, seed, gate)
            if not args.mutation:
                from summarize import measure
                summary.update(measure(summary, folder))
        except Exception as error:
            append(args.out / "runs.jsonl", seed=seed, point=gate, error=repr(error))
            raise
        append(args.out / "runs.jsonl", **summary)
        print(json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
