"""Disposable coordinator and worker instrumentation. Never imported by the product."""
import json
import os
from pathlib import Path
import sqlite3
import sys
from threading import local
import time
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
import compute_api as api


def append(destination, **fields):
    with open(destination, "a") as file:
        file.write(json.dumps(dict(at=time.monotonic(), **fields)) + "\n")


def worker():
    global api
    source = os.environ.get("P5_STOCK_WORKER")
    if source:
        from importlib.util import module_from_spec, spec_from_file_location
        spec = spec_from_file_location("stock_compute_api", source)
        api = module_from_spec(spec)
        spec.loader.exec_module(api)
    request, execute = api.request, api.execute
    log = os.environ["P5_WORKER_LOG"]
    current = local()

    def observed(path, body=None, **kwargs):
        start = time.monotonic()
        try:
            reply = request(path, body, **kwargs)
        except Exception as error:
            append(log, path=path, start=start, body=body,
                   status=error.code if isinstance(error, HTTPError) else None,
                   error=type(error).__name__)
            raise
        job = reply.get("job")
        if job:
            current.job = {key: job[key] for key in ("id", "lease", "attempt")}
        append(log, path=path, start=start, body=body,
               reply=current.job if job else reply)
        return reply

    def delayed(kind, source):
        time.sleep(float(os.environ["P5_COMPUTE"]))
        result = execute(kind, source)
        append(log, computed=current.job, result=result)
        return result

    api.request, api.execute = observed, delayed
    api.main()


def coordinator():
    gate = os.environ.get("SPAREGRID_PHASE5_HOOK")
    if not gate:
        api.main()
        return
    from unittest.mock import patch
    from compute_queue import ComputeQueue
    import transaction_history

    out = Path(os.environ["P5_OUT"])
    marker = out / (os.environ["P5_GENERATION"] + ".gate.json")
    state = local()

    def pause(point, **details):
        if point != gate:
            return
        try:
            fd = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            return
        with os.fdopen(fd, "w") as file:
            json.dump(dict(point=point, at=time.monotonic(), **details), file)
        while True:
            time.sleep(1)

    pause("startup")
    connect = sqlite3.connect
    opening = local()
    resume = os.environ.get("P5_RESUME") == "1"
    mutation = os.environ.get("P5_MUTATION") if resume else None

    class Connection(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            # Only adapt the audit installer's fresh-database guard. The
            # driver independently validates the existing table on restart.
            if resume and getattr(opening, "audit", False):
                if sql == "SELECT 1 FROM jobs LIMIT 1":
                    return super().execute("SELECT 1 WHERE 0")
                if sql.startswith("CREATE TABLE transaction_history("):
                    sql = sql.replace("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1)
            return super().execute(sql, parameters)

        def __exit__(self, kind, value, trace):
            route = getattr(state, "route", "")
            if kind is None and self.in_transaction and getattr(state, "write", False):
                if gate == "early-finish" and route == "/finish":
                    # A deliberate protocol mutation on a disposable run.
                    from protocol import Handler
                    Handler.reply(state.handler, {"accepted": True}, 200)
                    pause("early-finish")
                if gate == "audit-before" and route == "/finish":
                    row = self.execute("SELECT op FROM transaction_history ORDER BY seq DESC LIMIT 1").fetchone()
                    if row and row[0] == "terminal":
                        pause("audit-before")
                if route != "/claim" or getattr(state, "assigned", False):
                    pause(route + ":before")
            return super().__exit__(kind, value, trace)

    def connection(*args, **kwargs):
        db = connect(*args, **kwargs, factory=Connection)

        def trace(sql):
            if sql.startswith("BEGIN"):
                state.write = sql == "BEGIN IMMEDIATE"
                state.assigned = False
            if sql.lstrip().startswith("UPDATE jobs SET state='running'"):
                state.assigned = True

        db.set_trace_callback(trace)
        return db

    enable = transaction_history.enable

    def install(queue):
        opening.audit = True
        try:
            enable(queue)
        finally:
            opening.audit = False

        if mutation in ("reset-attempt", "live-reassign"):
            with queue.transaction() as db:
                now = queue.clock()
                row = db.execute("SELECT * FROM jobs WHERE state='running' AND expires>? LIMIT 1",
                                 (now,)).fetchone()
                if row is None:
                    raise RuntimeError("Mutation requires a live lease")
                if mutation == "reset-attempt":
                    db.execute("UPDATE jobs SET attempts=0 WHERE id=?", (row["id"],))
                else:
                    from uuid import uuid4
                    winner = db.execute("SELECT id FROM compute_workers WHERE id!=? LIMIT 1",
                                        (row["worker"],)).fetchone()["id"]
                    db.execute("""UPDATE jobs SET worker=?,lease=?,expires=expires+1,
                                  attempts=attempts+1 WHERE id=?""",
                               (winner, uuid4().hex, row["id"]))
        if mutation == "omit-terminal":
            event = queue.event
            queue.event = lambda db, job, kind, *args: (
                None if kind == "complete" else event(db, job, kind, *args))

    claim, renew = ComputeQueue.claim, ComputeQueue.renew
    lease = float(os.environ["P5_LEASE"])

    def attach(handler):
        class Observed(handler):
            def do_POST(self):
                state.route, state.handler = self.path, self
                try:
                    return super().do_POST()
                finally:
                    state.route, state.handler = "", None

            def reply(self, data, status=200, **kwargs):
                if isinstance(data, dict) and ((self.path == "/batches" and status == 201)
                    or (self.path == "/claim" and data.get("job"))
                    or (self.path in ("/finish", "/renew") and data.get("accepted"))):
                    job = data.get("job") or {}
                    pause(self.path + ":after", id=job.get("id") or data.get("id"))
                if (os.environ["P5_GENERATION"] == "restarted" and
                    self.path in ("/claim", "/renew", "/finish") and status == 200):
                    append(out / "restarted.accepted.jsonl", path=self.path,
                           assigned=bool(data.get("job")))
                return super().reply(data, status, **kwargs)

        from protocol import serve
        serve(Observed)

    with patch.object(sqlite3, "connect", connection), patch.object(transaction_history, "enable", install), \
         patch.object(ComputeQueue, "claim", lambda q,w,k,**kw: claim(q,w,k,lease,**kw)), \
         patch.object(ComputeQueue, "renew", lambda q,j,w,l,**kw: renew(q,j,w,l,lease,**kw)), \
         patch.object(api, "serve", attach):
        api.coordinator()


if __name__ == "__main__":
    if sys.argv[1] == "observe-worker":
        del sys.argv[1]
        worker()
    else:
        coordinator()
