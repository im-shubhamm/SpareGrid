"""Benchmark-only gates around the unmodified Phase 7 coordinator and proxy."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import sys
from threading import Event, local
import time

sys.path.insert(0, os.environ["SPAREGRID_SMOKE_PRODUCT"])


def append(path, **data):
    with path.open("a") as log:
        log.write(json.dumps(dict(at=time.monotonic(), **data)) + "\n")


def coordinator(args):
    import compute_api
    import postgres_queue

    context = local()

    def pause(operation, boundary, result):
        if args.operation != operation or args.boundary != boundary:
            return
        temporary = args.trace.with_suffix(".tmp")
        temporary.write_text(json.dumps(dict(op=operation, boundary=boundary, result=result,
                                             pid=os.getpid(), at=time.monotonic())))
        temporary.replace(args.trace)
        Event().wait()

    class GatedQueue(postgres_queue.PostgresQueue):
        @contextmanager
        def worker_transaction(self, worker):
            with super().worker_transaction(worker) as db:
                yield db
                if getattr(context, "operation", None):
                    pause(context.operation, "before", None)

    def gated(operation):
        original = getattr(GatedQueue, operation)

        def call(self, *values, **kwargs):
            context.operation = operation
            try:
                result = original(self, *values, **kwargs)
                pause(operation, "after", result)
                return result
            finally:
                context.operation = None
        return call

    if args.mutant:
        class MutatedQueue(postgres_queue.PostgresQueue):
            def claim(self, worker, kinds, seconds=20, *, availability="ready"):
                if args.mutant == "duplicate-claim":
                    with self.worker_transaction(worker) as db:
                        row = db.execute("""SELECT * FROM jobs WHERE state='running' AND worker<>?
                            ORDER BY ordinal LIMIT 1 FOR UPDATE""", (worker,)).fetchone()
                        now = self.read_time(db)
                        if row and row["expires"] > now:
                            lease = postgres_queue.uuid4().hex
                            self.record_decision(db, now)
                            db.execute("""UPDATE jobs SET worker=?, lease=?, expires=?, renew_until=?,
                                attempts=attempts+1 WHERE id=?""",
                                (worker, lease, now + seconds, now + 300, row["id"]))
                            self.event(db, row["id"], "reassigned", worker, row["worker"])
                            return self.claim_response(row, lease, row["attempts"] + 1, now + seconds, now, seconds)
                return super().claim(worker, kinds, seconds, availability=availability)

            def finish(self, job, worker, lease, result, *, failed=False, attempt=None):
                if args.mutant == "stale-finish":
                    with self.worker_transaction(worker) as db:
                        row = db.execute("SELECT * FROM jobs WHERE id=? FOR UPDATE", (job,)).fetchone()
                        now = self.read_time(db)
                        if row and row["state"] == "running" and row["attempts"] > attempt:
                            self.record_decision(db, now, dict(task=job, worker=worker, lease=lease, attempt=attempt))
                            db.execute("UPDATE jobs SET state='complete',result=? WHERE id=?", (json.dumps(result), job))
                            self.event(db, job, "complete", row["worker"])
                            return True
                return super().finish(job, worker, lease, result, failed=failed, attempt=attempt)

        postgres_queue.PostgresQueue = MutatedQueue
        compute_api.coordinator()
        return

    for operation in ("claim", "renew", "finish"):
        setattr(GatedQueue, operation, gated(operation))
    postgres_queue.PostgresQueue = GatedQueue
    compute_api.coordinator()


def proxy(args):
    import coordinator_proxy

    upstreams = coordinator_proxy.Upstreams
    connection = coordinator_proxy.HTTPConnection

    class RoutedUpstreams(upstreams):
        def choose(self):
            route = args.route.read_text().strip()
            if route == "drop":
                return self.addresses[0]
            if route:
                with self.lock:
                    return route if route in self.ready else None
            return super().choose()

    class ObservedConnection(connection):
        def request(self, method, url, body=None, headers=None, *, encode_chunked=False):
            self.operation = url
            if url != "/ready":
                data = json.loads(body) if body else {}
                append(args.trace, phase="forward", operation=url, destination=self.host + ":" + str(self.port),
                       job=data.get("id"), attempt=data.get("attempt"),
                       digest=hashlib.sha256(body or b"").hexdigest())
                if args.route.read_text().strip() == "drop":
                    append(args.trace, phase="transport_drop", operation=url, destination=self.host + ":" + str(self.port))
                    raise ConnectionResetError("benchmark transport gate")
            return super().request(method, url, body, headers or {}, encode_chunked=encode_chunked)

        def getresponse(self):
            response = super().getresponse()
            if self._method != "GET":
                append(args.trace, phase="reply", status=response.status, operation=self.operation,
                       destination=self.host + ":" + str(self.port))
            return response

    coordinator_proxy.Upstreams = RoutedUpstreams
    coordinator_proxy.HTTPConnection = ObservedConnection
    coordinator_proxy.main()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=("coordinator", "proxy"))
    parser.add_argument("trace", type=Path)
    parser.add_argument("--route", type=Path)
    parser.add_argument("--operation", choices=("claim", "renew", "finish"))
    parser.add_argument("--boundary", choices=("before", "after"))
    parser.add_argument("--mutant", choices=("duplicate-claim", "stale-finish"))
    args = parser.parse_args()
    (coordinator if args.role == "coordinator" else proxy)(args)


if __name__ == "__main__":
    main()
