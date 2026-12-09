"""Opt-in coordinator history for local failure-model experiments."""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
from threading import Lock
import time


def snapshot(database):
    with closing(sqlite3.connect(database)) as db:
        db.row_factory = sqlite3.Row
        return {row["id"]: dict(row) for row in db.execute("""
            SELECT id,state,worker,lease,attempts,expires,
            (SELECT count(*) FROM task_events WHERE job=jobs.id
             AND kind IN ('complete','failed')) AS terminal_events,
            (SELECT max(created) FROM task_events WHERE job=jobs.id
             AND kind IN ('complete','failed')) AS finished_at
            FROM jobs ORDER BY rowid
        """)}


class Capture:
    def __init__(self, stream):
        self.stream = stream
        self.body = {}

    def read(self, length):
        data = self.stream.read(length)
        try:
            value = json.loads(data)
            if isinstance(value, dict):
                self.body = value
        except (UnicodeError, ValueError):
            pass
        return data


def history_handler(handler, queue, destination):
    database = queue.path
    path = Path(destination)
    lock = Lock()
    expired = set()
    decisions = []

    def decision_clock():
        at = time.time()
        decisions.append(at)
        return at

    queue.clock = decision_clock

    def append(records):
        with path.open("a", encoding="utf-8") as stream:
            for record in records:
                stream.write(json.dumps(record, separators=(",", ":")) + "\n")

    # Refuse to mingle independently started coordinators in one history.
    with path.open("x", encoding="utf-8"):
        pass
    append([dict(op="start", at=time.time(), tasks=snapshot(database))])

    def worker_id(token):
        if not token:
            return None
        digest = hashlib.sha256(token.encode()).hexdigest()
        with closing(sqlite3.connect(database)) as db:
            row = db.execute("SELECT id FROM compute_workers WHERE digest=?", (digest,)).fetchone()
        return row[0] if row else None

    class Recorded(handler):
        def reply(self, data, status=200, kind="application/json", **kwargs):
            self.recorded_status = status
            self.recorded_job = data.get("job") if isinstance(data, dict) else None
            if getattr(self, "recording", False):
                self.pending_reply = (data, status, kind, kwargs)
                return None
            return super().reply(data, status, kind, **kwargs)

        def do_GET(self):
            if self.path == "/pool":
                return self.record("snapshot", super().do_GET)
            return super().do_GET()

        def do_POST(self):
            op = {"/claim":"claim", "/renew":"renew", "/finish":"finish",
                  "/jobs":"submit", "/batches":"submit"}.get(self.path)
            if self.path.startswith("/workers/") and self.path.endswith("/revoke"):
                op = "revoke"
            if self.path.startswith("/batches/"):
                if self.path.endswith("/cancel"):
                    op = "cancel"
                elif self.path.endswith("/retry"):
                    op = "submit"
            if op:
                return self.record(op, super().do_POST)
            return super().do_POST()

        def record(self, op, action):
            # This serialized observation mode is deliberately separate from
            # the default threaded request path. It orders snapshots and effects.
            with lock:
                before = snapshot(database)
                at = time.time()
                stream = self.rfile
                capture = Capture(stream)
                self.rfile = capture
                self.recorded_status = None
                self.recorded_job = None
                decisions.clear()
                self.recording = True
                self.pending_reply = None
                worker = worker_id(self.bearer()) if op in ("claim","renew","finish") else None
                if op == "revoke":
                    worker = self.path.split("/")[2]
                try:
                    action()
                finally:
                    self.recording = False
                    self.rfile = stream
                    ended = time.time()
                    after = snapshot(database)
                    records = []
                    for key, item in before.items():
                        identity = (key, item["attempts"])
                        if (item["state"] == "running" and item["expires"] <= at
                                and identity not in expired):
                            expired.add(identity)
                            records.append(dict(op="expire", at=at, task=key,
                                                worker=item["worker"], lease=item["lease"],
                                                attempt=item["attempts"], decision="accepted", status=None))
                    job = self.recorded_job
                    payload = capture.body
                    key = job["id"] if job else payload.get("id")
                    status = self.recorded_status
                    record = dict(op=op, at=at, ended=ended, task=key, worker=worker,
                                  lease=job["lease"] if job else payload.get("lease"),
                                  attempt=job["attempt"] if job else payload.get("attempt"),
                                  protocol_version=job.get("protocol_version", 1) if job else payload.get("protocol_version",1),
                                  request_protocol_version=payload.get("protocol_version",1),
                                  decision_at=decisions[-1] if decisions else None,
                                  status=status, decision="accepted" if status is not None and 200<=status<300 else "rejected",
                                  changes={key: item for key,item in after.items() if before.get(key)!=item},
                                  removed=sorted(before.keys()-after.keys()))
                    if op=="snapshot":
                        record["tasks"] = after
                    append([*records, record])
                reply = self.pending_reply
                self.pending_reply = None
            if reply is not None:
                data, status, kind, kwargs = reply
                return super().reply(data, status, kind, **kwargs)
    return Recorded
