"""Opt-in shared PostgreSQL queue for concurrent coordinators."""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row

from compute_queue import ComputeQueue

SCHEMA_VERSION = 1
SETTINGS = "-c statement_timeout=3000 -c lock_timeout=2000"


class Connection(psycopg.Connection):
    def execute(self, query, params=None, **kwargs):
        # Queue SQL uses qmark parameters. Its statements are static and
        # contain no literal question marks or PostgreSQL JSON operators.
        return super().execute(query.replace("?", "%s"), params, **kwargs)


class RevokedWorker(Exception):
    """Worker authorization changed before the operation acquired its lock."""


def migrate(dsn, *, history=False):
    with Connection.connect(dsn, options=SETTINGS, connect_timeout=2) as db:
        db.execute("SELECT pg_advisory_xact_lock(7307001)")
        db.execute("""CREATE TABLE IF NOT EXISTS sparegrid_schema (
            singleton BOOLEAN PRIMARY KEY CHECK (singleton),
            version INTEGER NOT NULL
        )""")
        version = db.execute("SELECT version FROM sparegrid_schema").fetchone()
        if version is None:
            db.execute(Path(__file__).with_name("postgres_schema.sql").read_text())
            db.execute("INSERT INTO sparegrid_schema VALUES (TRUE, ?)", (SCHEMA_VERSION,))
        elif version[0] != SCHEMA_VERSION:
            raise ValueError("Unsupported SpareGrid PostgreSQL schema version")
        if history:
            if db.execute("SELECT 1 FROM jobs LIMIT 1").fetchone():
                raise ValueError("PostgreSQL transaction history requires a fresh queue")
            db.execute(Path(__file__).with_name("postgres_history.sql").read_text())


class PostgresQueue(ComputeQueue):
    insertion_order = "ordinal"
    write_lock = " FOR UPDATE"
    temporary_errors = (
        psycopg.OperationalError, psycopg.errors.LockNotAvailable,
        psycopg.errors.QueryCanceled, psycopg.errors.DeadlockDetected,
        psycopg.errors.SerializationFailure,
    )

    def __init__(self, dsn, *, history=False):
        self.dsn = dsn
        self.history = history

    def connect(self):
        return Connection.connect(self.dsn, row_factory=dict_row, options=SETTINGS, connect_timeout=2)

    @contextmanager
    def transaction(self, *, write=True):
        with self.connect() as db:
            if not write:
                db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            yield db

    def ready(self):
        with self.transaction(write=False) as db:
            if not db.execute("SELECT to_regclass('sparegrid_schema') AS schema").fetchone()["schema"]:
                return False
            row = db.execute("SELECT version FROM sparegrid_schema").fetchone()
            return row is not None and row["version"] == SCHEMA_VERSION

    def read_time(self, db):
        return db.execute("SELECT EXTRACT(EPOCH FROM clock_timestamp())::double precision AS tick").fetchone()["tick"]

    def record_decision(self, db, at, identity=None):
        if self.history:
            db.execute("""SELECT set_config('sparegrid.decision_at',?,true),
                set_config('sparegrid.request',?,true)""",
                (str(at), json.dumps(identity)))

    def export_history(self):
        with self.transaction(write=False) as db:
            rows = db.execute("SELECT * FROM transaction_history ORDER BY seq").fetchall()
            tasks = db.execute("SELECT id,sparegrid_job_state(jobs) AS state FROM jobs").fetchall()
            snapshot = dict(op="snapshot", at=self.read_time(db),
                            tasks={row["id"]: row["state"] for row in tasks})
        # The database sequence can leave gaps on a rolled-back write. Replay
        # indexes represent committed records, preserving the source sequence.
        for index, row in enumerate(rows, 1):
            row["source_seq"], row["seq"] = row["seq"], index
        snapshot["seq"] = len(rows) + 1
        return [*rows, snapshot]

    def lock_worker(self, db, worker):
        if not db.execute("SELECT id FROM compute_workers WHERE id=? FOR UPDATE", (worker,)).fetchone():
            return False
        return not db.execute("SELECT worker FROM revoked_workers WHERE worker=?", (worker,)).fetchone()

    @contextmanager
    def worker_transaction(self, worker):
        with self.transaction() as db:
            if not self.lock_worker(db, worker):
                raise RevokedWorker
            yield db

    def revoke_worker(self, worker):
        with self.transaction() as db:
            if not db.execute("SELECT id FROM compute_workers WHERE id=? FOR UPDATE", (worker,)).fetchone():
                return False
            held = db.execute("""SELECT id FROM jobs WHERE worker=? AND state='running'
                ORDER BY id FOR UPDATE""", (worker,)).fetchall()
            now = self.read_time(db)
            if db.execute("""INSERT INTO revoked_workers VALUES(?,?)
                ON CONFLICT DO NOTHING""", (worker, now)).rowcount:
                for job in held:
                    db.execute("UPDATE jobs SET expires=? WHERE id=? AND expires>?", (now, job["id"], now))
            return True

    def claim(self, worker, kinds, seconds=20, *, availability="ready"):
        with self.worker_transaction(worker) as db:
            now = self.read_time(db)
            if availability == "ready" and kinds:
                active = db.execute("""SELECT id,kind,input,attempts,lease,expires FROM jobs
                    WHERE worker=? AND state='running' AND expires>? FOR UPDATE""", (worker, now)).fetchone()
                now = self.read_time(db)
                if active and active["expires"] > now:
                    if active["kind"] not in kinds:
                        return None
                    return self.claim_response(active, active["lease"], active["attempts"],
                                               active["expires"], now, seconds)
            kinds_json = json.dumps(sorted(set(kinds)))
            if self.presence_due(db, worker, availability, kinds_json, now):
                db.execute("""INSERT INTO worker_presence(worker,last_seen,availability,kinds)
                    VALUES(?,?,?,?) ON CONFLICT(worker) DO UPDATE SET
                    last_seen=excluded.last_seen,availability=excluded.availability,kinds=excluded.kinds""",
                    (worker, now, availability, kinds_json))
            if availability != "ready" or not kinds:
                return None
            row = db.execute("""SELECT id,kind,input,state,expires,attempts,worker FROM jobs
                WHERE kind=ANY(?) AND (state='queued' OR (state='running' AND expires<=?))
                ORDER BY ordinal LIMIT 1 FOR UPDATE SKIP LOCKED""", (list(kinds), now)).fetchone()
            if row is None:
                return None
            now = self.read_time(db)
            if row["state"] == "running" and row["expires"] > now:
                return None
            self.record_decision(db, now)
            lease = uuid4().hex
            renew_until = now + 300
            expires = min(now + seconds, renew_until)
            db.execute("""UPDATE jobs SET state='running',worker=?,lease=?,expires=?,
                renew_until=?,attempts=attempts+1 WHERE id=?""",
                (worker, lease, expires, renew_until, row["id"]))
            self.event(db, row["id"], "reassigned" if row["attempts"] else "claimed",
                       worker, row["worker"])
            return self.claim_response(row, lease, row["attempts"] + 1, expires, now, seconds)

    def event(self, db, job, kind, worker, previous_worker=None):
        db.execute("""INSERT INTO task_events(job,kind,worker,previous_worker,created)
            VALUES(?,?,?,?,?)""", (job, kind, worker, previous_worker, self.read_time(db)))

    def lock_owned_job(self, db, job, worker, lease, attempt):
        return db.execute("""SELECT state,expires,renew_until,result FROM jobs
            WHERE id=? AND worker=? AND lease=? AND attempts=COALESCE(?,attempts)
            FOR UPDATE""", (job, worker, lease, attempt)).fetchone()

    def renew(self, job, worker, lease, seconds=20, *, attempt=None):
        with self.worker_transaction(worker) as db:
            row = self.lock_owned_job(db, job, worker, lease, attempt)
            now = self.read_time(db)
            if not row or row["state"] != "running" or min(row["expires"], row["renew_until"]) <= now:
                return None
            self.record_decision(db, now, dict(task=job, worker=worker, lease=lease, attempt=attempt))
            expires = min(max(row["expires"], now + seconds), row["renew_until"])
            db.execute("UPDATE jobs SET expires=? WHERE id=?", (expires, job))
            return expires - now

    def finish(self, job, worker, lease, result, *, failed=False, attempt=None):
        encoded = json.dumps(result, sort_keys=True)
        state = "failed" if failed else "complete"
        with self.worker_transaction(worker) as db:
            row = self.lock_owned_job(db, job, worker, lease, attempt)
            if not row:
                return False
            if row["state"] == state:
                return row["result"] == encoded
            now = self.read_time(db)
            if row["state"] != "running" or row["expires"] <= now:
                return False
            self.record_decision(db, now, dict(task=job, worker=worker, lease=lease, attempt=attempt))
            db.execute("UPDATE jobs SET state=?,result=? WHERE id=?", (state, encoded, job))
            self.event(db, job, state, worker)
            return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Initialize the SpareGrid PostgreSQL schema")
    parser.add_argument("--history", action="store_true", help="Install audit triggers on a fresh benchmark database")
    args = parser.parse_args()
    migrate(os.environ["SPAREGRID_POSTGRES_DSN"], history=args.history)
