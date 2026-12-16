"""Persistent job leases for the SpareGrid compute coordinator."""
from contextlib import closing
import hashlib
import json
import secrets
import sqlite3
import time
from contextlib import contextmanager
from uuid import uuid4


class ComputeQueue:
    insertion_order = "rowid"
    write_lock = ""

    def read_time(self, db):
        return time.time()

    def __init__(self, path):
        self.path = path
        self.clock = time.time
        with closing(self.connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
        with self.transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS jobs(
                id TEXT PRIMARY KEY, kind TEXT NOT NULL, input TEXT NOT NULL,
                state TEXT NOT NULL, worker TEXT, lease TEXT, expires REAL,
                attempts INTEGER NOT NULL DEFAULT 0, result TEXT
            )""")

            columns = {column["name"] for column in db.execute("PRAGMA table_info(jobs)")}
            if "renew_until" not in columns:
                db.execute("ALTER TABLE jobs ADD COLUMN renew_until REAL")

            db.execute("""CREATE INDEX IF NOT EXISTS jobs_running_worker
                ON jobs(worker, expires) WHERE state='running'""")
            db.execute("""CREATE INDEX IF NOT EXISTS jobs_claimable
                ON jobs(kind, state, expires) WHERE state IN ('queued', 'running')""")

            db.execute("""CREATE TABLE IF NOT EXISTS batches(
                id TEXT PRIMARY KEY
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS batch_tasks(
                batch TEXT NOT NULL, position INTEGER NOT NULL,
                job TEXT NOT NULL UNIQUE, label TEXT NOT NULL,
                PRIMARY KEY(batch, position)
            )""")

            db.execute("""CREATE TABLE IF NOT EXISTS batch_retries(
                original TEXT PRIMARY KEY, replacement TEXT NOT NULL UNIQUE
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS pairing_codes(
                digest TEXT PRIMARY KEY, expires REAL NOT NULL
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS compute_workers(
                id TEXT PRIMARY KEY, name TEXT NOT NULL, digest TEXT NOT NULL UNIQUE
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS revoked_workers(
                worker TEXT PRIMARY KEY, revoked_at REAL NOT NULL
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS worker_presence(
                worker TEXT PRIMARY KEY, last_seen REAL NOT NULL,
                availability TEXT NOT NULL DEFAULT 'ready', kinds TEXT NOT NULL DEFAULT '[]'
            )""")

            presence_columns = {column["name"] for column in db.execute("PRAGMA table_info(worker_presence)")}
            if "availability" not in presence_columns:
                db.execute("ALTER TABLE worker_presence ADD COLUMN availability TEXT NOT NULL DEFAULT 'ready'")
            if "kinds" not in presence_columns:
                db.execute("ALTER TABLE worker_presence ADD COLUMN kinds TEXT NOT NULL DEFAULT '[]'")
            db.execute("""CREATE TABLE IF NOT EXISTS task_events(
                sequence INTEGER PRIMARY KEY, job TEXT NOT NULL, kind TEXT NOT NULL,
                worker TEXT NOT NULL, previous_worker TEXT, created REAL NOT NULL
            )""")
            db.execute("CREATE INDEX IF NOT EXISTS task_events_job ON task_events(job, sequence)")

    @staticmethod
    def event(db, job, kind, worker, previous_worker=None):
        db.execute("""INSERT INTO task_events(job,kind,worker,previous_worker,created)
                      VALUES(?,?,?,?,?)""", (job, kind, worker, previous_worker, time.time()))

    @staticmethod
    def digest(secret):
        return hashlib.sha256(secret.encode()).hexdigest()

    def create_pairing_code(self):
        code = secrets.token_urlsafe(24)
        with self.transaction() as db:
            now = self.read_time(db)
            db.execute("DELETE FROM pairing_codes WHERE expires<=?", (now,))
            db.execute("INSERT INTO pairing_codes VALUES(?,?)", (self.digest(code), now + 600))
        return code

    def pair_worker(self, code, name):
        with self.transaction() as db:
            digest = self.digest(code)
            if self.write_lock:
                db.execute(f"SELECT digest FROM pairing_codes WHERE digest=?{self.write_lock}", (digest,)).fetchone()
            deleted = db.execute("DELETE FROM pairing_codes WHERE digest=? AND expires>?",
                                 (digest, self.read_time(db))).rowcount
            if not deleted:
                return None
            worker, token = uuid4().hex, secrets.token_urlsafe(32)
            db.execute("INSERT INTO compute_workers(id,name,digest) VALUES(?,?,?)",
                       (worker, name, self.digest(token)))
        return {"id": worker, "name": name, "token": token}

    def authenticate_worker(self, token):
        with self.transaction(write=False) as db:
            row = db.execute("""SELECT id FROM compute_workers
                 WHERE digest=? AND id NOT IN (SELECT worker FROM revoked_workers)""",
                             (self.digest(token),)).fetchone()
        return row["id"] if row else None

    def revoke_worker(self, worker):
        with self.transaction() as db:
            if not db.execute("SELECT 1 FROM compute_workers WHERE id=?", (worker,)).fetchone():
                return False
            now = self.clock()
            if db.execute("INSERT OR IGNORE INTO revoked_workers VALUES(?,?)",
                          (worker, now)).rowcount:
                db.execute("""UPDATE jobs SET expires=?
                    WHERE worker=? AND state='running' AND expires>?""", (now, worker, now))
            return True

    def connect(self):
        db = sqlite3.connect(self.path)
        try:
            db.execute("PRAGMA busy_timeout=3000")
            db.execute("PRAGMA synchronous=NORMAL")
            db.row_factory = sqlite3.Row
            return db
        except BaseException:
            db.close()
            raise

    @contextmanager
    def transaction(self, *, write=True):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    def submit(self, kind, payload):
        job = uuid4().hex
        with self.transaction() as db:
            db.execute("INSERT INTO jobs(id,kind,input,state) VALUES(?,?,?,'queued')",
                       (job, kind, json.dumps(payload)))
        return job

    def submit_batch(self, tasks):
        with self.transaction() as db:
            return self.insert_batch(db, tasks)

    @staticmethod
    def insert_batch(db, tasks):
        batch = uuid4().hex
        db.execute("INSERT INTO batches(id) VALUES(?)", (batch,))
        for position, task in enumerate(tasks):
            job = uuid4().hex
            db.execute("INSERT INTO jobs(id,kind,input,state) VALUES(?,?,?,'queued')",
                       (job, task["kind"], json.dumps(task["input"])))
            db.execute("INSERT INTO batch_tasks VALUES(?,?,?,?)",
                       (batch, position, job, task["label"]))
        return batch

    def cancel_batch(self, batch):
        with self.transaction() as db:
            if not db.execute("SELECT 1 FROM batches WHERE id=?", (batch,)).fetchone():
                return None
            pending = db.execute(f"""SELECT j.id,j.worker
                FROM batch_tasks t JOIN jobs j ON j.id=t.job
                WHERE t.batch=? AND j.state IN ('queued','running')
                ORDER BY j.id{self.write_lock}""", (batch,)).fetchall()
            for task in pending:
                db.execute("""UPDATE jobs SET state='cancelled',lease=NULL,expires=NULL
                    WHERE id=?""", (task["id"],))
                self.event(db, task["id"], "cancelled", "Pool owner", task["worker"])
            return len(pending)

    def retry_failed(self, batch):
        with self.transaction() as db:
            if not db.execute(f"SELECT 1 FROM batches WHERE id=?{self.write_lock}", (batch,)).fetchone():
                return None
            previous = db.execute(
                "SELECT replacement FROM batch_retries WHERE original=?", (batch,)
            ).fetchone()
            if previous:
                return previous["replacement"]
            rows = db.execute("""SELECT j.kind,j.input,j.state,t.label
                FROM batch_tasks t JOIN jobs j ON j.id=t.job
                WHERE t.batch=? ORDER BY t.position""", (batch,)).fetchall()
            if any(row["state"] not in ("complete", "failed", "cancelled") for row in rows):
                raise ValueError("Wait for this batch to finish before retrying failed tasks.")
            tasks = [{"kind": r["kind"], "input": json.loads(r["input"]), "label": r["label"]}
                     for r in rows if r["state"] == "failed"]
            if not tasks:
                raise ValueError("This batch has no failed tasks to retry.")
            replacement = self.insert_batch(db, tasks)
            db.execute("INSERT INTO batch_retries VALUES(?,?)", (batch, replacement))
            return replacement

    def get_batch(self, batch):
        with self.transaction(write=False) as db:
            if not db.execute("SELECT 1 FROM batches WHERE id=?", (batch,)).fetchone():
                return None
            rows = db.execute("""SELECT jobs.id,kind,state,worker,attempts,expires,label,
                CASE WHEN state='failed' THEN result END AS result
                FROM batch_tasks JOIN jobs ON jobs.id=batch_tasks.job
                WHERE batch=? ORDER BY position""", (batch,)).fetchall()
            retry = db.execute("SELECT replacement FROM batch_retries WHERE original=?", (batch,)).fetchone()
            original = db.execute("SELECT original FROM batch_retries WHERE replacement=?", (batch,)).fetchone()
            events = db.execute("""SELECT e.sequence,e.kind,e.created,t.label,e.worker AS worker_id,
                 e.previous_worker AS previous_worker_id,
                 COALESCE(w.name,e.worker) AS worker,
                 COALESCE(prior.name,e.previous_worker) AS previous_worker
                 FROM batch_tasks t JOIN task_events e ON e.job=t.job
                 LEFT JOIN compute_workers w ON w.id=e.worker
                 LEFT JOIN compute_workers prior ON prior.id=e.previous_worker
                 WHERE t.batch=? ORDER BY e.sequence DESC LIMIT 120""", (batch,)).fetchall()
            now = self.read_time(db)
        counts = {"queued": 0, "running": 0, "complete": 0, "failed": 0, "cancelled": 0}
        tasks = []
        for row in rows:
            task = self.report(row, now)
            counts[task["state"]] += 1
            tasks.append(task)
        return {"id": batch, "counts": counts, "tasks": tasks,
                "events": [dict(event) for event in events],
                "retry_batch": retry["replacement"] if retry else None,
                "retry_of": original["original"] if original else None}

    def overview(self):
        with self.transaction(write=False) as db:
            now = self.read_time(db)
            counts = {"queued": 0, "running": 0, "complete": 0, "failed": 0, "cancelled": 0}
            for row in db.execute("""SELECT CASE WHEN state='running' AND expires<=?
                    THEN 'queued' ELSE state END AS bucket, COUNT(*) AS size
                    FROM jobs GROUP BY bucket""", (now,)):
                counts[row["bucket"]] = row["size"]
            workers = [dict(row) for row in db.execute(f"""SELECT w.id,w.name,
                CASE WHEN r.worker IS NOT NULL THEN 'revoked'
                     WHEN j.id IS NOT NULL THEN 'busy'
                     WHEN p.last_seen>? THEN p.availability ELSE 'offline' END AS state,
                j.id AS job,j.kind,COALESCE(p.kinds,'[]') AS kinds
                FROM compute_workers w LEFT JOIN worker_presence p ON p.worker=w.id
                LEFT JOIN revoked_workers r ON r.worker=w.id
                LEFT JOIN jobs j ON j.worker=w.id AND j.state='running' AND j.expires>?
                ORDER BY w.{self.insertion_order}""", (now - 8, now))]
            batches = [row["id"] for row in db.execute(
                f"SELECT id FROM batches ORDER BY {self.insertion_order} DESC LIMIT 16")]
        for worker in workers:
            worker["kinds"] = json.loads(worker["kinds"])
        return {"counts": counts, "workers": workers, "batches": batches}

    @staticmethod
    def claimable(db, kinds, now, *, include_payload=False):
        if not kinds:
            return None
        params = ",".join("?" for _ in kinds)
        if not include_payload:
            return db.execute(
                f"""SELECT 1 FROM jobs WHERE kind IN ({params})
                    AND state IN ('queued', 'running')
                    AND (state='queued' OR expires<=?) LIMIT 1""", (*kinds, now),
            ).fetchone()
        return db.execute(
            f"""SELECT id,kind,input,attempts,worker FROM jobs WHERE kind IN ({params})
                AND (state='queued' OR (state='running' AND expires<=?))
                ORDER BY rowid LIMIT 1""", (*kinds, now),
        ).fetchone()

    @staticmethod
    def presence_due(db, worker, availability, kinds_json, now):
        return not db.execute(
            """SELECT 1 FROM worker_presence
               WHERE worker=? AND last_seen>? AND availability=? AND kinds=?""",
            (worker, now - 3, availability, kinds_json),
        ).fetchone()

    @staticmethod
    def active_claim(db, worker, now):
        return db.execute(
            """SELECT id,kind,input,attempts,lease,expires FROM jobs
               WHERE worker=? AND state='running' AND expires>?""", (worker, now),
        ).fetchone()

    @staticmethod
    def claim_response(row, lease, attempt, expires, now, seconds):
        return {"id": row["id"], "kind": row["kind"], "input": json.loads(row["input"]),
                "lease": lease, "attempt": attempt, "lease_seconds": seconds,
                "remaining_seconds": max(0, expires - now), "protocol_version": 2}

    def claim(self, worker, kinds, seconds=20, *, availability="ready"):
        kinds_json = json.dumps(sorted(set(kinds)))
        with closing(self.connect()) as db:
            with db:
                db.execute("BEGIN")
                now = self.clock()
                active = self.active_claim(db, worker, now) if availability == "ready" and kinds else None
                if active is not None:
                    if active["kind"] not in kinds or db.execute(
                        "SELECT 1 FROM revoked_workers WHERE worker=?", (worker,),
                    ).fetchone():
                        return None
                    return self.claim_response(active, active["lease"], active["attempts"],
                                               active["expires"], now, seconds)
                candidate = availability == "ready" and self.claimable(db, kinds, now)
                if not candidate and not self.presence_due(db, worker, availability, kinds_json, now):
                    return None

            # Reuse the connection, but release the read snapshot before
            # acquiring the writer lock. Job eligibility can change meanwhile.
            with db:
                db.execute("BEGIN IMMEDIATE")
                now = self.clock()
                if db.execute("SELECT 1 FROM revoked_workers WHERE worker=?", (worker,)).fetchone():
                    return None
                if self.presence_due(db, worker, availability, kinds_json, now):
                    db.execute("""INSERT INTO worker_presence(worker,last_seen,availability,kinds)
                        VALUES(?,?,?,?) ON CONFLICT(worker) DO UPDATE SET
                        last_seen=excluded.last_seen,availability=excluded.availability,kinds=excluded.kinds""",
                               (worker, now, availability, kinds_json))
                if not candidate:
                    return None
                active = self.active_claim(db, worker, now)
                if active is not None:
                    if active["kind"] not in kinds:
                        return None
                    return self.claim_response(active, active["lease"], active["attempts"],
                                               active["expires"], now, seconds)
                row = self.claimable(db, kinds, now, include_payload=True)
                if row is None:
                    return None
                lease = uuid4().hex
                renew_until = now + 300
                expires = min(now + seconds, renew_until)
                db.execute("""UPDATE jobs SET state='running',worker=?,lease=?,expires=?,
                              renew_until=?,attempts=attempts+1 WHERE id=?""",
                           (worker, lease, expires, renew_until, row["id"]))
                self.event(db, row["id"], "reassigned" if row["attempts"] else "claimed",
                           worker, row["worker"])
                return self.claim_response(row, lease, row["attempts"] + 1, expires, now, seconds)

    def renew(self, job, worker, lease, seconds=20, *, attempt=None):
        with self.transaction() as db:
            now = self.clock()
            renewed = db.execute("""UPDATE jobs SET expires=MIN(MAX(expires, ?), renew_until)
                WHERE id=? AND worker=? AND lease=? AND (? IS NULL OR attempts=?)
                AND state='running' AND expires>? AND renew_until>?
                RETURNING expires""",
                (now + seconds, job, worker, lease, attempt, attempt, now, now)).fetchone()
            return None if renewed is None else renewed["expires"] - now

    def finish(self, job, worker, lease, result, *, failed=False, attempt=None):
        encoded = json.dumps(result, sort_keys=True)
        state = "failed" if failed else "complete"
        with self.transaction() as db:
            updated = db.execute("""UPDATE jobs SET state=?,result=?
                WHERE id=? AND worker=? AND lease=? AND (? IS NULL OR attempts=?)
                AND state='running' AND expires>?""",
                (state, encoded, job, worker, lease, attempt, attempt, self.clock())).rowcount
            if updated:
                self.event(db, job, state, worker)
                return True
            return db.execute("""SELECT 1 FROM jobs WHERE id=? AND worker=? AND lease=?
                AND (? IS NULL OR attempts=?) AND state=? AND result=?""",
                (job, worker, lease, attempt, attempt, state, encoded)).fetchone() is not None

    def get(self, job):
        with self.transaction(write=False) as db:
            row = db.execute("""SELECT id,kind,state,worker,attempts,result,expires
                                FROM jobs WHERE id=?""", (job,)).fetchone()
            return None if row is None else self.report(row, self.read_time(db))

    @staticmethod
    def report(row, now):
        report = dict(row)
        expires = report.pop("expires")
        if report["state"] == "running" and expires <= now:
            report.update(state="queued", worker=None)
        if report.get("result") is not None:
            report["result"] = json.loads(report["result"])
        return report
