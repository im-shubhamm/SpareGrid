"""Optional transaction-ordered audit without an HTTP serialization lock."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from threading import local
import time


def _state(state, worker, lease, attempt, expires):
    return json.dumps(dict(state=state,worker=worker,lease=lease,attempt=attempt,expires=expires))


def enable(queue):
    """Install per-connection TEMP triggers on a fresh diagnostic queue."""
    context = local()
    connect = queue.connect
    with closing(connect()) as db, db:
        if db.execute("SELECT 1 FROM jobs LIMIT 1").fetchone():
            raise ValueError("Transaction history requires a fresh queue")
        db.execute("""CREATE TABLE transaction_history(
            seq INTEGER PRIMARY KEY, op TEXT NOT NULL, task TEXT,
            at REAL NOT NULL, old_state TEXT, new_state TEXT, request TEXT)""")

    def clock():
        value = time.time()
        context.at = value
        return value

    def trace(call):
        def traced(job, worker, lease, *args, **kwargs):
            context.identity = dict(task=job,worker=worker,lease=lease,attempt=kwargs.get("attempt"))
            try:
                return call(job,worker,lease,*args,**kwargs)
            finally:
                context.identity = None
        return traced

    def open_audited():
        db = connect()
        try:
            db.create_function("audit_state",5,_state)
            db.create_function("audit_time",0,lambda:getattr(context,"at",None) or time.time())
            db.create_function("audit_request",0,lambda:json.dumps(getattr(context,"identity",None)))
            db.executescript("""
                CREATE TEMP TRIGGER audit_insert AFTER INSERT ON main.jobs BEGIN
                    INSERT INTO transaction_history(op,task,at,new_state)
                    VALUES ('insert',NEW.id,audit_time(),
                            audit_state(NEW.state,NEW.worker,NEW.lease,NEW.attempts,NEW.expires));
                END;
                CREATE TEMP TRIGGER audit_update AFTER UPDATE ON main.jobs BEGIN
                    INSERT INTO transaction_history(op,task,at,old_state,new_state,request)
                    VALUES ('update',NEW.id,audit_time(),
                            audit_state(OLD.state,OLD.worker,OLD.lease,OLD.attempts,OLD.expires),
                            audit_state(NEW.state,NEW.worker,NEW.lease,NEW.attempts,NEW.expires),audit_request());
                END;
                CREATE TEMP TRIGGER audit_delete AFTER DELETE ON main.jobs BEGIN
                    INSERT INTO transaction_history(op,task,at,old_state)
                    VALUES ('delete',OLD.id,audit_time(),
                            audit_state(OLD.state,OLD.worker,OLD.lease,OLD.attempts,OLD.expires));
                END;
                CREATE TEMP TRIGGER audit_revoke AFTER INSERT ON main.revoked_workers BEGIN
                    INSERT INTO transaction_history(op,task,at)
                    VALUES ('revoke',NEW.worker,NEW.revoked_at);
                END;
                CREATE TEMP TRIGGER audit_terminal AFTER INSERT ON main.task_events
                WHEN NEW.kind IN ('complete','failed') BEGIN
                    INSERT INTO transaction_history(op,task,at,new_state)
                    VALUES ('terminal',NEW.job,audit_time(),json_object('state',NEW.kind,'worker',NEW.worker));
                END;
            """)
            return db
        except BaseException:
            db.close()
            raise

    queue.connect = open_audited
    queue.clock = clock
    queue.finish = trace(queue.finish)
    queue.renew = trace(queue.renew)


def export(database, destination):
    """Export committed effects and a final snapshot from one SQLite read."""
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("BEGIN")
        db.row_factory = sqlite3.Row
        rows = []
        for row in db.execute("SELECT * FROM transaction_history ORDER BY seq"):
            record = dict(row)
            for key in ("old_state","new_state","request"):
                if record[key] is not None:
                    record[key] = json.loads(record[key])
            rows.append(record)
        tasks = {row["id"]: json.loads(_state(row["state"],row["worker"],row["lease"],row["attempts"],row["expires"]))
                 for row in db.execute("SELECT id,state,worker,lease,attempts,expires FROM jobs")}
        final = dict(seq=len(rows)+1,op="snapshot",at=time.time(),tasks=tasks)
    Path(destination).write_text("".join(json.dumps(row,separators=(",",":"))+"\n"
                                         for row in [*rows,final]))
    return [*rows,final]
