"""Exercise versioned leases, recovery, and the stock worker heartbeat."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import time
from threading import Event
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import compute_api
from compute_queue import ComputeQueue
from tests import test_coordinator


class RenewalTests(unittest.TestCase):
    setUp = test_coordinator.CoordinatorTests.setUp
    pair = test_coordinator.CoordinatorTests.pair
    submit = test_coordinator.CoordinatorTests.submit
    claim = test_coordinator.CoordinatorTests.claim
    expire = test_coordinator.CoordinatorTests.expire
    assert_stored_once = test_coordinator.CoordinatorTests.assert_stored_once

    @staticmethod
    def identity(job):
        return {key: job[key] for key in ("id", "lease", "attempt", "protocol_version")}

    def reject(self, path, body, worker, status):
        with self.assertRaises(HTTPError) as error:
            self.request(path, body, credentials=worker)
        self.assertEqual(error.exception.code, status)

    def short_leases(self):
        claim, renew = ComputeQueue.claim, ComputeQueue.renew
        self.enterContext(patch.object(ComputeQueue, "claim", lambda q,w,k,**kw: claim(q,w,k,1.2,**kw)))
        self.enterContext(patch.object(ComputeQueue, "renew", lambda q,j,w,l,**kw: renew(q,j,w,l,1.2,**kw)))

    def test_lost_claim_response_can_be_replayed(self):
        worker = self.pair()
        batch = self.submit()
        first = self.claim(worker)
        replay = self.claim(worker)
        self.assertEqual(self.identity(first), self.identity(replay))
        self.assertLessEqual(replay["remaining_seconds"], first["remaining_seconds"])
        self.assertEqual(len(self.request("/batches/" + batch)["events"]), 1)

    def test_attempt_token_fences_renew_and_finish(self):
        first, second = self.pair(), self.pair()
        batch = self.submit()
        with ThreadPoolExecutor(max_workers=2) as executor:
            initial = list(executor.map(self.claim, (first,second)))
        self.assertEqual(sum(job is not None for job in initial), 1)
        index = 0 if initial[0] else 1
        old = initial[index]
        original = (first,second)[index]
        successor = (second,first)[index]
        self.expire(old)
        self.reject("/finish", dict(self.identity(old),result="expired"), original, 409)
        new = self.claim(successor)
        self.assertEqual(new["attempt"], old["attempt"]+1)
        wrong = dict(self.identity(new),attempt=old["attempt"])
        self.reject("/renew",wrong,successor,409)
        self.reject("/finish",dict(wrong,result="wrong attempt"),successor,409)
        missing = self.identity(new)
        del missing["attempt"]
        self.reject("/renew",missing,successor,400)
        self.reject("/finish",dict(self.identity(old),result="stale"),original,409)
        completion = dict(self.identity(new),result="success")
        for _ in range(2):
            self.assertTrue(self.request("/finish",completion,credentials=successor)["accepted"])
        self.assert_stored_once(batch,new,"success")

    def test_long_task_renews_and_retries_transport_failure(self):
        self.short_leases()
        worker = self.pair()
        batch = self.submit()
        renewals = []
        def send(path,*args,**kwargs):
            if path == "/renew":
                renewals.append(path)
                if len(renewals)==1:
                    raise TimeoutError("injected transport failure")
            return self.request(path,*args,**kwargs)
        def slow_execute(kind,data):
            time.sleep(2.1)
            return hashlib.sha256(data).hexdigest()
        with patch.object(compute_api,"execute",slow_execute), patch.object(compute_api,"request",send):
            self.assertTrue(compute_api.work_once(worker,["checksum"]))
        self.assertGreaterEqual(len(renewals),2)
        job = self.request("/batches/"+batch)["tasks"][0]
        self.assert_stored_once(batch,job,hashlib.sha256(b"regression fixture").hexdigest())

    def test_renewal_conflict_abandons_without_finishing(self):
        self.short_leases()
        worker = self.pair()
        batch = self.submit()
        rejected = Event()
        paths = []

        def send(path, *args, **kwargs):
            paths.append(path)
            if path == "/renew":
                rejected.set()
                raise HTTPError(self.url + path, 409, "injected stale lease", {}, None)
            return self.request(path, *args, **kwargs)

        def execute(kind, data):
            self.assertTrue(rejected.wait(timeout=3))
            return hashlib.sha256(data).hexdigest()

        with patch.object(compute_api, "request", send), patch.object(compute_api, "execute", execute):
            self.assertTrue(compute_api.work_once(worker, ["checksum"]))
        self.assertEqual(paths, ["/claim", "/renew"])
        self.assertEqual(self.request("/batches/" + batch)["tasks"][0]["state"], "running")

    def test_renew_cannot_pass_runtime_cap(self):
        worker = self.pair()
        self.submit()
        held = self.claim(worker)
        cap = time.time()+5
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("UPDATE jobs SET renew_until=? WHERE id=?", (cap,held["id"]))
        self.assertTrue(self.request("/renew",self.identity(held),credentials=worker)["accepted"])
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute("SELECT expires FROM jobs WHERE id=?",(held["id"],)).fetchone()[0],cap)

    @unittest.skipUnless(hasattr(signal,"SIGSTOP"),"Requires POSIX process signals")
    def test_stopped_worker_abandons_after_lease_expires(self):
        self.short_leases()
        zombie, successor = self.pair(), self.pair()
        batch = self.submit()
        marker = self.database.parent/"computing"
        release = marker.with_suffix(".release")
        log = marker.with_suffix(".log")
        script = """
import hashlib,json,os,sys,time
from pathlib import Path
from urllib.error import HTTPError
import compute_api
marker=Path(sys.argv[1])
request=compute_api.request
def observe(path,*args,**kwargs):
    try:
        return request(path,*args,**kwargs)
    except HTTPError as error:
        marker.with_suffix(".log").write_text(f"{path} {error.code}")
        raise
def execute(kind,data):
    marker.touch()
    while not marker.with_suffix(".release").exists():
        time.sleep(.01)
    return hashlib.sha256(data).hexdigest()
compute_api.request=observe
compute_api.execute=execute
assert compute_api.work_once(json.loads(os.environ["WORKER_FIXTURE"]), ["checksum"])
"""
        child = subprocess.Popen([sys.executable,"-c",script,str(marker)],
                                 env=dict(os.environ,WORKER_FIXTURE=json.dumps(zombie)))
        def wait_for(path):
            until = time.monotonic()+5
            while not path.exists() and time.monotonic()<until:
                time.sleep(.01)
            self.assertTrue(path.exists(),str(path))
        try:
            wait_for(marker)
            os.kill(child.pid,signal.SIGSTOP)
            _, status = os.waitpid(child.pid,os.WUNTRACED)
            self.assertTrue(os.WIFSTOPPED(status))
            held = self.claim(zombie)
            time.sleep(1.3)
            new = self.claim(successor)
            self.assertEqual(new["attempt"], held["attempt"]+1)
            self.request("/finish",dict(self.identity(new),result="winner"),credentials=successor)
            self.reject("/renew",self.identity(held),zombie,409)
            self.reject("/finish",dict(self.identity(held),result="zombie"),zombie,409)
            os.kill(child.pid,signal.SIGCONT)
            # The resumed worker may conservatively detect its elapsed local
            # deadline before sending a renewal. Either way it cannot publish.
            time.sleep(.5)
            release.touch()
            self.assertEqual(child.wait(timeout=5),0)
            self.assertFalse(log.exists() and log.read_text().startswith("/finish"))
            self.assert_stored_once(batch,new,"winner")
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
