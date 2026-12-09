"""HTTP regression tests against an isolated coordinator and real SQLite."""
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.server import ThreadingHTTPServer
import os
from pathlib import Path
import secrets
import sqlite3
from tempfile import TemporaryDirectory
from threading import Barrier, Thread
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import compute_api
from compute_queue import ComputeQueue


class CoordinatorTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(TemporaryDirectory())
        self.database = Path(directory) / "queue.db"
        self.enterContext(patch.dict(os.environ, {
            "SPAREGRID_DB": str(self.database),
            "SPAREGRID_OWNER_TOKEN": secrets.token_urlsafe(32),
            "SPAREGRID_OWNER_TOKEN_SHA256": "",
        }))
        with patch.object(compute_api, "serve") as serve:
            compute_api.coordinator()
        server = ThreadingHTTPServer(("127.0.0.1", 0), serve.call_args.args[0])
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        self.addCleanup(lambda: (server.shutdown(), thread.join(), server.server_close()))
        self.url = f"http://127.0.0.1:{server.server_port}"
        self.enterContext(patch.dict(os.environ, {"SPAREGRID_URL": self.url}))
        self.request = compute_api.request

    def pair(self, name="worker"):
        code = self.request("/pair/create", {})["code"]
        return dict(self.request("/pair/redeem", {"name": name, "code": code},
                                 anonymous=True), url=self.url)

    def submit(self):
        return self.request("/batches", {"tasks": [{
            "kind": "checksum", "label": "fixture",
            "input": base64.b64encode(b"regression fixture").decode(),
        }]})["id"]

    def claim(self, worker, availability="ready"):
        return self.request("/claim", {"kinds": ["checksum"], "availability": availability},
                            credentials=worker)["job"]

    def completion(self, job, result="checksum"):
        return {"id": job["id"], "lease": job["lease"], "result": result}

    def expire(self, job):
        # Move only the persisted lease deadline into the past. The production
        # claim and finish paths still consult the coordinator's actual clock.
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("UPDATE jobs SET expires=0 WHERE id=?", (job["id"],))

    def assert_stored_once(self, batch, job, result):
        self.assertEqual(self.request("/jobs/" + job["id"])["result"], result)
        events = self.request("/batches/" + batch)["events"]
        self.assertEqual(sum(event["kind"] == "complete" for event in events), 1)

    def test_expired_lease_is_reclaimed(self):
        first, second = self.pair(), self.pair()
        self.submit()
        old = self.claim(first)
        self.assertIsNone(self.claim(second))
        self.expire(old)
        new = self.claim(second)
        self.assertEqual((new["id"], new["attempt"]), (old["id"], 2))
        self.assertNotEqual(new["lease"], old["lease"])

    def test_stale_completion_returns_409(self):
        first, second = self.pair(), self.pair()
        batch = self.submit()
        old = self.claim(first)
        self.expire(old)
        new = self.claim(second)
        self.request("/finish", self.completion(new), credentials=second)
        with self.assertRaises(HTTPError) as error:
            self.request("/finish", self.completion(old, "stale"), credentials=first)
        self.assertEqual(error.exception.code, 409)
        self.assert_stored_once(batch, new, "checksum")

    def test_eight_concurrent_claimers_accept_one_result(self):
        workers = [self.pair(str(index)) for index in range(8)]
        batch = self.submit()
        barrier = Barrier(len(workers))

        def compete(worker):
            barrier.wait(timeout=5)
            job = self.claim(worker)
            if job:
                self.assertTrue(self.request("/finish", self.completion(job),
                                             credentials=worker)["accepted"])
            return job

        with ThreadPoolExecutor(max_workers=len(workers)) as executor:
            results = list(executor.map(compete, workers))
        winners = [job for job in results if job]
        self.assertEqual(len(winners), 1)
        self.assertEqual(winners[0]["attempt"], 1)
        self.assert_stored_once(batch, winners[0], "checksum")

    def test_pause_blocks_new_claim_and_updates_presence(self):
        worker = self.pair()
        self.submit()
        marker = self.database.with_suffix(".paused")
        marker.touch()
        self.assertIsNone(self.claim(worker, compute_api.worker_availability(marker, None)))
        self.assertEqual(self.request("/pool")["workers"][0]["state"], "paused")
        marker.unlink()
        self.assertIsNotNone(self.claim(worker, compute_api.worker_availability(marker, None)))

    def test_revoke_requeues_held_lease_and_rejects_worker(self):
        first, second = self.pair(), self.pair()
        self.submit()
        old = self.claim(first)
        self.request("/workers/" + first["id"] + "/revoke", {})
        self.assertEqual(self.request("/jobs/" + old["id"])["state"], "queued")
        for action in (lambda: self.claim(first),
                       lambda: self.request("/finish", self.completion(old), credentials=first)):
            with self.assertRaises(HTTPError) as error:
                action()
            self.assertEqual(error.exception.code, 401)
        new = self.claim(second)
        self.assertEqual((new["id"], new["attempt"]), (old["id"], 2))

    def test_revocation_between_authentication_and_assignment(self):
        worker = self.pair()
        self.submit()
        authenticate = ComputeQueue.authenticate_worker

        def revoke_after_authentication(queue, token):
            worker_id = authenticate(queue, token)
            if worker_id == worker["id"]:
                queue.revoke_worker(worker_id)
            return worker_id

        with patch.object(ComputeQueue, "authenticate_worker", revoke_after_authentication):
            self.assertIsNone(self.claim(worker))

    def test_expired_finish_without_new_attempt_returns_409(self):
        worker = self.pair()
        self.submit()
        job = self.claim(worker)
        self.expire(job)
        with self.assertRaises(HTTPError) as error:
            self.request("/finish", self.completion(job), credentials=worker)
        self.assertEqual(error.exception.code, 409)

    def test_identical_finish_retry_is_idempotent(self):
        worker = self.pair()
        batch = self.submit()
        job = self.claim(worker)
        for _ in range(2):
            self.assertTrue(self.request("/finish", self.completion(job),
                                         credentials=worker)["accepted"])
        self.assert_stored_once(batch, job, "checksum")

    def test_locked_finish_returns_503_then_accepts_retry_once(self):
        worker = self.pair()
        batch = self.submit()
        job = self.claim(worker)
        body = self.completion(job)
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            with self.assertRaises(HTTPError) as error:
                self.request("/finish", body, credentials=worker)
            self.assertEqual(error.exception.code, 503)
            self.assertEqual(error.exception.headers["Retry-After"], "1")
        self.assertTrue(self.request("/finish", body, credentials=worker)["accepted"])
        self.assert_stored_once(batch, job, "checksum")
