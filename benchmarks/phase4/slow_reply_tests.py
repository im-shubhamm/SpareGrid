"""Proposed regressions. Run after applying the reviewed client patch."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
import hashlib
import json
import os
import subprocess
import sys
import unittest
from unittest.mock import patch
from threading import Event

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
import compute_api
from compute_queue import ComputeQueue
from tests import test_coordinator
import reply_matrix


class WireReplyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.output = Path(cls.enterClassContext(TemporaryDirectory()))
        claim, renew = ComputeQueue.claim, ComputeQueue.renew
        cls.enterClassContext(patch.object(
            ComputeQueue, "claim", lambda q,w,k,**kw: claim(q,w,k,reply_matrix.LEASE,**kw)))
        cls.enterClassContext(patch.object(
            ComputeQueue, "renew", lambda q,j,w,l,**kw: renew(q,j,w,l,reply_matrix.LEASE,**kw)))

    def one(self, endpoint, variant, seed, **kwargs):
        row = reply_matrix.run(Path(compute_api.__file__), self.output, endpoint, variant, seed, **kwargs)
        folder = self.output / f"{seed}-{endpoint}-{variant}"
        return row, json.loads((folder / "proxy.json").read_text()), (folder / "client.log").read_text()

    def test_transient_reply_matrix(self):
        cases = [(e, v) for e in ("claim", "renew", "finish") for v in reply_matrix.VARIANTS]
        with ThreadPoolExecutor(max_workers=3) as pool:
            futures = [pool.submit(self.one, e, v, 78000+i, until_complete=True) for i, (e, v) in enumerate(cases)]
            for (endpoint, variant), future in zip(cases, futures):
                with self.subTest(endpoint=endpoint, variant=variant):
                    row, trace, log = future.result()
                    self.assertTrue(row["worker_alive"])
                    self.assertNotIn("Exception in thread", log)
                    self.assertNotIn("Traceback", log)
                    self.assertEqual(row["terminal_events"], 1)
                    self.assertEqual(row["completed_computations"], 1)
                    self.assertEqual(row["jobs"][0]["attempt"], 1)
                    attempts = [entry for entry in trace if entry["path"] == "/" + endpoint]
                    failed = next(i for i, entry in enumerate(attempts) if entry["injected"])
                    first, retry = attempts[failed:failed+2]
                    self.assertFalse(retry["injected"])
                    self.assertGreaterEqual(retry["start"]-first["at"], 2 if endpoint == "claim" else .25)
                    self.assertLess(retry["at"]-first["at"], reply_matrix.LEASE)
                    if endpoint != "claim":
                        self.assertEqual(retry["request_identity"], first["request_identity"])

    def test_persistent_invalid_replies_back_off(self):
        endpoints = ("claim", "renew", "finish")
        with ThreadPoolExecutor(max_workers=3) as pool:
            cases = [pool.submit(self.one, endpoint, "empty", 78100+i, persistent=True)
                     for i, endpoint in enumerate(endpoints)]
        for endpoint, future in zip(endpoints, cases):
            with self.subTest(endpoint=endpoint):
                row, trace, log = future.result()
                self.assertTrue(row["worker_alive"])
                self.assertNotIn("Traceback", log)
                client = [json.loads(line.removeprefix("MATRIX_REQUEST "))
                          for line in log.splitlines() if line.startswith("MATRIX_REQUEST ")]
                calls = sorted((entry for entry in client if entry["path"] == "/" + endpoint),
                               key=lambda entry: entry["start"])
                self.assertGreater(len(calls), 1)
                min_gap = 2 if endpoint == "claim" else .25
                self.assertTrue(all(b["start"]-a["end"] >= min_gap for a,b in zip(calls, calls[1:])))
                if endpoint != "claim":
                    self.assertLessEqual(len(calls), 1 + int(reply_matrix.LEASE/.25))
                    claim = next(entry for entry in client if entry["path"] == "/claim")
                    deadline = claim["start"] + reply_matrix.LEASE
                    for call in calls if endpoint == "renew" else calls[1:]:
                        self.assertLess(call["start"], deadline)
                        self.assertLessEqual(call["timeout"], deadline - call["start"] + .02)
                self.assertLessEqual(row["terminal_events"], 1)
                if endpoint == "renew":
                    self.assertFalse(any(entry["path"] == "/finish" for entry in trace))

    def test_owner_submissions_report_uncertainty_without_retry(self):
        for offset, endpoint in enumerate(("submit", "submit-batch")):
            for i, variant in enumerate(reply_matrix.VARIANTS):
                with self.subTest(endpoint=endpoint, variant=variant):
                    row, _, log = self.one(endpoint, variant, 78200 + offset*20 + i)
                    self.assertEqual(row["exit"], 1)
                    self.assertEqual(row["target_requests"], 1)
                    self.assertEqual(len(row["jobs"]), 1)
                    self.assertIn("Submission outcome is unknown", log)
                    self.assertIn("Do not resubmit blindly", log)
                    self.assertNotIn("Traceback", log)

    def test_bad_pair_reply_never_publishes_credentials(self):
        row, _, log = self.one("pair", "missing", 78240)
        self.assertEqual(row["exit"], 1)
        self.assertEqual(row["target_requests"], 1)
        self.assertEqual(row["paired"], 1)
        self.assertFalse(row["credentials_written"])
        self.assertIn("The invite may already be consumed", log)
        self.assertIn("Get a new invite", log)

    def test_bad_download_reply_leaves_no_output(self):
        row, _, log = self.one("download", "wrong-type", 78241)
        self.assertEqual(row["exit"], 1)
        self.assertIsNone(row["download_bytes"])
        self.assertIn("Invalid reply shape", log)

    def test_unexpected_heartbeat_error_sets_abandon(self):
        abandoned = Event()
        with patch.object(compute_api, "keep_lease", side_effect=RuntimeError("unexpected")), \
             self.assertLogs("compute_api", level="ERROR") as logs:
            compute_api.heartbeat_guard({}, {}, {}, [0], Event(), abandoned)
        self.assertTrue(abandoned.is_set())
        self.assertIn("unexpected", "\n".join(logs.output))


class RealCoordinatorCLITests(unittest.TestCase):
    setUp = test_coordinator.CoordinatorTests.setUp
    pair = test_coordinator.CoordinatorTests.pair

    def test_legitimate_replies_end_to_end(self):
        with TemporaryDirectory() as directory:
            folder = Path(directory)
            credentials = folder / "worker.json"
            fixture = folder / "input.bin"
            fixture.write_bytes(b"real coordinator CLI regression")
            destination = folder / "checksum.txt"

            def cli(*args, invite=None):
                command = [sys.executable, str(ROOT / "compute_api.py"), *map(str, args)]
                env = dict(os.environ)
                if invite:
                    env["MATRIX_INVITE"] = invite
                    command[1:2] = ["-c", """import getpass, os, runpy, sys
getpass.getpass = lambda _: os.environ["MATRIX_INVITE"]
sys.argv[0] = "compute_api.py"
runpy.run_path("compute_api.py", run_name="__main__")"""]
                result = subprocess.run(command, env=env, cwd=ROOT, text=True,
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5)
                self.assertEqual(result.returncode, 0, result.stderr)
                return result.stdout.strip()

            invite = self.request("/pair/create", {})["code"]
            self.assertEqual(cli("pair", "test-device", "--credentials", credentials, invite=invite),
                             "Worker paired.")
            worker = json.loads(credentials.read_text())
            job = cli("submit", "checksum", fixture)
            self.assertEqual(json.loads(cli("status", job))["state"], "queued")
            claim = self.request("/claim", {"kinds": ["checksum"]}, credentials=worker)["job"]
            self.assertEqual(claim["id"], job)
            self.assertEqual(json.loads(cli("status", job))["state"], "running")
            digest = hashlib.sha256(fixture.read_bytes()).hexdigest()
            self.request("/finish", dict(id=job, lease=claim["lease"], result=digest), credentials=worker)
            self.assertEqual(json.loads(cli("status", job))["state"], "complete")
            cli("download", job, destination)
            self.assertEqual(destination.read_text(), digest + "\n")

            failing = cli("submit", "checksum", fixture)
            claim = self.request("/claim", {"kinds": ["checksum"]}, credentials=worker)["job"]
            self.assertEqual(claim["id"], failing)
            self.request("/finish", dict(id=failing, lease=claim["lease"], result="fixture failure",
                                         failed=True), credentials=worker)
            self.assertEqual(json.loads(cli("status", failing))["state"], "failed")
            batch = cli("submit-batch", "checksum", fixture)
            status = json.loads(cli("batch-status", batch))
            self.assertEqual(status["counts"]["queued"], 1)
            cancelled = status["tasks"][0]["id"]
            self.request("/batches/" + batch + "/cancel", {})
            self.assertEqual(json.loads(cli("status", cancelled))["state"], "cancelled")
            self.assertEqual(json.loads(cli("batch-status", batch))["counts"]["cancelled"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
