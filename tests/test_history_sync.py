"""Verify the observed reply is a flush boundary."""
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from contextlib import contextmanager
import json
import os
from pathlib import Path
import tempfile
from threading import Event
import unittest
from unittest.mock import patch

import coordinator_history
from tests import test_coordinator
from tools.check_history import check, Violation


class HistorySyncTests(unittest.TestCase):
    setUp = test_coordinator.CoordinatorTests.setUp
    pair = test_coordinator.CoordinatorTests.pair
    submit = test_coordinator.CoordinatorTests.submit
    claim = test_coordinator.CoordinatorTests.claim

    def run(self, result=None):
        with tempfile.TemporaryDirectory() as directory:
            self.history = Path(directory) / "history.jsonl"
            with patch.dict(os.environ, {"SPAREGRID_HISTORY": str(self.history)}):
                return super().run(result)

    def test_original_seed_prefix_still_fails_closed(self):
        fixture = Path(__file__).with_name("fixtures") / "seed-73001-incomplete.jsonl"
        rows = [json.loads(line) for line in fixture.read_text().splitlines()]
        with self.assertRaisesRegex(Violation, "no final snapshot"):
            check(rows, require_terminal=True)

    def test_observed_responses_wait_for_delayed_append(self):
        worker = self.pair()
        batch = self.submit()
        job = self.claim(worker)
        token = {k: job[k] for k in ("id", "lease", "attempt", "protocol_version")}
        entered, release = Event(), Event()
        open_path = Path.open

        @contextmanager
        def delayed_open(path, mode="r", *args, **kwargs):
            if path == self.history and mode == "a":
                entered.set()
                if not release.wait(timeout=3):
                    raise RuntimeError("Test failed to release observer")
            with open_path(path, mode, *args, **kwargs) as stream:
                yield stream

        with ThreadPoolExecutor(max_workers=1) as executor:
            for op, path, body, credentials in (
                ("renew", "/renew", token, worker),
                ("finish", "/finish", dict(token, result="fixture"), worker),
                ("snapshot", "/pool", None, None),
            ):
                entered.clear()
                release.clear()
                with patch.object(coordinator_history.Path, "open", delayed_open):
                    client = executor.submit(self.request, path, body, credentials=credentials)
                    try:
                        self.assertTrue(entered.wait(timeout=2))
                        with self.assertRaises(TimeoutError):
                            client.result(timeout=.1)
                    finally:
                        release.set()
                    client.result(timeout=3)
                rows = [json.loads(line) for line in self.history.read_text().splitlines()]
                self.assertEqual(rows[-1]["op"], op)
        claim = next(row for row in rows if row["op"] == "claim")
        self.assertEqual((claim["request_protocol_version"], claim["protocol_version"]), (1, 2))
        self.assertEqual(check(rows, require_terminal=True), {"tasks": 1, "terminal": 1})
        self.assertEqual(self.request("/batches/" + batch)["tasks"][0]["state"], "complete")
