"""Verify worker finish retry against loopback HTTP and SQLite."""
import hashlib
from http.client import RemoteDisconnected
import socket
import time
import unittest
from unittest.mock import patch

import compute_api
from compute_queue import ComputeQueue
from protocol import Handler
from tests import test_coordinator


class FinishTransportTests(unittest.TestCase):
    setUp = test_coordinator.CoordinatorTests.setUp
    pair = test_coordinator.CoordinatorTests.pair
    submit = test_coordinator.CoordinatorTests.submit
    assert_stored_once = test_coordinator.CoordinatorTests.assert_stored_once

    def exercise_drop(self, after_commit):
        worker = self.pair()
        batch = self.submit()
        payloads, outcomes = [], []
        original_request, original_reply = self.request, Handler.reply
        original_post = Handler.handle_one_request

        def observe(path, body=None, **kwargs):
            if path != "/finish":
                return original_request(path, body, **kwargs)
            payloads.append(dict(body))
            try:
                result = original_request(path, body, **kwargs)
            except RemoteDisconnected:
                outcomes.append("connection dropped")
                raise
            outcomes.append(result)
            return result

        def close_connection(handler):
            handler.close_connection = True
            handler.connection.shutdown(socket.SHUT_RDWR)

        def post(handler):
            # Intercept only the first finish, after parsing the request line
            # and before entering the coordinator handler.
            if not after_commit and getattr(handler, "do_POST", None):
                do_post = handler.do_POST

                def drop_before_write():
                    if handler.path == "/finish" and len(payloads) == 1:
                        close_connection(handler)
                    else:
                        do_post()

                handler.do_POST = drop_before_write
            return original_post(handler)

        def reply(handler, body, status=200, kind="application/json", **kwargs):
            if after_commit and handler.path == "/finish" and len(payloads) == 1:
                self.assertEqual(status, 200)
                self.assertEqual(body, {"accepted": True})
                close_connection(handler)
                return
            return original_reply(handler, body, status, kind, **kwargs)

        with patch.object(compute_api, "request", observe), \
             patch.object(Handler, "handle_one_request", post), patch.object(Handler, "reply", reply):
            self.assertTrue(compute_api.work_once(worker, ["checksum"]))
        self.assertEqual(len(payloads), 2)
        self.assertEqual(payloads[0], payloads[1])
        self.assertEqual(outcomes, ["connection dropped", {"accepted": True}])
        digest = hashlib.sha256(b"regression fixture").hexdigest()
        self.assert_stored_once(batch, payloads[0], digest)

    def test_committed_finish_dropped_reply_is_replayed(self):
        self.exercise_drop(after_commit=True)

    def test_drop_before_commit_retries_and_stores_once(self):
        self.exercise_drop(after_commit=False)

    def test_transport_outage_exhausts_budget_and_returns_to_polling(self):
        worker = self.pair()
        batch = self.submit()
        original_claim = ComputeQueue.claim
        sends = []

        def request(path, body=None, **kwargs):
            if path == "/finish":
                sends.append((dict(body), kwargs["timeout"]))
                if len(sends) == 2:
                    time.sleep(kwargs["timeout"])
                    raise TimeoutError("transport unavailable through lease deadline")
                raise RemoteDisconnected()
            return self.request(path, body, **kwargs)

        with patch.object(ComputeQueue, "claim",
                          lambda q, w, k, **kw: original_claim(q, w, k, .65, **kw)), \
             patch.object(compute_api, "request", request):
            self.assertTrue(compute_api.work_once(worker, ["checksum"]))
        self.assertEqual(len(sends), 2)
        self.assertTrue(all(payload == sends[0][0] for payload, _ in sends))
        self.assertTrue(all(0 < timeout <= .65 for _, timeout in sends[1:]))
        self.assertTrue(self.claim_next(worker))
        events = self.request("/batches/" + batch)["events"]
        self.assertFalse(any(event["kind"] == "complete" for event in events))

    def claim_next(self, worker):
        return self.request("/claim", {"kinds": ["checksum"]}, credentials=worker)["job"]
