"""Regression checks for the benchmark proxy, independent of product timing."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from http.client import RemoteDisconnected
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

from network_smoke import Fault, check_trickle, make_proxy, read_jsonl, rpc
from reply_matrix import start


class NetworkProxyTests(unittest.TestCase):
    def test_peer_progress_assertion_matches_audit_mode(self):
        delayed = [dict(worker=1, endpoint="/finish", status=200, at=2)]
        check_trickle("serialized", delayed, 0, 1)
        with self.assertRaisesRegex(AssertionError, "No peer finish"):
            check_trickle("concurrent", delayed, 0, 1)
        check_trickle("concurrent", [dict(delayed[0], at=.5)], 0, 1)

    def test_held_finish_blocks_all_retries_until_healed(self):
        holding = Event()
        release = Event()
        body = json.dumps({"id": "task", "lease": "lease", "attempt": 1}).encode()

        def hold_original(_):
            holding.set()
            if not release.wait(5):
                raise TimeoutError("test did not release the proxy")

        with TemporaryDirectory() as directory, ExitStack() as stack:
            out = Path(directory)
            fault = Fault(out, "/finish", "held-pre-submit", .4, False)
            proxy = make_proxy(fault, 1, 0, out / "unused.db")
            port = start(stack, proxy)
            upstream = stack.enter_context(patch("network_smoke.rpc", return_value=(200, b'{"accepted":true}')))
            stack.enter_context(patch("network_smoke.time.sleep", side_effect=hold_original))
            pool = stack.enter_context(ThreadPoolExecutor(max_workers=5))
            try:
                original = pool.submit(rpc, port, "/finish", "token", body)
                self.assertTrue(holding.wait(5))
                retries = [pool.submit(rpc, port, "/finish", "token", body) for _ in range(4)]
                for retry in retries:
                    with self.assertRaises(RemoteDisconnected):
                        retry.result(timeout=5)
                for route in ("/claim", "/renew"):
                    with self.assertRaises(RemoteDisconnected):
                        rpc(port, route, "token", body)
                upstream.assert_not_called()
            finally:
                release.set()
            self.assertEqual(original.result(timeout=5)[0], 200)
            self.assertTrue(fault.done.is_set())
            self.assertEqual(rpc(port, "/finish", "token", body)[0], 200)
            self.assertEqual(rpc(port, "/claim", "token", b"{}")[0], 200)
            self.assertEqual(upstream.call_count, 3)
            blocked = [event for event in read_jsonl(fault.events) if event["blocked_retry"]]
            self.assertEqual(len(blocked), len(retries) + 2)
            self.assertTrue(all(event["upstream"] is None for event in blocked))


if __name__ == "__main__":
    unittest.main()
