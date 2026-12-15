"""Tests for accepting and rejecting the fault evidence."""
import unittest

from gate_checks import audit_gate


class GateTests(unittest.TestCase):
    def test_seed_81101_early_response_is_rejected(self):
        result = dict(control=False, variant="latency-jitter", arm="long", budget_at_gate_s=4)
        markers = [
            dict(event="start", request="claim", start=0, planned_s=4.52787298),
            dict(event="heal", start=0, end=4.53008092),
        ]
        original = dict(worker=0, endpoint="/claim", request="claim", start=0,
                        upstream=200, status=200, at=4.531, response_write_at=4.5302)
        self.assertEqual(audit_gate(result, markers, [original]), [])
        mutant = dict(original, response_write_at=.01)
        self.assertEqual(audit_gate(result, markers, [mutant]), ["response released before healing"])
        self.assertIn("no response-write timestamp",
                      audit_gate(result, markers, [dict(original, response_write_at=None)])[0])

    def test_leaked_retry_and_wrong_duration_are_missed_gates(self):
        result = dict(control=False, variant="held-pre-submit", arm="long", budget_at_gate_s=20)
        markers = [
            dict(event="start", request="original", start=1, planned_s=20.5),
            dict(event="heal", start=1, end=21.5),
        ]
        original = dict(worker=0, endpoint="/finish", request="original", start=1, upstream=409, at=21.5)
        retry = dict(worker=0, endpoint="/finish", request="retry", start=6, upstream=None)
        data = [original, retry]
        self.assertEqual(audit_gate(result, markers, data), [])
        # Disposable trace mutant reproduces the upstream success in seed 85401.
        self.assertIn("leaked", audit_gate(result, markers, [original, dict(retry, upstream=200)])[0])
        self.assertIn("duration class", audit_gate(dict(result, arm="short"), markers, data)[0])


if __name__ == "__main__":
    unittest.main()
