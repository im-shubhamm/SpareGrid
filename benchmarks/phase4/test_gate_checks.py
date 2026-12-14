"""Tests for accepting and rejecting the fault evidence."""
import unittest

from gate_checks import audit_gate


class GateTests(unittest.TestCase):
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
