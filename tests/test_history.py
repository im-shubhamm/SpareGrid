"""Negative controls for the history checker."""
import unittest

from tools.check_history import check, Violation


class HistoryTests(unittest.TestCase):
    def histories(self):
        queued = dict(id="task",state="queued",worker=None,lease=None,attempts=0,
                      expires=None,terminal_events=0,finished_at=None)
        claim = dict(queued,state="running",worker="worker",lease="lease",attempts=2,expires=20)
        done = dict(claim,state="complete",terminal_events=1,finished_at=10)
        rows = [
            dict(op="start",at=0,tasks={}),
            dict(op="submit",at=1,decision="accepted",changes={"task":queued}),
            dict(op="claim",at=2,ended=2,task="task",worker="worker",lease="lease",attempt=2,
                 decision="accepted",changes={"task":claim}),
            dict(op="finish",at=10,ended=10,task="task",worker="worker",lease="lease",attempt=2,
                 decision="accepted",changes={"task":done}),
            dict(op="snapshot",at=11,decision="accepted",tasks={"task":done}),
        ]
        return rows,done

    def test_valid_history(self):
        rows,_ = self.histories()
        self.assertEqual(check(rows,require_terminal=True),{"tasks":1,"terminal":1})

    def test_double_accept(self):
        rows,done = self.histories()
        rows.insert(4,dict(rows[3],changes={"task":dict(done,terminal_events=2)}))
        with self.assertRaisesRegex(Violation,"double accepted terminal outcome"):
            check(rows)

    def test_finish_after_expiry(self):
        rows,done = self.histories()
        rows[3] = dict(rows[3],at=21,ended=21,changes={"task":dict(done,finished_at=21)})
        with self.assertRaisesRegex(Violation,"finish accepted after expiry"):
            check(rows)

    def test_decreasing_token(self):
        rows,_ = self.histories()
        earlier = rows[2]["changes"]["task"]
        rows[3] = dict(rows[2],at=21,ended=21,attempt=1,
                       changes={"task":dict(earlier,attempts=1,expires=40)})
        with self.assertRaisesRegex(Violation,"non-increasing attempt token"):
            check(rows)

    def test_lost_task(self):
        rows,_ = self.histories()
        rows[-1]["tasks"] = {}
        with self.assertRaisesRegex(Violation,"lost task"):
            check(rows)
