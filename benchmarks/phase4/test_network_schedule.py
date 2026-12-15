"""Schedule and checkpoint checks for the full campaign."""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from network_full import append, completed, schedule
from network_smoke import scenario


class ScheduleTests(unittest.TestCase):
    def test_every_scheduled_case_resolves_without_launching_processes(self):
        for number, ordinal, mode, lease, seed in schedule():
            with self.subTest(seed=seed, mode=mode, lease=lease):
                endpoint, variant = scenario(number, ordinal, expanded=True)
                self.assertIn(endpoint, ("/claim", "/renew", "/finish"))
                self.assertTrue(variant)
        self.assertEqual(scenario(4, 5, expanded=True), ("/finish", "held-pre-submit"))

    def test_stock_long_subset_and_checkpoint(self):
        stock = Counter(number for number, ordinal, _, lease, _ in schedule()
                        if lease == 20 and ordinal % 2)
        for number in (3, 4, 6):
            self.assertGreaterEqual(stock[number], 10)
        with TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertEqual(completed(root), set())
            append(root / "runs.jsonl", seed=85401, audit="concurrent", control=False)
            self.assertEqual(completed(root), {(85401, "concurrent", False)})


if __name__ == "__main__":
    unittest.main()
