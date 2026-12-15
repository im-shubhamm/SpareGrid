"""Schedule and checkpoint checks for the full campaign."""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from network_full import append, completed, preflight, pilots, schedule
from network_smoke import scenario


class ScheduleTests(unittest.TestCase):
    def test_every_scheduled_case_resolves_without_launching_processes(self):
        for number, ordinal, mode, lease, seed in schedule():
            with self.subTest(seed=seed, mode=mode, lease=lease):
                endpoint, variant = scenario(number, ordinal, expanded=True)
                self.assertIn(endpoint, ("/claim", "/renew", "/finish"))
                self.assertTrue(variant)
        self.assertEqual(scenario(4, 5, expanded=True), ("/finish", "held-pre-submit"))

    def test_preflight_preserves_arms_and_rejects_a_short_cell(self):
        cases = list(schedule())
        number, _, mode, _, seed = cases[0]
        done = {(seed, mode, False), (seed, mode, True)}
        pending, _, _, shortages = preflight(cases, done)
        self.assertFalse(shortages)
        self.assertNotIn(seed, {case[-1] for case, _ in pending})
        self.assertTrue(preflight(cases[1:], set())[3])
        with self.assertRaisesRegex(ValueError, "duplicate"):
            preflight([*cases, cases[0]], set())
        sample = pilots(cases, pending, done)
        self.assertNotIn(seed, {case[-1] for case, _ in sample})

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
