"""Regression checks for workload identity and paired statistics."""

import unittest

from compare import CASES, parse, summarize


class Comparison(unittest.TestCase):
    def test_workload(self):
        header = "case,operations,elapsed_ns,ns_per_operation\n"
        rows = [f"{key},{n},{n},1\n" for key, n in CASES.items()]
        self.assertEqual(parse(header + "".join(rows)), CASES)
        for broken in (
            rows[:-1],
            rows[:-1] + rows[:1],
            [rows[0].replace(",100000,", ",1,", 1), *rows[1:]],
            [rows[0].replace(",100000,1\n", ",0,1\n"), *rows[1:]],
        ):
            with self.assertRaises(ValueError):
                parse(header + "".join(broken))

    def test_median_of_paired_ratios(self):
        def sample(ns):
            return {key: n * ns for key, n in CASES.items()}

        pairs = [(1, 2), (10, 20), (100, 100), (1000, 500)]
        rows = list(summarize([(sample(x), sample(y)) for x, y in pairs]))
        self.assertEqual(len(rows), len(CASES))
        for row in rows:
            self.assertEqual(row[1:5], [4, 55, 60, 50])
