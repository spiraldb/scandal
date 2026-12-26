import contextlib
import io
import unittest
import pairs


class Tests(unittest.TestCase):
    def test_matrix(self):
        keys = list(pairs.matrix())
        self.assertEqual(len(set(keys)), 780)
        self.assertIn(("du", "vortex", 32, "T22"), keys)
        self.assertIn(("df", "parquet", 1, "C0"), keys)
        self.assertIn(("df", "vortex", 8, "C42"), keys)

    def test_counts_before_time_and_resume(self):
        keys = list(pairs.matrix())[:2]
        self.assertRaises(ValueError, pairs.pending, keys, {}, "time")
        counts = {("count", k): {} for k in keys}
        counts["time", keys[0]] = {}
        self.assertEqual(pairs.pending(keys, counts, "time"), keys[1:])

    def test_confirm_only_outliers_once(self):
        keys = list(pairs.matrix())[:3]
        data = {("count", k): {} for k in keys}
        for k, cpu in zip(keys, (95, 94, 112)):
            data["time", k] = dict(present_cpu=100, candidate_cpu=cpu,
                                   present_wall=100, candidate_wall=100)
        data["confirm", keys[2]] = {}
        self.assertEqual(pairs.pending(keys, data, "confirm"), keys[1:2])

    def test_bad_counts(self):
        for field in ("held", "out", "rows", "recipes", "batches", "reads", "bytes"):
            row = dict(rows=4, held=0, out=0, recipes=1, batches=2, reads=1, bytes=4)
            row[field] = 1 if field in ("held", "out", "rows") else -1
            with self.subTest(field=field):
                self.assertRaises(ValueError, pairs.validate, row, 4)

    def test_report(self):
        self.assertEqual(pairs.summary([(10, 5), (20, 40), (10, 10)]),
                         (1, 40, 55, 1, 1))
        self.assertEqual(pairs.worst(list(range(15))), list(range(14, 4, -1)))

    def test_missing_counts_and_unknown_audit_never_pass(self):
        k = next(pairs.matrix())
        row = {field: "1" for field in pairs.FIELDS}
        data = {("time", k): row}
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertNotEqual(pairs.report([k], data), 0)
            data["count", k] = dict(row, candidate_held="")
            self.assertNotEqual(pairs.report([k], data), 0)

    def test_noise_rejected(self):
        self.assertFalse(pairs.outside(100, 105))
        self.assertTrue(pairs.outside(100, 94))
        self.assertTrue(pairs.outside(100, 106))


if __name__ == "__main__":
    unittest.main()
