"""Exercise interruption and wrong-answer handling without running a query."""
import csv
import json
from argparse import Namespace
from contextlib import chdir
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import run


class Comparison(unittest.TestCase):
    def test_rotation_and_resume(self):
        args = Namespace(proof=True, cursor=None)
        jobs = list(run.jobs(args))
        self.assertEqual(len(set(jobs)), 432)
        self.assertEqual([j[4] for j in jobs[:12:4]], [run.FIRST, run.CORE, run.OLD])
        with TemporaryDirectory() as tmp, chdir(tmp):
            Path("samples").mkdir()
            def record(job, digest):
                record = dict(answer=digest, stats=[(3, 1, 2)[job[-1]], 4, 5, 6, 7, ""])
                run.checkpoint(job).write_text(json.dumps(record))
            for job in jobs[:11]:
                record(job, "correct")
            run.report(args)
            self.assertEqual(len(Path("results.csv").read_text().splitlines()), 1)
            record(jobs[11], "different")
            self.assertEqual(run.report(args)[0][-1], [jobs[11][4]])
            record(jobs[11], "correct")
            self.assertFalse(run.report(args))
            with open("results.csv") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual([r["wall_ms"] for r in rows], ["2"] * 4)
            self.assertTrue(all(r["rows_handed_over"] == "" for r in rows))

    def test_full_matrix(self):
        for cursor, count in [(None, 4374), (Path("future"), 5346)]:
            jobs = list(run.jobs(Namespace(proof=False, cursor=cursor)))
            self.assertEqual(len(set(jobs)), count)
            enabled = {(h, f) for h, f, _, _, arm, _ in jobs if arm == "cursor"}
            self.assertEqual(enabled, {(h, f) for h in run.HOSTS for f in run.FORMATS} if cursor else set())
            for host, fmt, q, w, arm, rep in jobs:
                if w != 8:
                    self.assertIn(q, run.SHORT)
                if fmt == "Parquet":
                    self.assertNotIn(arm, (run.V1, run.V2))
                else:
                    self.assertNotIn("own reader", arm)


if __name__ == "__main__":
    unittest.main()
