"""Compare rewritten plans with the native reader, including fallback boundaries."""

import random
import tempfile
import unittest
from pathlib import Path

import polars as pl
import scandal
from polars import col
from polars.testing import assert_frame_equal
from scandal._optimizer import Unsupported, _rewrite


class Pushdown(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        path = Path(tmp.name) / "data.parquet"
        rng = random.Random(237)

        def sample(*values):
            return [rng.choice(values) for _ in range(511)]

        frame = pl.DataFrame({
            "id": range(511),
            "k": sample(None, 0, 1, 2, 2, 3),
            "f": sample(None, -0.0, 0.0, float("nan"), -float("nan"), -1.2, float("inf")),
            "s": sample("", None, "red", "blue"),
        })
        frame.write_parquet(path, row_group_size=23)
        cls.native = pl.scan_parquet(path)
        cls.ours = scandal.scan_parquet(path)

    def compare(self, plan, *, pushed=True, ordered=True):
        query = plan(self.ours)
        if pushed:
            _rewrite(query._ldf.visit())
        else:
            with self.assertRaises(Unsupported):
                _rewrite(query._ldf.visit())
        for engine in ("streaming", "in-memory"):
            assert_frame_equal(
                scandal.collect(query, engine=engine),
                plan(self.native).collect(engine=engine),
                check_exact=True, check_row_order=ordered,
            )

    def test_top(self):
        for desc in (False, True):
            for last in (False, True):
                self.compare(lambda q: q.filter(col("k") >= 1).sort(
                    "f", "id", descending=[desc, True], nulls_last=[last, False]
                ).slice(9, 37))
                self.compare(lambda q: q.sort(
                    "f", descending=desc, nulls_last=last, maintain_order=True
                ).head(165))
        self.compare(lambda q: q.filter(col("k") > 4).sort("s").head(7))
        self.compare(lambda q: q.sort("k", "id").head(23).select("s", "id"))

    def test_top_fallback(self):
        self.compare(lambda q: q.head(30).sort("id", descending=True).head(7), pushed=False)
        self.compare(lambda q: q.sort(col("id") % 17, "id").head(9), pushed=False)
        self.compare(lambda q: q.filter(col("s").str.contains("d$")).sort("id").head(8),
                     pushed=False)
