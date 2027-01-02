"""Compare rewritten plans with the native reader, including fallback boundaries."""

import random
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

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
            "i": pl.Series(sample(2**31 - 1, 99, None), dtype=pl.Int32),
            "u": pl.Series(sample(2**64 - 1, 1, None), dtype=pl.UInt64),
            "t": pl.Series(sample(255, 1, None), dtype=pl.UInt8),
            "items": sample(None, [], [2, None, 1], [0], [None]),
        })
        frame.write_parquet(path, row_group_size=23)
        cls.native = pl.scan_parquet(path)
        cls.ours = scandal.scan_parquet(path)
        cls.path = path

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

    def test_group_top(self):
        self.compare(lambda q: q.group_by("k", "s").len().sort("k", "s").head(10))
        for last in (False, True):
            self.compare(lambda q: q.filter(col("id") > 10).group_by("k", "s").agg(
                pl.len(), col("id").sum()
            ).sort("k", "len", "s", descending=[True, False, True], nulls_last=last).slice(2, 4))

    def test_ordinary_group_top(self):
        def plan(frame):
            return frame.group_by("k", "s").len().sort("k", "s").slice(1, 3)

        prepare = scandal._optimizer._prepare
        with patch.object(scandal._optimizer, "_prepare", wraps=prepare) as requests:
            assert_frame_equal(plan(self.ours).collect(), plan(self.native).collect())
        grouped = requests.call_args.args[2]["Aggregate"]["wanted"]["Top"]
        self.assertEqual((grouped["offset"], grouped["limit"]), (1, 3))
        self.assertEqual([key[0]["Column"] for key in grouped["keys"]], ["k", "s"])

    def test_ordinary_top(self):
        def plan(frame):
            return frame.filter(col("k") > 0).sort(
                "f", nulls_last=True, maintain_order=True
            ).slice(5, 53).select("id", "f")

        query = plan(self.ours)
        expected = plan(self.native).collect()
        batches = scandal._optimizer._batches
        with patch.object(scandal._optimizer, "_batches", wraps=batches) as pushed:
            for kwargs in ({}, {"engine": "streaming"}, {"engine": "in-memory"}):
                assert_frame_equal(query.collect(**kwargs), expected, check_exact=True)
                pushed.assert_called_once()
                pushed.reset_mock()
            assert_frame_equal(query.as_polars().collect(), expected, check_exact=True)
            pushed.assert_not_called()

    def test_schema_callback_runs_once(self):
        calls = []

        def resolve(frame, schema):
            calls.append(schema)
            return frame.select(pl.lit(len(calls)).alias("value"))

        query = self.ours.pipe_with_schema(resolve).sort("value").head(1)
        self.assertEqual(query.collect().item(), 1)
        self.assertEqual(len(calls), 1)

    def test_top_fallback(self):
        self.compare(lambda q: q.head(30).sort("id", descending=True).head(7), pushed=False)
        self.compare(lambda q: q.sort(col("id") % 17, "id").head(9), pushed=False)
        self.compare(lambda q: q.filter(col("s").str.contains("d$")).sort("id").head(8),
                     pushed=True)
        self.compare(lambda q: q.filter(col("s").str.len_bytes() > 2).sort("id").head(8),
                     pushed=False)

    def test_partial_aggregates(self):
        aggs = [
            pl.len().alias("rows"),
            col("f").count().alias("valid"),
            col("i").sum(), col("u").sum(), col("t").sum(),
            col("f").min().alias("lo"), col("f").max().alias("hi"),
            col("s").min(), col("id").max(),
        ]
        self.compare(lambda q: q.select(pl.len()))
        for pred in (col("id") > 0, col("id") < 0, col("f").is_nan(), col("f").is_null()):
            self.compare(lambda q: q.filter(pred).select(aggs))
            self.compare(lambda q: q.filter(pred).group_by("k").agg(aggs).sort("k"))
        self.compare(lambda q: q.group_by("s", "f").agg(col("i").sum()), ordered=False)
        self.compare(lambda q: q.group_by("s", maintain_order=True).len(), pushed=False)
        self.compare(lambda q: q.select(col("f").sum()), pushed=True)
        self.compare(lambda q: q.select(col("f").mean()), pushed=True)
        self.compare(lambda q: q.select(col("i").mean()), pushed=True)
        self.compare(lambda q: q.select(col("k").n_unique()), pushed=True)
        self.compare(lambda q: q.select("s").unique().sort("s"), pushed=True)
        self.compare(lambda q: q.select(col("f").median()), pushed=False)

    def test_conditional_aggregates(self):
        test = col("k") > 1
        selected = col("i").filter(test)
        aggs = [
            selected.len().alias("rows"),
            selected.count().alias("valid"),
            selected.sum().alias("total"),
            pl.when(test).then(col("u")).otherwise(0).sum().alias("amount"),
            pl.when(test).then(1).otherwise(0).sum().alias("matches"),
            pl.when(test).then(col("f")).min().alias("lo"),
            pl.when(test).then(col("s")).count().alias("labels"),
        ]
        self.compare(lambda q: q.select(aggs))
        self.compare(lambda q: q.filter(col("id") < 0).select(aggs))
        self.compare(lambda q: q.group_by("k").agg(aggs).sort("k"))
        self.compare(lambda q: q.select(pl.when(test).then(col("i")).otherwise(0).count()),
                     pushed=False)

    def test_semi_join(self):
        for equal in (False, True):
            for name, values in [
                ("k", [1, 1, None]), ("s", ["red", "blue", None]),
                ("f", [-0.0, float("nan"), None]), ("k", []),
            ]:
                build = pl.DataFrame({"other": values}, schema={"other": self.native.collect_schema()[name]})
                self.compare(lambda q: q.join(
                    build.lazy(), left_on=name, right_on="other", how="semi",
                    nulls_equal=equal, maintain_order="left",
                ))
        self.compare(lambda q: q.join(
            scandal.scan_parquet(self.path).filter(col("id") < 5).select("k"), on="k", how="semi", maintain_order="left"
        ))

    def test_align_with_native(self):
        scans = pl.align_frames(self.ours.as_polars(), self.native, on="id")
        assert_frame_equal(*pl.collect_all(scans))

    def test_semi_through_inner(self):
        path = self.path.with_name("other.parquet")
        pl.DataFrame({"x": [0, 1, 1, None], "value": [2, 0, 1, None]}).write_parquet(path)
        keys = pl.DataFrame({"match": [None, 1, 1]}).lazy()

        def plan(read, key, **options):
            joined = read(self.path).join(read(path), left_on="k", right_on="x", **options)
            return joined.join(keys, left_on=key, right_on="match", how="semi", nulls_equal=True)

        for key in ("id", "value", "k"):
            for engine in ("streaming", "in-memory"):
                actual = plan(scandal.scan_parquet, key)
                expected = plan(pl.scan_parquet, key)
                assert_frame_equal(actual.collect(engine=engine), expected.collect(engine=engine),
                                   check_row_order=False)
        # Filtering x first would hide a duplicate and suppress validation.
        with self.assertRaises(pl.exceptions.ComputeError):
            plan(scandal.scan_parquet, "value", validate="m:1").collect()

    def test_slice(self):
        self.compare(lambda q: q.filter(col("k") == 1).head(32))
        self.compare(lambda q: q.filter(col("k") > 0).slice(20, 67))
        self.compare(lambda q: q.slice(504, 20).select("f", "k"))
        self.compare(lambda q: q.slice(-10, 5))
        self.compare(lambda q: q.filter(col("k") == 1).slice(-10, 5), pushed=False)

    def test_project(self):
        self.compare(lambda q: q.select(
            "id", (col("i") + 1).alias("overflow"), (col("f") * 2.5).alias("twice"),
            col("s").is_null().alias("missing"), (col("k") > 1).alias("test"),
        ))
        self.compare(lambda q: q.with_columns((col("k") - col("id")).alias("k")))
        self.compare(lambda q: q.select((col("i") * 3).sum()))
        self.compare(lambda q: q.select(pl.lit(4)), pushed=False)

    def test_explode(self):
        for empty in (False, True):
            for nulls in (False, True):
                self.compare(lambda q: q.select("id", "items", "s").explode(
                    "items", empty_as_null=empty, keep_nulls=nulls
                ), pushed=not (empty and not nulls))

    def test_gather(self):
        self.compare(lambda q: q.gather([52, 1, -1, 52, 46]))
        self.compare(lambda q: q.select("s", "id").gather(12))
        self.compare(lambda q: q.select(col("s").gather([5, 0, 5]).alias("picked")))
        self.compare(lambda q: q.gather([1, 999], null_on_oob=True), pushed=False)
        self.compare(lambda q: q.filter(col("id") > 100).gather([1, 0]), pushed=False)

    def test_nested_and_scalar_fallback(self):
        self.compare(lambda q: q.select(pl.lit(2).sum(), pl.len()), pushed=False)
        self.compare(lambda q: q.group_by("k").agg(
            pl.lit(1).sum().alias("one"), pl.len()
        ).sort("k"), pushed=False)
        # An unsupported parent must see the exact schema and order of its child.
        self.compare(lambda q: q.sort("id").head(5).select(col("s").str.to_uppercase()),
                     pushed=False)
        self.compare(lambda q: q.group_by("k").agg(col("id").sum()).filter(
            col("id") > 20
        ).sort("k"), pushed=False)
        duplicate = self.ours.join(pl.LazyFrame({"k": [1]}), on="k", validate="1:m")
        with self.assertRaises(pl.exceptions.ComputeError):
            scandal.collect(duplicate, engine="in-memory")

    def test_computed_keys(self):
        self.compare(lambda q: q.sort(col("i") + 1, "id").head(15))
        self.compare(lambda q: q.group_by((col("k") * 3).alias("triple")).agg(
            pl.len(), col("i").sum()
        ).sort("triple"))

    def test_empty_file(self):
        path = self.path.with_name("empty.parquet")
        pl.DataFrame(schema=self.native.collect_schema()).write_parquet(path)
        source = scandal.scan_parquet(path)
        for plan in (
            lambda q: q.sort("f", "id").head(12),
            lambda q: q.select(pl.len(), col("t").sum(), col("f").min()),
            lambda q: q.group_by("s").agg(col("i").sum(), pl.len()),
            lambda q: q.select((col("id") + 1).alias("x")),
            lambda q: q.explode("items"),
            lambda q: q.slice(4, 9),
            lambda q: q.join(pl.LazyFrame({"id": [0]}), on="id", how="semi"),
        ):
            for engine in ("streaming", "in-memory"):
                assert_frame_equal(
                    scandal.collect(plan(source), engine=engine),
                    plan(pl.scan_parquet(path)).collect(engine=engine),
                )

    def test_affinity(self):
        plan = self.ours.sort("id", descending=True).head(15)
        expected = plan.collect()
        for engine in (scandal.StreamingEngine(), scandal.InMemoryEngine()):
            with pl.Config(engine_affinity=engine):
                assert_frame_equal(plan.collect(), expected)
                assert_frame_equal(self.native.head(3).collect(), self.ours.head(3).collect())
        assert_frame_equal(plan.collect(), expected)
