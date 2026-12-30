"""Compare completed and overlapping join filters with Polars' own joins."""

import os
import random
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from threading import Barrier
from unittest.mock import patch

import polars as pl
import scandal
from polars import col
from polars.testing import assert_frame_equal
from scandal._joins import Source, _Graph, advised


class Joins(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        rng = random.Random(973)
        cls.paths = []
        for i in range(3):
            path = cls.root / f"{i}.parquet"
            choices = [None, -1, 0, 1, 1, 2, 4, 12, 2**60] if i else [None, 0, 1, 1, 2, 4]
            pl.DataFrame({
                "k": rng.choices(choices, k=61),
                "b": rng.choices([None, 0, 1, 2], k=61),
                "id": range(61),
            }).write_parquet(path, row_group_size=11)
            cls.paths.append(path)
        cls.native = list(map(pl.scan_parquet, cls.paths))
        cls.scans = list(map(scandal.scan_parquet, cls.paths))

    def test_generated_joins(self):
        rng = random.Random(952)
        kinds = ["inner", "left", "right", "full", "semi", "anti", "cross"]
        engines = ["auto", "streaming", "in-memory", scandal.StreamingEngine(), scandal.InMemoryEngine()]
        for i in range(int(os.getenv("SCANDAL_CASE_COUNT", "84"))):
            how = kinds[i % len(kinds)]
            order = rng.choice(["left_right", "right_left", "none"]) if how not in (
                "semi", "anti"
            ) else rng.choice(["none", "left"])
            opts = dict(how=how, maintain_order=order)
            if how != "cross":
                opts.update(on=rng.choice(["k", ["b", "k"]]), nulls_equal=rng.choice([True, False]))
                if how not in ("semi", "anti"):
                    opts.update(coalesce=rng.choice([True, False]))
            a, b = rng.choices([0, 1, 7, 25, 60, 61], k=2)
            x, y = rng.choices(range(3), k=2)

            def query(scans):
                left = scans[x].filter(col("id") < a)
                right = scans[y].filter(col("id") >= b)
                return left.join(right, **opts)

            with self.subTest(i=i, opts=opts):
                engine = engines[i % len(engines)]
                actual = query(self.scans).collect(engine=engine)
                expected = query(self.native).collect()
                assert_frame_equal(actual, expected, check_row_order=order != "none")

                # A third input can filter the preserved side, or reference
                # a column extended with nulls by the first join.
                key = rng.choice(["id", "id_right"]) if how not in ("semi", "anti") else "id"
                final = rng.choice(kinds[:-1])

                def chain(scans):
                    keys = scans[2].filter(col("b") == 1).select(col("id").alias("other"))
                    return query(scans).join(
                        keys, left_on=key, right_on="other", how=final, nulls_equal=bool(i % 2)
                    )

                assert_frame_equal(
                    chain(self.scans).collect(engine=engine), chain(self.native).collect(),
                    check_row_order=False,
                )

    def test_paths(self):
        def check(plan, active):
            query = plan(*self.scans)
            if active:
                self.assertIsNot(advised(query, None), query)
            elif getattr(query, "_joins", None):
                self.assertIs(advised(query, None), query)
            assert_frame_equal(query.collect(), plan(*self.native).collect(), check_row_order=False)

        check(lambda a, b, c: a.sort("k").set_sorted("k").select(col("k").alias("x")).join(
            b.group_by("k").agg(col("id").sum()), left_on="x", right_on="k",
        ), True)
        check(lambda a, b, c: a.slice(3, 5).join(b, on="k"), False)
        check(lambda a, b, c: a.with_row_index().join(b, on="k"), False)
        check(lambda a, b, c: a.with_columns(pl.len().over("b")).join(b, on="k"), False)
        check(lambda a, b, c: pl.concat([a, b]).join(c, on="k"), False)
        check(lambda a, b, c: a.sort("id").join_asof(b.sort("id"), on="id"), False)
        check(lambda a, b, c: a.join_where(b, col("id") > col("id_right")), False)
        check(lambda a, b, c: a.join(b, on="k").select(
            col("id").map_batches(lambda x: x, return_dtype=pl.Int64)
        ), False)
        check(lambda a, b, c: a.join(a.filter(col("id") < 2), on="k"), False)
        check(lambda a, b, c: a.join(b, on="k").join(c.select("k"), on="k", how="anti"), True)
        check(lambda a, b, c: a.join(b, on="k", how="full"), False)
        # Planning callbacks resolve before the visitor sees the projection.
        check(lambda a, b, c: a.filter(col("id") > 0).join(b, on="k").select(
            col("k").pipe_with_dtype(lambda expr, dtype: expr)
        ), False)
        check(lambda a, b, c: a.join(b, on="k", how="left").join(
            c.select("id"), left_on="id_right", right_on="id", nulls_equal=True
        ), True)

    def test_validate(self):
        a, b, c = self.scans
        # The right duplicates are absent from both of the other inputs.
        q = a.join(b.filter(col("k") == 12), on="k", validate="m:1").join(c.select("k"), on="k")
        for engine in ("auto", scandal.StreamingEngine(), scandal.InMemoryEngine()):
            with self.assertRaisesRegex(pl.exceptions.ComputeError, "validation"):
                q.collect(engine=engine)

    def test_overflow(self):
        # The group whose sum overflows has no partner. It must still fail.
        path = self.root / "decimal.parquet"
        pl.DataFrame(
            {"k": [1] * 10 + [2] * 20, "d": [Decimal(1)] * 10 + [Decimal(10**37)] * 20},
            schema={"k": pl.Int64, "d": pl.Decimal(38, 0)},
        ).write_parquet(path, row_group_size=10)
        sums = scandal.scan_parquet(path).group_by("k").agg(col("d").sum())
        query = sums.join(self.scans[0].filter(col("k") == 1), on="k")
        self.assertIs(advised(query, None), query)
        with self.assertRaisesRegex(pl.exceptions.ComputeError, "overflow"):
            query.collect(engine="streaming")

    def test_suffix(self):
        left, middle, right = self.scans
        query = left.select("k").join(
            middle.select(col("id").alias("k_right"), "k"), on="k"
        ).join(right.select("id"), left_on="k_right", right_on="id")
        copy = advised(query, None)
        self.assertIsNot(copy, query)
        visitor = copy._ldf.visit()
        graph = _Graph()
        graph.visit(visitor, visitor.get_node())
        # The coalesced 'k' cannot claim the existing 'k_right' output.
        source = next(s for s in graph.uses if s.io_source is middle._io_source)
        self.assertEqual({name for name, _ in source.probes}, {"id", "k"})
        assert_frame_equal(query.collect(), query.as_polars().collect(), check_row_order=False)

    def test_concurrent(self):
        a, b, _ = self.scans
        x = a.join(b.filter(col("k") == 1), on="k")
        y = a.join(b.filter(col("k") == 2), on="k")
        # Keep the callback objects alive so that identity is observable even
        # if a worker finishes before another starts executing its scan.
        opened = set()
        call = Source.__call__

        def record(source, *args, **kwargs):
            if source.io_source is a._io_source and source.probes:
                opened.add(source)
            return call(source, *args, **kwargs)

        start = Barrier(4)

        def collect(q):
            start.wait()
            return q.collect(engine="streaming")

        queries = [x, x, y, a.as_polars()]
        expected = [pl.LazyFrame._from_pyldf(q._ldf).collect() for q in queries]
        with patch.object(Source, "__call__", record), ThreadPoolExecutor(4) as pool:
            for result, want in zip(pool.map(collect, queries), expected, strict=True):
                assert_frame_equal(result, want, check_row_order=False)
        self.assertEqual(len(opened), 3)

    def test_separately_bound_self_join(self):
        # A join on two bindings of the same file must keep distinct sides
        # even when a local engine also recognizes the whole semi join.
        a, b = self.scans[0], scandal.scan_parquet(self.paths[0])
        query = a.join(b.filter(col("id") < 3), on="k", how="semi", maintain_order="left")
        expected = query.as_polars().collect()
        call = Source.__call__
        probes = []

        def record(source, *args, **kwargs):
            probes.extend((source.io_source, key) for _, key in source.probes)
            return call(source, *args, **kwargs)

        with patch.object(Source, "__call__", record):
            for collect in (query.collect, lambda: scandal.collect(query),
                            lambda: query.collect(engine=scandal.StreamingEngine()),
                            lambda: query.collect(engine=scandal.InMemoryEngine())):
                probes.clear()
                assert_frame_equal(collect(), expected)
                self.assertEqual({source for source, _ in probes}, {a._io_source, b._io_source})
                self.assertEqual(len({key for _, key in probes}), 2)

    def test_distinct_join_inputs_share_snapshot(self):
        # The same lookup appears twice with disjoint pushed predicates.
        # Neither occurrence may publish a branch-specific subset to the other.
        facts, lookup, more = self.scans
        left = facts.join(lookup, on="k").filter(col("id_right") < 20).select("id")
        right = more.join(lookup, on="k").filter(col("id_right") >= 20).select("id")
        query = left.join(right, on="id")
        opened = set()
        call = Source.__call__

        def record(source, *args, **kwargs):
            if source.io_source is lookup._io_source:
                opened.add(source)
            return call(source, *args, **kwargs)

        expected = query.as_polars().collect()
        self.assertFalse(expected.is_empty())
        with patch.object(Source, "__call__", record):
            actual = query.collect(engine="streaming")
        self.assertEqual(len(opened), 2)
        assert_frame_equal(actual, expected, check_row_order=False)

    def test_group_sizes(self):
        path = self.root / "chunks.parquet"
        frame = pl.DataFrame({
            "k": range(29),
            "s": [None if i % 3 == 0 else f"out of line value {i}" for i in range(29)],
            "d": [Decimal(i).scaleb(-2) for i in range(29)],
        })
        frame.write_parquet(path, row_group_size=5)
        table = scandal.scan_parquet(path)._io_source._scandal_table
        # A join build waits for full groups. Any other consumer may stop, so
        # its group never waits for more rows than it already has.
        for builds in ([("k", scandal._native.Keys())], []):
            stream = table.scan(None, [], None, 3, ([], builds))
            batches = list(iter(lambda: stream.next_batch(10), None))
            del stream
            frames = [pl.DataFrame(batch) for batch in batches]
            taken = 0
            for df in frames[:-1]:
                wanted = 10 if builds else min(10, taken)
                self.assertGreaterEqual(df.height, wanted)
                self.assertLess(df.height, max(wanted, 1) + 3)
                taken += df.height
            assert_frame_equal(pl.concat(frames), frame)

    def test_publication(self):
        # Drive real IO iterators in a known order to exercise EOF and drop,
        # independent of which input the join samples first.
        path = self.root / "probe.parquet"
        data = pl.DataFrame({"k": [None, *range(-2, 100_000)]})
        data.write_parquet(path, row_group_size=1024)
        table = scandal.scan_parquet(path)._io_source._scandal_table

        def probe():
            stream = table.scan(["k"], [], None, None, ([("k", keys)], []))
            return pl.concat([pl.DataFrame(batch) for batch in stream])

        for i, values in enumerate(([None, 1, 4], [None, -1, 4], [None, -1, 2**60], [None], [])):
            build = self.root / f"build{i}.parquet"
            pl.DataFrame({"k": values}, schema={"k": pl.Int64}).write_parquet(build, row_group_size=1)
            producer = scandal.scan_parquet(build)._io_source._scandal_table
            keys = scandal._native.Keys()
            links = ([], [("k", keys)])
            if values:
                partial = producer.scan(["k"], [], None, 1, links)
                next(partial)
                del partial
                assert_frame_equal(probe(), data)
            list(producer.scan(["k"], [], None, None, links))
            actual = probe()
            required = data.filter(col("k").is_in(values) | col("k").is_null())
            self.assertTrue(set(required["k"]) <= set(actual["k"]))
            if 2**60 not in values:
                self.assertLess(actual.height, data.height)
