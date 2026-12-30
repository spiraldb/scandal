"""Differential coverage of the Polars IO contract. Run with unittest."""

import os
import random
import tempfile
import unittest
from datetime import date, datetime
from decimal import Decimal
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import patch

import polars as pl
import scandal
from polars import col
from polars.testing import assert_frame_equal


class Scan(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        root = Path(tmp.name)
        cls.path = root / "*.parquet"
        cls.arrow = root / "data.arrow"
        rng = random.Random(42)
        rows = 333

        def sample(*values):
            return [rng.choice(values) for _ in range(rows)]

        frame = pl.DataFrame(
            {
                "id": range(rows),
                "i": sample(None, 0, -1, 4, 7),
                "s": sample(None, "", "α", "a_b", "a%b", "a\nb", "xyz", "ábc", "a.b", "a\\b", "a%b_c"),
                "f": sample(None, -0.0, 0.0, 1.2, float("nan"), -float("nan"), float("inf")),
                "b": sample(None, True, False),
                "d": sample(None, date(1995, 3, 15), date(2000, 1, 1)),
                "t": sample(None, datetime(2000, 1, 1), datetime(1995, 3, 15, 7, 8, 9)),
                "x": pl.Series(
                    sample(None, Decimal("-1.22"), Decimal("2.30"), Decimal("0.00")),
                    dtype=pl.Decimal(9, 2),
                ),
            }
        )
        for i, part in enumerate(frame.iter_slices(111)):
            part.write_parquet(root / f"{i}.parquet", row_group_size=17)
        frame.write_ipc(cls.arrow)
        cls.native = pl.scan_parquet(cls.path)
        cls.ours = scandal.scan_parquet(cls.path)

    def test_generated(self):
        rng = random.Random(234)
        atoms = [
            col("i") < 0,
            col("id") >= 332,
            col("i").is_between(-1, 4, "right"),
            col("s").is_null(),
            col("b").is_not_null(),
            col("b"),
            col("f") == 0.0,
            col("f") >= 1.2,
            col("f") == pl.lit(float("nan")),
            col("f") < float("inf"),
            col("f").is_nan(),
            col("s") != "ábc",
            col("s").str.contains("a", literal=True),
            col("s").str.starts_with("a"),
            col("s").str.ends_with("b"),
            col("s").str.contains("_", literal=True),
            col("s").str.contains("^[αá]"),
            col("s").is_in(["a_b", "α", None]),
            col("i").fill_null(0) > -1,
            col("d") >= date(1995, 4, 1),
            col("t") <= datetime(1999, 1, 1),
            col("x") < Decimal("2.30"),
            col("x") != Decimal("-1.225"),
            col("x") < Decimal("2.301"),
            col("x") >= Decimal("-1.221"),
            col("x").cast(pl.Decimal(38, 2)).is_between(0, 3),
            col("x").is_between(Decimal("-1.222"), Decimal("2.3"), closed="none"),
            col("x") < pl.lit(3).cast(pl.Decimal(12, 1)),
            pl.lit(Decimal("0.1")) >= col("x"),
            col("s").str.starts_with("a%"),
            col("s").str.ends_with("_b"),
            col("s").str.contains("\\", literal=True),
            col("s").str.contains(r"^a\.b$"),
            col("s").str.contains(r"^a%"),
            col("s").str.contains("(?s)a.*b"),
            col("s").str.contains("a.*b"),
            col("s").str.contains("(?s)^a.b$"),
            col("i").is_in([]),
            col("i").is_in([None]),
            col("i").is_in([None, -1, 4], nulls_equal=True),
            col("s").is_in([], nulls_equal=True),
            col("s").is_in([None, "a_b"]),
            col("s").is_in(["α", ""], nulls_equal=True),
            col("f").is_in([float("nan"), -0.0, None]),
            col("f").is_in([float("inf"), 1.2], nulls_equal=True),
            (col("i") < 1) & col("s").str.contains("[ab]"),
            (col("id") > 10) & (col("s").str.contains("[ab]") | col("b")),
        ]

        def generate(depth):
            if not depth or rng.randrange(3) == 0:
                return rng.choice(atoms)
            left = generate(depth - 1)
            right = generate(depth - 1)
            return rng.choice([left & right, left | right, ~left])

        names = list(self.native.collect_schema())
        for i in range(int(os.environ.get("SCANDAL_CASE_COUNT", "100"))):
            expr = atoms[i] if i < len(atoms) else generate(3)
            engine = ["in-memory", "streaming"][i % 2]
            projection = rng.sample(names, rng.randint(1, len(names)))
            with self.subTest(case=i, expr=str(expr), engine=engine, projection=projection):

                def run(source, expr=expr, engine=engine):
                    return source.filter(expr).select(projection).collect(engine=engine)

                assert_frame_equal(run(self.ours), run(self.native), check_exact=True)

    def test_order_projection_and_prefix(self):
        for engine in ("streaming", "in-memory"):
            for plan in (
                lambda q: q,
                lambda q: q.slice(31, 190).select("i", "id"),
                lambda q: q.head(134).filter(col("i") < 2),
                lambda q: q.filter(col("i") < 2).head(44),
                lambda q: q.filter(col("i").is_null()).select(pl.len()),
                lambda q: q.select(pl.len()),
                lambda q: q.filter(col("id") < 0),
                lambda q: q.filter(col("i") > col("i").mean()),
                lambda q: q.select("id").head(0),
                lambda q: q.filter(col("i") > 0).with_row_index().select("index", "id"),
                lambda q: q.filter(col("i") > 0).select(col("id").sum().over("b")),
                lambda q: q.filter(col("i") > 0).cache().select("id"),
                lambda q: q.filter((col("i") > 0) & (col("s").str.len_bytes() > 1)).select("id"),
            ):
                expected = plan(self.native).collect(engine=engine)
                for source in (self.ours, scandal.scan_arrow(self.arrow)):
                    assert_frame_equal(
                        plan(source).collect(engine=engine), expected, check_exact=True
                    )

    def test_projection_scope(self):
        # Both branches request i, but only one projection drops it.
        for engine in ("in-memory", "streaming"):
            def branches(source):
                shared = source.filter(col("i") > 0)
                return shared.select("id").join(shared, on="id").select("id", "i")

            assert_frame_equal(branches(self.ours).collect(engine=engine),
                               branches(self.native).collect(engine=engine), check_row_order=False)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "out.parquet"
            self.ours.filter(col("i") > 0).select("id").sink_parquet(path)
            assert_frame_equal(pl.read_parquet(path), self.native.filter(col("i") > 0).select("id").collect())

    def test_output_batch_hint(self):
        predicate = col("s").str.contains("[ab]")
        chunks = list(self.ours._io_source(["s", "id"], predicate, 93, 3))
        self.assertLessEqual(max(batch.height for batch in chunks), 3)
        expected = self.native.head(93).filter(predicate).select("s", "id").collect()
        assert_frame_equal(pl.concat(chunks), expected)

    def test_count_projects_no_data(self):
        bind = scandal._native.bind
        projections = []

        class Observe:
            sorted = None

            def __init__(self, *params):
                self.table = bind(*params)

            def __arrow_c_schema__(self):
                return self.table.__arrow_c_schema__()

            def scan(self, columns, *params):
                projections.append((columns, set(params[-1])))
                return self.table.scan(columns, *params)

        with patch.object(scandal._native, "bind", Observe):
            source = scandal.scan_parquet(self.path)
        for engine in ("streaming", "in-memory"):
            self.assertEqual(source.select(pl.len()).collect(engine=engine).item(), 333)
            self.assertEqual(projections.pop(), ([], set()))
            self.assertEqual(source.select("id").collect(engine=engine)["id"].to_list(), list(range(333)))
            self.assertEqual(projections.pop(), (["id"], set()))
            predicate = (col("i") > 0) & col("s").is_not_null()
            actual = source.filter(predicate).select("id").collect(engine=engine)
            assert_frame_equal(actual, self.native.filter(predicate).select("id").collect())
            self.assertEqual(projections.pop(), (["id", "i", "s"], {"i", "s"}))

    def test_partial_filter(self):
        table = scandal._native.bind(
            "parquet",
            sorted(map(str, self.path.parent.glob("*.parquet"))),
            {},
            pl.thread_pool_size(),
        )
        terms = [
            col("x") < Decimal("2.3"),
            col("s").str.contains("a.*b"),
            col("s").is_in(["a_b", "a\nb", "xyz", None]),
            col("x").cast(pl.Decimal(38, 2)).is_between(Decimal("-2"), Decimal("3")),
            col("s").str.contains("(?s)a.*b"),
        ]
        encoded = [term.meta.serialize(format="json") for term in terms]
        stream = table.scan(["id"], encoded, None, 10)
        self.assertEqual(stream.residual, [])
        expected = self.native.filter(terms).select("id").collect()
        assert_frame_equal(pl.concat([pl.DataFrame(b) for b in stream]), expected)
        self.assertGreater(stream.stats()[3], 0)
        assert_frame_equal(
            self.ours.filter(terms).collect(), self.native.filter(terms).collect()
        )

        # A callback with a strict parser must see invalid input even on
        # rows another term rejects. The optimizer may keep it above the scan.
        strict = col("s").str.to_integer(strict=True) > 0
        terms = [terms[0], strict]
        stream = table.scan(
            ["s"], [term.meta.serialize(format="json") for term in terms], None, 10
        )
        self.assertEqual(stream.residual, [1])
        self.assertIsNotNone(stream.mask)
        frame = pl.concat([pl.DataFrame(batch) for batch in stream])
        self.assertEqual(frame.height, self.native.collect().height)
        with self.assertRaises(pl.exceptions.PolarsError):
            frame.filter(strict)

    def test_replaced_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path, replacement = Path(tmp) / "a.parquet", Path(tmp) / "b.parquet"
            pl.DataFrame({"id": range(50)}).write_parquet(path, row_group_size=5)
            pl.DataFrame({"id": [-1]}).write_parquet(replacement)
            lf = scandal.scan_parquet(path)
            aligned = scandal.scan_parquet(path, missing_columns="insert")
            stream = lf._io_source._scandal_table.scan(["id"], [], None, 2)
            next(stream)
            os.replace(replacement, path)
            with self.assertRaisesRegex(RuntimeError, "file changed"):
                list(stream)
            for q in (aligned, lf.select(pl.len()), lf.filter(col("id") > 999999)):
                with self.assertRaisesRegex(RuntimeError, "file changed"):
                    q.collect()

    def test_cancel_and_reuse(self):
        table = scandal._native.bind(
            "parquet",
            sorted(map(str, self.path.parent.glob("*.parquet"))),
            {},
            pl.thread_pool_size(),
        )
        expr = (col("i") > pl.lit(0, dtype=pl.Int64)).meta.serialize(format="json")
        stream = table.scan(["id"], [expr], None, 2)
        self.assertEqual(stream.residual, [])
        batch = next(stream)
        del stream
        expected = self.native.filter(col("i") > 0).select("id").collect()
        actual = pl.concat([pl.DataFrame(b) for b in table.scan(["id"], [expr], None, 2)])
        assert_frame_equal(expected, actual)
        first = pl.DataFrame(batch)
        assert_frame_equal(expected.head(first.height), first)

    def test_delta_time_travel(self):
        path = Path(__file__).resolve().parents[3] / "crates/scandal-delta/tests/data"
        self.assertEqual(scandal.scan_delta(path).collect().height, 0)
        old = scandal.scan_delta(path, version=0).filter(col("old") == 13)
        self.assertEqual(old.select("old", "part").collect().rows(), [(13, 7)])

    def test_lance_deletions(self):
        path = Path(__file__).resolve().parents[3] / "crates/scandal-lance-table/tests/data"
        latest = scandal.scan_lance(path).select("derived", "key_id")
        self.assertEqual(latest.collect().rows(), [(3, 1), (9, 3)])
        old = scandal.scan_lance(path, version=4).filter(col("key_id") % 2 == 0)
        self.assertEqual(old.select("derived").collect().to_series().to_list(), [6, 12])

    @unittest.skipUnless(find_spec("duckdb"), "requires duckdb to create a checkpoint")
    def test_tables_share_a_database(self):
        import duckdb

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tables[1].duckdb"
            with duckdb.connect(str(Path(tmp) / "tables1.duckdb"), config={"threads": 1}) as db:
                db.execute("CREATE TABLE a AS SELECT 99::BIGINT AS id")
            with duckdb.connect(str(path), config={"threads": 1}) as db:
                db.execute("CREATE TABLE a AS SELECT 1::BIGINT AS id")
                db.execute("CREATE TABLE b AS SELECT 2::BIGINT AS id")
            frames = [scandal.scan_duckdb(path, table) for table in ("a", "b", "a")]
            self.assertEqual(pl.concat(frames).collect()["id"].to_list(), [1, 2, 1])

    def test_iceberg_manifest_pruning(self):
        path = (
            Path(__file__).resolve().parents[3] / "crates/scandal-iceberg/tests/data/address"
        )
        source = scandal.scan_iceberg(path)
        self.assertEqual(source.filter(col("part") == 8).collect().height, 0)

    def test_join_different_files(self):
        paths = sorted(self.path.parent.glob("*.parquet"))

        def query(read):
            return read(paths[0]).join(read(paths[1]), on="id", how="anti").sort("id")

        assert_frame_equal(query(scandal.scan_parquet).collect(), query(pl.scan_parquet).collect())


if __name__ == "__main__":
    unittest.main()
