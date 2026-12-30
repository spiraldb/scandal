"""Check that exact Polars predicates filter inside the scan and match the host."""

import os
import tempfile
import unittest
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import polars as pl
import scandal
from polars import col, lit
from polars.testing import assert_frame_equal


class Predicates(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        cls.path = Path(folder.name) / "filters.parquet"
        cls.zone = ZoneInfo("America/Chicago")
        cls.wide = Decimal("2101234567890123456789.123")
        values = [
            datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc),
            datetime(1970, 1, 1, tzinfo=timezone.utc),
            datetime(2024, 3, 10, 7, 59, tzinfo=timezone.utc),
            datetime(2024, 3, 10, 8, 0, tzinfo=timezone.utc),
            datetime(2024, 12, 31, 23, 0, tzinfo=timezone.utc),
        ]
        cls.frame = pl.DataFrame({
            "id": range(6),
            "s": ["αβz", "βz", "a\nz", "a.z", "α\nβz", None],
            "small": pl.Series([32767, -32768, -1, 0, 1, None], dtype=pl.Int16),
            "f": [0.0, -0.0, 2.0, float("nan"), None, 1.0],
            "nested": [None, {"x": 0}, {"x": 1}, {"x": 1}, None, {"x": None}],
            "day": [v.date() for v in values] + [None],
            "stamp": [v.astimezone(cls.zone) for v in values] + [None],
            "decimal": pl.Series(
                [cls.wide, -cls.wide, None, cls.wide - Decimal(".001"), Decimal(0), Decimal(1)],
                dtype=pl.Decimal(38, 3),
            ),
        })
        cls.frame.write_parquet(cls.path, row_group_size=2)
        cls.table = scandal._native.bind(
            "parquet", [str(cls.path)], {}, pl.thread_pool_size()
        )

    def check(self, predicate):
        with self.subTest(expr=str(predicate)):
            expected = self.frame.filter(predicate).select("id")
            stream = self.table.scan(["id"], [scandal._encode(predicate)], None, None)
            self.assertEqual(stream.residual, [])
            actual = pl.concat([expected.clear(), *(pl.DataFrame(x) for x in stream)])
            assert_frame_equal(expected, actual)
            query = scandal.scan_parquet(self.path).filter(predicate).select("id")
            assert_frame_equal(expected, query.collect(engine="streaming"))

    def test_numeric_and_nested(self):
        x = col("small")
        self.check(x.cast(pl.Int64) < lit(0, pl.Int64))
        self.check(x * lit(2, pl.Int16) + lit(1, pl.Int16) < lit(0, pl.Int16))
        self.check(x.cast(pl.Float64) - col("f") >= lit(0.0, pl.Float64))
        self.check(col("nested").struct.field("x").is_null())
        self.check(col("decimal") < self.wide)
        self.check(col("decimal") == -self.wide)
        values = pl.Series([float("nan"), -0.0, None]).implode()
        self.check(~col("f").is_in(values, nulls_equal=True))

    def test_calendar(self):
        ts = col("stamp")
        self.check(ts < datetime(2024, 3, 10, 3, tzinfo=self.zone))
        self.check(ts.dt.date() < date(1970, 1, 1))
        self.check(ts.cast(pl.Date) < date(1970, 1, 1))
        self.check(ts.dt.convert_time_zone("UTC").dt.month() == lit(1, pl.Int8))
        self.check(ts.dt.hour() == lit(3, pl.Int8))
        self.check(ts.dt.microsecond() > lit(0, pl.Int32))
        self.check(col("day").dt.iso_year() == lit(2025, pl.Int32))
        self.check(col("day").dt.weekday() == lit(7, pl.Int8))
        self.check(col("day").dt.ordinal_day() == lit(1, pl.Int16))

    def test_prefix_before_predicate(self):
        expr = col("id") >= lit(2, pl.Int64)
        stream = self.table.scan(["id"], [scandal._encode(expr)], 3, None)
        self.assertEqual(stream.residual, [])
        self.assertIsNone(stream.mask)
        actual = pl.concat([pl.DataFrame(b) for b in stream])
        assert_frame_equal(actual, self.frame.head(3).filter(expr).select("id"))
        # A second file has a sparse directory coordinate. Count visible rows.
        files = [self.path, self.path]
        for n in (0, 3, 8, 30):
            for reader in (scandal.scan_parquet, pl.scan_parquet):
                got = reader(files, n_rows=n).filter(expr).select("id").collect()
                expected = pl.concat([self.frame] * 2).head(n).filter(expr).select("id")
                assert_frame_equal(got, expected)

    def test_rejected_row_still_raises(self):
        x = col("decimal")
        predicate = (col("id") < lit(2, pl.Int64)) & (x / x > Decimal("0"))
        with self.assertRaises(pl.exceptions.ComputeError):
            self.frame.filter(predicate)
        source = scandal.scan_parquet(self.path)._io_source
        with self.assertRaises(pl.exceptions.ComputeError):
            list(source(["id", "decimal"], predicate, None, None))

    def test_out_of_range_day(self):
        path = self.path.parent / "ms.parquet"
        pl.DataFrame({"t": [2**62, 0, None]}, schema={"t": pl.Datetime("ms")}).write_parquet(path)
        for day in (col("t").dt.date(), col("t").cast(pl.Date, strict=False)):
            predicate = day < date(2020, 1, 1)
            assert_frame_equal(scandal.scan_parquet(path).filter(predicate).collect(),
                               pl.scan_parquet(path).filter(predicate).collect())

    def test_regex_contains(self):
        for pattern in ["[αa].*z", "α.*z|βz", "a.*z", "(?s)a.*z", "^(?:α|β)+z$"]:
            expr = col("s").str.contains(pattern)
            self.check(expr)
            self.check(~expr)

    def test_host_regex_limit(self):
        expr = col("s").str.contains("a.*z")
        query = scandal.scan_parquet(self.path).filter(expr).select("id")
        with patch.dict(os.environ, POLARS_REGEX_SIZE_LIMIT="1000000"):
            assert_frame_equal(query.collect(), self.frame.filter(expr).select("id"))
        terms = [col("id") == lit(99, pl.Int64), col("s").str.contains("a{1000}")]
        with patch.dict(os.environ, POLARS_REGEX_SIZE_LIMIT="1000"):
            stream = self.table.scan(["s"], list(map(scandal._encode, terms)), None, None)
            self.assertEqual(stream.residual, [1])
            self.assertIsNotNone(stream.mask)

    def test_oversized_regex(self):
        path = self.path.parent / "regex.parquet"
        pl.DataFrame({"id": [1], "s": ["x"]}).write_parquet(path)
        predicate = (col("id") == 99) & col("s").str.contains("a{10000000}")
        for scan in (pl.scan_parquet, scandal.scan_parquet):
            with self.assertRaises(pl.exceptions.ComputeError):
                scan(path).filter(predicate).collect()
