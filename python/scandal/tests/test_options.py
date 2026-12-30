"""Native Polars is the oracle for file order, schema alignment and partitions."""

import tempfile
import unittest
from pathlib import Path

import polars as pl
import scandal
from polars.testing import assert_frame_equal


class FileOptions(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "outside=1" / "data"
        self.paths = []
        for i, value in enumerate(("03", "__HIVE_DEFAULT_PARTITION__")):
            path = self.root / f"day=2026-01-0{i + 1}" / f"key={value}" / "a.parquet"
            path.parent.mkdir(parents=True)
            pl.DataFrame({"id": [2 * i, 2 * i + 1], "s": ["a", "b"]}).write_parquet(path)
            self.paths.append(path)

    def compare(self, source, transform=lambda frame: frame, **options):
        for engine in ("in-memory", "streaming"):
            expected = transform(pl.scan_parquet(source, **options)).collect(engine=engine)
            actual = transform(scandal.scan_parquet(source, **options)).collect(engine=engine)
            assert_frame_equal(actual, expected, check_exact=True)

    def test_hive_and_path(self):
        self.compare(self.root, include_file_paths="path")
        self.compare(self.paths[0].as_uri(), include_file_paths="path")
        self.compare(self.root, lambda f: f.filter(pl.col("key").is_null()).select("id"))
        self.compare(self.root, hive_schema={"day": pl.String, "key": pl.Int16})
        self.compare(self.root, hive_partitioning=False)
        self.compare(self.paths[::-1], include_file_paths="origin", hive_partitioning=True)
        self.compare(self.root / "**/*.parquet", include_file_paths="origin")

    def test_literal_path(self):
        path = self.root / "[literal].parquet"
        pl.DataFrame({"id": [0, 1]}).write_parquet(path)
        self.compare(path, glob=False, include_file_paths="path")

    def test_stored_partition(self):
        for path in self.paths:
            pl.DataFrame({"id": [1, 2], "key": ["stored", "value"]}).write_parquet(path)
        self.compare(self.root, lambda f: f.filter(pl.col("key").is_null()))
        self.compare(self.root, hive_schema={"day": pl.Date, "key": pl.Int16})

    def test_prefix_and_index(self):
        self.compare(
            self.paths[::-1], lambda f: f.filter(pl.col("s") == "a"),
            n_rows=3, row_index_name="pos", row_index_offset=11,
        )
        self.compare(self.paths, n_rows=0, row_index_name="pos")

    def test_evolving_schema(self):
        pl.DataFrame({"id": [9, 10], "b": [True, False]}).write_parquet(self.paths[1])
        self.compare(self.paths, missing_columns="insert", extra_columns="ignore")
        self.compare(
            self.paths, schema={"b": pl.Boolean, "s": pl.String, "id": pl.Int64},
            missing_columns="insert", include_file_paths="p", n_rows=3,
        )
        self.compare(
            self.paths, schema={"absent": pl.Int32},
            missing_columns="insert", extra_columns="ignore",
        )

    def test_invalid_options(self):
        for options in (
            {"allow_missing_columns": True}, {"missing_columns": "ignore"},
            {"extra_columns": "insert"}, {"hive_schema": {}, "hive_partitioning": False},
            {"include_file_paths": "id"}, {"n_rows": -1},
            {"row_index_name": "index", "row_index_offset": -1},
        ):
            with self.subTest(options=options):
                with self.assertRaises((TypeError, pl.exceptions.PolarsError)) as error:
                    pl.scan_parquet(self.paths, **options).collect()
                with self.assertRaises(type(error.exception)):
                    scandal.scan_parquet(self.paths, **options).collect()

    def test_default_alignment_only_checks_needed_columns_and_files(self):
        pl.DataFrame({"id": [9]}).write_parquet(self.paths[1])
        self.compare(self.paths, lambda f: f.select("id"))
        self.compare(self.paths, n_rows=1)
        self.compare([*self.paths, self.paths[0]], lambda f: f.select("id"))
        for scan in (pl.scan_parquet, scandal.scan_parquet):
            with self.assertRaises(pl.exceptions.ColumnNotFoundError):
                scan(self.paths).collect()
        pl.DataFrame({"id": [9], "s": ["x"], "more": [True]}).write_parquet(self.paths[1])
        for scan in (pl.scan_parquet, scandal.scan_parquet):
            with self.assertRaises(pl.exceptions.SchemaError):
                scan(self.paths).select("id").collect()
            with self.assertRaises(pl.exceptions.SchemaError):
                scan(self.paths, include_file_paths="more").collect()

    def test_lazy_middle_schema(self):
        paths = [*self.paths, self.paths[0]]
        for fields, error in (
            ({"id": [9], "s": [123]}, pl.exceptions.SchemaError),
            ({"id": [9]}, pl.exceptions.ColumnNotFoundError),
            ({"id": [9], "s": ["b"], "other": [1]}, pl.exceptions.SchemaError),
        ):
            pl.DataFrame(fields).write_parquet(self.paths[1])
            if "other" not in fields:
                self.compare(paths, lambda f: f.select("id"))
            for scan in (pl.scan_parquet, scandal.scan_parquet):
                with self.assertRaises(error):
                    scan(paths).collect()
            with self.assertRaises(error):
                scandal.scan_parquet(paths).filter(pl.col("s").str.contains("a")).select("id").collect()
