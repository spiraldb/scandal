"""ScanDAL file and snapshot scans for Polars."""

import glob
import os
from pathlib import Path

import polars as pl
from polars.io.plugins import register_io_source

from . import _native


def _scan(name, paths, **options):
    options = {k: str(v) for k, v in options.items() if v is not None}
    table = _native.bind(name, paths, options, pl.thread_pool_size())
    schema = pl.Schema(table)

    def source(columns, predicate, n_rows, batch_size):
        encoded = None
        if predicate is not None:
            try:
                encoded = predicate.meta.serialize(format="json")
            except Exception:  # noqa: BLE001
                # An Expr can be executable without a JSON representation.
                encoded = None
        stream = table.scan(columns, encoded, n_rows, batch_size)
        frames = (pl.DataFrame(batch) for batch in stream)
        if predicate is None or stream.pushed:
            yield from frames
            return
        if predicate.meta.is_row_separable(schema=schema):
            for frame in frames:
                yield frame.filter(predicate)
        else:
            # Preserve cross-batch state for windows and reductions.
            empty = pl.DataFrame(schema=schema)
            if columns is not None:
                empty = empty.select(columns)
            yield pl.concat([empty, *frames], rechunk=False).filter(predicate)

    return register_io_source(
        source,
        schema=schema,
        validate_schema=True,
        is_pure=True,
        explain_name="ScanDAL",
        explain_detail=name,
    )


def _files(name, path):
    pattern = os.fspath(path)
    paths = sorted(glob.glob(pattern, recursive=True)) if glob.has_magic(pattern) else [pattern]
    if not paths:
        raise FileNotFoundError(pattern)
    return _scan(name, [str(Path(p).absolute()) for p in paths])


def scan_parquet(path) -> pl.LazyFrame:
    return _files("parquet", path)


def scan_vortex(path) -> pl.LazyFrame:
    return _files("vortex", path)


def scan_arrow(path) -> pl.LazyFrame:
    return _files("arrow", path)


def scan_lance_file(path) -> pl.LazyFrame:
    return _files("lance_file", path)


def scan_lance(path, *, version=None) -> pl.LazyFrame:
    return _scan("lance", [str(Path(path).absolute())], version=version)


def scan_iceberg(path, *, snapshot_id=None, ref=None, timestamp=None) -> pl.LazyFrame:
    return _scan(
        "iceberg",
        [str(Path(path).absolute())],
        snapshot_id=snapshot_id,
        ref=ref,
        timestamp=timestamp,
    )


def scan_duckdb(path, table) -> pl.LazyFrame:
    return _scan("duckdb", [str(Path(path).absolute())], table=table)
