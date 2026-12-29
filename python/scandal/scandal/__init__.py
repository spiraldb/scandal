"""ScanDAL file and snapshot scans for Polars."""

import glob
import os
from pathlib import Path

import polars as pl
from polars.io.plugins import register_io_source

from . import _native
from ._frame import ScanFrame
from ._engine import InMemoryEngine as InMemoryEngine
from ._engine import StreamingEngine as StreamingEngine
from ._engine import collect as collect


def _conjuncts(expr):
    # Keep the original Polars objects, including literals that lose information
    # when serialized. Only a top-level AND can be evaluated in stages.
    inputs = expr.meta.pop()
    if len(inputs) == 2 and expr.meta.eq(inputs[1] & inputs[0]):
        yield from _conjuncts(inputs[1])
        yield from _conjuncts(inputs[0])
    else:
        yield expr


def _encode(expr):
    try:
        return expr.meta.serialize(format="json")
    except Exception:  # noqa: BLE001
        return None


def _scan(name, paths, **options):
    options = {k: str(v) for k, v in options.items() if v is not None}
    table = _native.bind(name, paths, options, pl.thread_pool_size())
    data_schema = pl.Schema(table)

    # Polars keeps the first field alive when it needs only the height.
    # A private Null field lets the engine project zero physical columns.
    height = "__scandal_height"
    while height in data_schema:
        height += "_"
    placeholder = pl.Series(height, [None], dtype=pl.Null)

    schema = pl.Schema({height: pl.Null, **data_schema})

    def source(columns, predicate, n_rows, batch_size):
        include_height = columns is None or height in columns
        if columns is not None:
            physical = [c for c in columns if c != height]
        else:
            physical = None

        terms = []
        if predicate is not None:
            if predicate.meta.is_row_separable(schema=schema):
                terms = list(_conjuncts(predicate))
            else:
                terms = [predicate]
        encoded = [_encode(term) for term in terms]
        # Polars supplies a size hint. A hard cut here can split a page
        # across exports and force its values into intermediate storage.
        stream = table.scan(physical, encoded, n_rows, None)
        frames = (pl.DataFrame(batch) for batch in stream)
        if include_height:
            index = 0 if columns is None else columns.index(height)
            frames = (
                frame.insert_column(index, placeholder.new_from_index(0, frame.height))
                for frame in frames
            )
        residual = [terms[i] for i in stream.residual]
        if not residual:
            yield from frames
            return
        predicate = pl.all_horizontal(residual) if len(residual) > 1 else residual[0]
        if predicate.meta.is_row_separable(schema=schema):
            for frame in frames:
                yield frame.filter(predicate)
        else:
            # Preserve cross-batch state for windows and reductions.
            empty = pl.DataFrame(schema=schema)
            if columns is not None:
                empty = empty.select(columns)
            yield pl.concat([empty, *frames], rechunk=False).filter(predicate)

    source._scandal_table = table
    frame = register_io_source(
        source,
        schema=schema,
        validate_schema=True,
        is_pure=True,
        explain_name="ScanDAL",
        explain_detail=name,
    ).drop(height)
    if (order := table.sorted) is not None:
        key, descending, last = order
        frame = frame.set_sorted(key, descending=descending, nulls_last=last)
    return ScanFrame.source(frame, data_schema)


def _files(name, path, **options):
    pattern = os.fspath(path)
    paths = [pattern]
    if glob.has_magic(pattern) and not os.path.isfile(pattern):
        paths = sorted(glob.glob(pattern, recursive=True))
    if not paths:
        raise FileNotFoundError(pattern)
    return _scan(name, [str(Path(p).absolute()) for p in paths], **options)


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
    return _files("duckdb", path, table=table)


def scan_delta(path, *, version=None, timestamp=None) -> pl.LazyFrame:
    return _scan("delta", [str(Path(path).absolute())], version=version, timestamp=timestamp)
