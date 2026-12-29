"""Bind file columns and per-file constants before applying the global row index."""

import polars as pl
from polars._plr import PyLazyFrame
from polars.io.external_reader import FileReader, FileReaderBuilder
from polars.io.plugins import register_io_source
from polars.io.scan_options._options import ScanOptions

REMOVED = object()


def slices(frame, batch_size):
    # Slicing after export keeps scan pages intact and borrows the Arrow buffers.
    if batch_size and batch_size < frame.height:
        yield from frame.iter_slices(batch_size)
    else:
        yield frame


class _Paths(FileReaderBuilder, FileReader):
    """One empty row per path lets Polars parse Hive values without opening files."""

    def __init__(self, schema):
        self._schema = schema

    def build_file_reader(self, source, multi_scan_context):
        return self

    def schema(self):
        return self._schema

    def collect_batches(self, **kwargs):
        yield pl.DataFrame(height=1)

    def n_rows_in_file(self, limit=None):
        return 1


def _partitions(paths, directory, schema, hive_schema):
    # A directory scan starts parsing below the directory supplied by the user.
    prefix = directory.rstrip("/") + "/" if directory else ""
    # Listing URLs escape path segments. The returned keys already share
    # the requested directory, so skip the same number of segments.
    depth = prefix.count("/")
    sources = [p.split("/", depth)[-1] for p in paths]
    # A partition stored in the file inherits its physical type.
    names = {
        name for part in sources[0].split("/")[:-1]
        if part.count("=") == 1
        for name, value in (part.split("="),)
        if "*" not in value
    }
    if not names:
        return pl.DataFrame(height=len(paths))
    physical = {k: v for k, v in schema.items() if k in names}
    plan = PyLazyFrame.new_from_external_reader_builder(
        sources=sources,
        reader_builder=_Paths(physical),
        schema=physical,
        scan_options=ScanOptions(
            expand_paths=False, glob=False, hive_partitioning=True, hive_schema=hive_schema
        ),
    )
    return pl.LazyFrame._from_pyldf(plan).collect(engine="streaming")


def _align(paths, one, physical, constants, missing, extra):
    """Check changing schemas lazily, including files reached after a prefix."""
    schema = pl.Schema({**physical, **constants.schema})

    def source(columns, predicate, n_rows, batch_size):
        if predicate is not None and not predicate.meta.is_row_separable(schema=schema):
            empty = pl.DataFrame(schema=schema)
            if columns is not None:
                empty = empty.select(pl.selectors.by_name(columns))
            frames = source(columns, None, n_rows, batch_size)
            yield from slices(pl.concat([empty, *frames], rechunk=False).filter(predicate), batch_size)
            return
        columns = list(schema) if columns is None else columns
        used = []
        for i, path in enumerate(paths):
            if n_rows == 0:
                break
            frame = one(path)
            used.append(frame._io_source._scandal_table)
            fields = frame.collect_schema()
            if extra == "raise" and (other := fields.keys() - physical.keys()):
                raise pl.exceptions.SchemaError(f"extra columns outside the schema: {sorted(other)}")
            projected, fill = [], []
            for name in columns:
                if name in constants:
                    value = pl.lit(constants[name].slice(i, 1)).first()
                elif name not in fields:
                    if missing == "raise":
                        raise pl.exceptions.ColumnNotFoundError(f"did not find column {name}")
                    value = pl.lit(None, dtype=schema[name])
                elif fields[name] != schema[name]:
                    raise pl.exceptions.SchemaError(f"data type mismatch for column {name}")
                else:
                    projected.append(name)
                    continue
                fill.append(value.alias(name))

            pushed = None
            if (predicate is not None and n_rows is None
                    and set(predicate.meta.root_names()) <= set(projected)):
                pushed = predicate
            for batch in frame._io_source(projected, pushed, n_rows, batch_size):
                if n_rows is not None:
                    n_rows -= batch.height
                if fill:
                    batch = batch.with_columns(fill).select(pl.selectors.by_name(columns))
                if predicate is not None and pushed is None:
                    batch = batch.filter(predicate)
                yield batch
        for table in used:
            table.validate()

    return register_io_source(source, schema=schema, validate_schema=True)


def scan_files(
    paths, bind, *, directory=None, hive_partitioning=None, hive_schema=None,
    include_file_paths=None, row_index_name=None, row_index_offset=0, schema=None,
    missing_columns="raise", extra_columns="raise", allow_missing_columns=REMOVED,
    n_rows=None,
):
    if allow_missing_columns is not REMOVED:
        raise pl.exceptions.ArgumentRemovedError(
            "allow_missing_columns was removed in Polars 2.0. Use missing_columns='insert'."
        )
    if missing_columns not in ("insert", "raise") or extra_columns not in ("ignore", "raise"):
        raise TypeError("invalid missing_columns or extra_columns mode")
    if hive_partitioning is not None and not isinstance(hive_partitioning, bool):
        raise TypeError("hive_partitioning must be a boolean")
    if hive_partitioning is False and hive_schema is not None:
        raise pl.exceptions.ComputeError("a hive schema was given but hive_partitioning was disabled")
    if hive_partitioning is None:
        hive_partitioning = directory is not None or hive_schema is not None
    if n_rows is not None and (not isinstance(n_rows, int) or n_rows < 0):
        raise TypeError("n_rows must be a non-negative integer")

    held = {}

    def one(path):
        if path not in held:
            return held.setdefault(path, bind([path]))
        return held[path]

    align = schema is not None or missing_columns == "insert" or extra_columns == "ignore"
    hive = hive_partitioning and "=" in paths[0]
    if align or hive or include_file_paths is not None:
        expected = pl.Schema(schema) if schema is not None else one(paths[0]).collect_schema()
        constants = pl.DataFrame(height=len(paths))
        if hive:
            constants = _partitions(paths, directory, expected, hive_schema)
            align |= bool(expected.keys() & set(constants.columns))
        if include_file_paths is not None:
            if include_file_paths in expected or include_file_paths in constants:
                raise pl.exceptions.DuplicateError("file path column already exists")
            constants.insert_column(constants.width, pl.Series(include_file_paths, paths))
    else:
        constants = pl.DataFrame()
    frame = None
    if not align:
        ipc = constants.rechunk().write_ipc_stream(None).getvalue() if constants.width else None
        frame = bind(paths, ipc)
    if frame is None:
        if schema is None:
            expected = one(paths[0]).collect_schema()
        one(paths[0])
        one(paths[-1])
        frame = _align(paths, one, expected, constants, missing_columns, extra_columns)
    if n_rows is not None:
        frame = frame.head(n_rows)
    if row_index_name is not None:
        bits = 32 if pl.get_index_type() == pl.UInt32 else 64
        if not isinstance(row_index_offset, int) or not 0 <= row_index_offset < 1 << bits:
            raise TypeError("invalid row_index_offset")
        frame = frame.with_row_index(row_index_name, row_index_offset)
    return frame
