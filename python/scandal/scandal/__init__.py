"""ScanDAL file and snapshot scans for Polars."""

import glob as globlib
import json
import os
from pathlib import Path
from urllib.parse import unquote, urlsplit

import polars as pl

from . import _native, _options
from ._frame import ScanFrame
from ._joins import Source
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
        data = expr.meta.serialize(format="json")
        if '"Decimal":' in data:
            # Preserve the unscaled i128 through serde_json's 64-bit number model.
            data = json.dumps(json.loads(
                data, parse_int=lambda n: int(n) if -(1 << 63) <= int(n) < 1 << 64 else n
            ))
        return data
    except Exception:  # noqa: BLE001
        return None


def _insert(frames, index, placeholder):
    for frame in frames:
        yield frame.insert_column(index, placeholder.new_from_index(0, frame.height))


def _scan(name, paths, storage=None, constants=None, **options):
    options = {k: str(v) for k, v in options.items() if v is not None}
    args = () if storage is None else (storage,)
    if constants is not None:
        args = (storage, constants)
    table = _native.bind(name, paths, options, pl.thread_pool_size(), *args)
    if table is None:
        return None  # Different endpoint schemas require per-file alignment.
    data_schema = pl.Schema(table)

    # Polars keeps the first field alive when it needs only the height.
    # A private Null field lets the engine project zero physical columns.
    height = "__scandal_height"
    while height in data_schema:
        height += "_"

    schema = pl.Schema({height: pl.Null, **data_schema})

    def batches(columns, predicate, n_rows, joins, batch_size):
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
        unused = set()
        if joins and joins.unused and columns == joins.columns and predicate is not None and n_rows is None:
            unused = joins.unused.intersection(predicate.meta.root_names())
        stream = table.scan(physical, encoded, n_rows, None, joins.links() if joins else None, list(unused))
        chunks = iter(lambda: stream.next_batch(batch_size), None) if batch_size else stream
        frames = (pl.DataFrame(batch) for batch in chunks)
        residual = [terms[i] for i in stream.residual]
        if residual:
            unused.clear()
        unused.add(height)
        for index, name in enumerate(schema if columns is None else columns):
            if name in unused:
                placeholder = pl.Series(name, [None], dtype=schema[name])
                frames = _insert(frames, index, placeholder)
        if (mask := stream.mask) is not None:
            # Evaluate fallible terms before applying the scan's Boolean mask.
            for frame in frames:
                if residual:
                    frame = frame.filter(pl.all_horizontal(residual))
                yield frame.filter(pl.col(mask)).drop(mask)
            return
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

    def source(columns, predicate, n_rows, batch_size, joins=None):
        for batch in batches(columns, predicate, n_rows, joins, batch_size):
            yield from _options.slices(batch, batch_size)

    source._scandal_table = table

    def fresh():
        frame = pl.LazyFrame._scan_python_function(
            scan_fn=Source(source),
            schema=schema,
            validate_schema=True,
            is_pure=True,
            explain_name="ScanDAL",
            explain_detail=name,
        ).drop(height)
        if (order := table.sorted) is not None:
            key, descending, last = order
            frame = frame.set_sorted(key, descending=descending, nulls_last=last)
        return frame

    return ScanFrame.source(fresh, data_schema, source)


def _auto_provider(paths, settings):
    from polars.io.cloud.credential_provider._builder import _init_credential_provider_builder

    cloud = [p for p in paths if p.startswith(("s3://", "gs://", "az://"))]
    if not cloud or len({p.split(":", 1)[0] for p in cloud}) > 1:
        return None
    try:
        builder = _init_credential_provider_builder("auto", cloud, settings, "scan_parquet")
        if builder is None:
            return None
        provider = builder.credential_provider_init()
        if hasattr(provider, "_can_use_as_provider") and not provider._can_use_as_provider():
            return None
        if provider is not None and cloud[0].startswith("s3://"):
            settings.pop("aws_profile", None)
            settings.pop("profile", None)
        if provider is not None and cloud[0].startswith("gs://"):
            settings.pop("token", None)
            settings.pop("bearer_token", None)
        return provider
    except Exception:
        raise ValueError("cloud credential initialization failed") from None


def _sources(source, storage_options, credential_provider, *, glob=True, table=False):
    sources = [source] if isinstance(source, (str, os.PathLike)) else list(source)
    paths = []
    directory = None
    remote = False
    for item in sources:
        path = os.fsdecode(item)
        if "://" in path and not path.startswith("file://"):
            remote = True
            if not table and path.endswith("/") and len(sources) == 1:
                directory = path
            paths.append(path.rstrip("/") if table else path)
            continue
        prefix = ""
        if path.startswith("file://"):
            parts = urlsplit(path)
            if parts.netloc not in ("", "localhost") or parts.query or parts.fragment:
                raise ValueError("expected a local file URL")
            path = unquote(parts.path)
            if path == parts.path:
                prefix = "file://" + parts.netloc
        if not table and os.path.isdir(path):
            if len(sources) == 1:
                directory = prefix + path
            paths.extend(sorted(prefix + p for p in globlib.iglob(
                os.path.join(globlib.escape(path), "**", "*"), recursive=True
            ) if os.path.isfile(p)))
        elif not table and glob and globlib.has_magic(path):
            paths.extend(sorted(
                prefix + str(Path(p)) for p in globlib.iglob(path, recursive=True) if os.path.isfile(p)
            ))
        else:
            paths.append(prefix + path)
    if not paths:
        raise FileNotFoundError("no matching files")
    if credential_provider not in ("auto", None) and not callable(credential_provider):
        raise TypeError("expected a callable credential_provider, 'auto' or None")
    namespace = None
    if remote:
        settings = {k.lower(): str(v).lower() if isinstance(v, bool) else str(v)
                    for k, v in (storage_options or {}).items()}
        if credential_provider == "auto":
            credential_provider = _auto_provider(paths, settings)
        namespace, paths = _native.expand(
            paths, settings, glob and not table, pl.thread_pool_size(), credential_provider
        )
    elif storage_options or credential_provider not in (None, "auto"):
        raise ValueError("storage options require remote files")
    return paths, directory, namespace


def _absolute(paths):
    return [p if "://" in p else str(Path(p).absolute()) for p in paths]


def _files(name, source, *, storage_options=None, credential_provider="auto", glob=True,
           snapshot=False, **options):
    paths, _, storage = _sources(source, storage_options, credential_provider,
                                 glob=glob, table=snapshot)
    return _scan(name, _absolute(paths), storage, **options)


def scan_parquet(
    source, *, n_rows=None, row_index_name=None, row_index_offset=0,
    hive_partitioning=None, glob=True, schema=None, hive_schema=None,
    storage_options=None, credential_provider="auto", include_file_paths=None,
    missing_columns="raise", extra_columns="raise", allow_missing_columns=_options.REMOVED,
):
    paths, directory, storage = _sources(source, storage_options, credential_provider, glob=glob)

    def bind(paths, constants=None):
        return _scan("parquet", _absolute(paths), storage, constants)

    return _options.scan_files(
        paths, bind, directory=directory, hive_partitioning=hive_partitioning,
        hive_schema=hive_schema, include_file_paths=include_file_paths,
        row_index_name=row_index_name, row_index_offset=row_index_offset,
        schema=schema, missing_columns=missing_columns, extra_columns=extra_columns,
        allow_missing_columns=allow_missing_columns, n_rows=n_rows,
    )


def scan_vortex(path, **options):
    return _files("vortex", path, **options)


def scan_arrow(path, **options):
    return _files("arrow", path, **options)


def scan_lance_file(path, **options):
    return _files("lance_file", path, **options)


def scan_lance(path, *, version=None, **options):
    return _files("lance", path, snapshot=True, version=version, **options)


def scan_iceberg(path, *, snapshot_id=None, ref=None, timestamp=None, **options):
    return _files("iceberg", path, snapshot=True, snapshot_id=snapshot_id, ref=ref,
                  timestamp=timestamp, **options)


def scan_duckdb(path, table, *, glob=None, **options):
    if glob is None:
        glob = not (isinstance(path, (str, os.PathLike)) and os.path.isfile(path))
    return _files("duckdb", path, table=table, glob=glob, **options)


def scan_delta(path, *, version=None, timestamp=None, **options):
    return _files("delta", path, snapshot=True, version=version, timestamp=timestamp, **options)
