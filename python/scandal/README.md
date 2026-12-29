# ScanDAL for Python Polars

Build from this directory in a virtual environment with Rust, maturin and Polars 2.2 installed.

```sh
maturin develop --release
python -m unittest discover -s tests
```

```python
import polars as pl
import scandal

orders = scandal.scan_parquet("orders/*.parquet")
totals = (
    orders.filter(pl.col("o_orderstatus") == "F")
    .group_by("o_custkey")
    .agg(pl.col("o_totalprice").sum())
    .collect(engine="streaming")
)
```

Each function returns a `pl.LazyFrame`. File scans accept a local path or a glob in lexical order. Python glob expansion can skip unreadable directories. Keep the inputs unchanged while using the frame.

| Source | Python call |
| --- | --- |
| Parquet | `scan_parquet(path)` |
| Vortex | `scan_vortex(path)` |
| Arrow IPC file | `scan_arrow(path)` |
| Lance data file | `scan_lance_file(path)` |
| Lance dataset | `scan_lance(path, version=None)` |
| Iceberg directory or metadata JSON | `scan_iceberg(path)` with at most one of `snapshot_id`, `ref` or `timestamp` (Unix milliseconds) |
| Delta Lake table | `scan_delta(path)` with an optional `version` or `timestamp` (Unix milliseconds) |
| Checkpointed DuckDB file | `scan_duckdb(path, table)` |

Set `POLARS_MAX_THREADS` before importing Polars. A shared scan pool follows the Polars pool size up to the available CPUs. Binding reads schema metadata. Collection reads data and transfers Arrow buffers to Polars using the PyCapsule interface. Output buffers come from Polars' own allocator, so dropping a frame returns memory the way Polars does. Both streaming and in-memory collection work through `register_io_source`.

Polars passes column names, a filter, a source prefix and a batch size hint. ScanDAL filters supported terms of row-local conjunctions. Polars applies the residual expression. An unfiltered `select(pl.len())` projects no data columns. Aggregations, sorting and joins stay in Polars. See the [host guide](../../docs/HOSTS.md) for details.
