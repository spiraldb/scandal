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

Each function returns a subclass of `pl.LazyFrame`. For `pl.align_frames`
with a native frame, use `orders.as_polars()` to share the plan as the exact
Polars class. A semi-join on a payload column can filter one input of an
unordered, unvalidated inner join before matching the two scans.

File scans accept a path or a sequence in input order. Directories and globs
expand in lexical order. Use a trailing slash for a remote directory and
`glob=False` for literal paths. Remote URLs reject queries and fragments, including
`?` wildcards. Python glob expansion can skip unreadable
directories. Keep inputs unchanged while using the frame.

Local paths, `file://`, `s3://`, `gs://`, `az://` and HTTP(S) use the same
scan functions. HTTP servers must support byte ranges and need WebDAV for
listings. A table takes one root with its metadata and files on the same
storage authority. Pass object_store client options as `storage_options`.
Cloud clients use the environment by default or a Polars-style
`credential_provider` callable returning a credential dictionary and an
optional Unix expiry in seconds. Supply credentials separately from URLs.
Embedded authentication, URL queries and fragments are rejected.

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

Set `POLARS_MAX_THREADS` before importing Polars. Separate local and network pools each follow the Polars pool size up to the available CPUs. Binding reads schema metadata. Collection reads data and transfers Arrow buffers to Polars using the PyCapsule interface. Retained reads and output buffers come from Polars' own allocator, so dropping a frame returns memory the way Polars does. Both streaming and in-memory collection use the Polars Python IO plugin.

`scan_parquet` accepts `hive_partitioning`, `hive_schema`, `include_file_paths`,
`row_index_name`, `row_index_offset`, `n_rows`, `schema`, `missing_columns`
and `extra_columns`. A single directory enables Hive parsing by default.
Polars parses partition values and numbers rows across the listing.
ScanDAL binds path and partition constants as file statistics. Explicit schema
alignment and stored partition overrides scan one file at a time. For changing
schemas use `missing_columns="insert"` or `extra_columns="ignore"`.
Polars 2.2 rejects the removed `allow_missing_columns` argument.

Polars passes column names, a filter, a source prefix and a batch size hint. ScanDAL filters supported terms of row-local conjunctions. Polars applies the residual expression. An unfiltered `select(pl.len())` projects no data columns. ScanDAL sets a sorted hint only when the bound input proves a compatible order.

## Push operations into the scan

On ordinary synchronous `collect()` and the ScanDAL engines, a finished scan
can give other scans a set or range of matching integer keys. This works on
unchanged, same-type keys up to 64 bits in unvalidated inner, semi, left,
right and anti joins. No scan waits for another. Polars checks every match
and preserves the requested order. Each collection has its own filters.
Using `as_polars()` bypasses this rule.

Ordinary `lf.collect()` recognizes a sliced sort over a scan, including
`sort(...).head(n)`, `top_k` and `bottom_k`. The frame must retain the
ScanDAL subclass. For the full set of rules, use `scandal.collect` for one
query or select a ScanDAL engine for a scope.
The package leaves Polars' default engine alone.

```python
top = orders.sort("o_totalprice", "o_orderkey", descending=[True, False]).head(100)
result = top.collect(engine="streaming")

with pl.Config(engine_affinity=scandal.StreamingEngine()):
    result = top.collect()
    counts = orders.group_by("o_orderstatus").agg(pl.len()).collect()
```

Both local engines use the optimized plan exposed by Polars 2.2. Streaming and
`scandal.collect(lf)` recognize whole plans. `scandal.collect(lf, engine="in-memory")`
or `lf.collect(engine=scandal.InMemoryEngine())` can also replace a subtree
under other Polars operations. Each such replacement materializes a DataFrame.
The engines support synchronous collection. A plan built by a Polars function
that returns the base class can still use `scandal.collect`.

* A sliced sort ranks candidates in ScanDAL. Polars applies the final sort and
  slice, including stable ties when requested.
* Scalar and unordered grouped reductions support `len`, `count`, integer
  `sum`, `min` and `max` over supported expressions. Polars merges partials.
  Floating and decimal sums and ordered grouping stay in Polars.
* ScanDAL can emit row-local comparisons, null tests and same-type arithmetic
  (`+`, `-`, `*`), stop after a filtered prefix and expand one list with
  `explode`. Preserving empty lists alone stays in Polars.
* Semi-joins with visible build keys can pass range hints to the probe scan.
  Polars checks the matches.
* `orders.gather([12, 3, 12])` can read those positions directly when physical
  positions equal visible row numbers. Gaps, filters and invalid indices
  require Polars' own indexing semantics.

The optimizer, and the join and Top-N pushdowns of ordinary `collect()`, use a
private versioned visitor. Unsupported plans and visitor versions fall back to
Polars, with the same results but slower joins and ranked queries. See [ScanDAL in Polars](../../docs/engines/polars.md).
