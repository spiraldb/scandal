# ScanDAL in Polars

Build the `scandal` Python extension from [Quickstart](../quickstart.md). See [Contributing](../reference/contributing.md) for full workspace prerequisites.

Using the four-column `orders.parquet` file (`day`, `status`, `customer`, `amount`) from [Quickstart](../quickstart.md), inspect the plan and collect on Polars' streaming engine:

```python
from datetime import date
import polars as pl
import scandal

orders = scandal.scan_parquet("orders.parquet")
q = (
    orders.filter((pl.col("day") == date(2026, 3, 14)) & (pl.col("status") == "refunded"))
    .select("customer", "amount")
)
print(q.explain())
print(q.collect(engine="streaming"))
```

Pass a directory or glob such as `"orders/*.parquet"` to scan multiple files. An empty glob raises `FileNotFoundError`. Switch to `scandal.collect(q, engine="streaming")` to enable ScanDAL's opt-in plan rewrites.

## Seeing what was pushed down

For the query above, `q.explain()` prints:

```text
simple π 2/2 ["customer", "amount"]
  PYTHON[ScanDAL] SCAN []
  PROJECT 4/5 COLUMNS
  SELECTION: (col("day") == 2026-03-14) & (col("status") == "refunded")
  INFO: parquet
```

| Plan marker | Meaning |
| --- | --- |
| `PYTHON[ScanDAL] SCAN []` with `INFO: parquet` | ScanDAL owns the scan |
| `PYTHON SCAN []` | Per-file schema alignment, one file at a time with no rewrites |
| `PROJECT 4/5 COLUMNS` | Four requested fields of five |
| `SELECTION: ...` | Filter offered to ScanDAL without showing which `&` terms bind |
| `FILTER` above scan | Filter Polars kept above the scan |
| `SLICE: Positive { offset: 0, len: 20 }` | Unfiltered `.head(20)` |
| `hint.sorted(...)` | Proven global leading file order |
| `SEMI JOIN` below `INNER JOIN` | Semi-join push-through from `.join()` |

In `PROJECT 4/5 COLUMNS`, the four requested fields are the two outputs (`customer`, `amount`) and the two filter inputs (`day`, `status`). The five available fields are the four data columns plus a private null height column. An unfiltered row count such as `orders.select(pl.len())` requests that height column alone (`PROJECT 1/5 COLUMNS`) and decodes zero physical columns.

For a mixed predicate, distinguish three stages: **offered** terms appear in `SELECTION:`, **executed** `&` terms bind and evaluate inside ScanDAL, and **rechecked** residual terms run in Polars after the scan. If a residual term can raise an error, ScanDAL keeps rejected rows masked so Polars evaluates that residual first.

`explain()` cannot verify collection-time work. It hides which `&` terms bound inside ScanDAL, filter-only column omission, Top-N, integer join key transfer, and `scandal.collect` rewrites. The `scandal` package exposes no public scan counters or logging.

## What reaches the scan

Operators reach ScanDAL through Polars' scan request, automatic adapter work on `.join()` or `q.collect(...)`, or explicit calls to `scandal.collect` ([`_engine.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_engine.py)). See [Polars pushdown reference](../reference/polars-pushdown.md) for conditions, exceptions, and supported expressions.

| Operator | Path |
| --- | --- |
| Row-local `&` filters, column pruning, unfiltered `head(n)` | Polars scan request |
| Semi-join push-through below inner join | Automatic (`.join()`) |
| Filter-only column omission | Automatic (`q.collect`) |
| Top-N and grouped Top-N | Automatic (`q.collect`) |
| Grouped aggregates under a sliced column-name sort | Automatic (`q.collect`) |
| Integer join key [runtime filter](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") | Automatic (`q.collect`) |
| Computed `select` and `with_columns` | `scandal.collect` |
| `slice` with a filter or non-zero offset | `scandal.collect` |
| Literal `gather` | `scandal.collect` |
| Single-column `explode` | `scandal.collect` |
| Standalone scalar and `group_by` aggregates | `scandal.collect` |
| Semi-join build bounds | `scandal.collect` |

Automatic Top-N skips plans with joins, and an eligible unordered `group_by` under a sliced column-name sort aggregates on ordinary `q.collect(...)` even when sorting by a measure. Literal `gather` requires unfiltered file scans with known row positions. Semi-join build bounds cover integer, float, and string keys when integer join key transfer does not already link the scans ([Runtime filters](../internals/runtime-filters.md), [Aggregates](../internals/aggregates.md)).

Choose between two opt-in collection modes, directly or through `pl.Config(engine_affinity=...)`:

- `scandal.collect(q, engine="streaming")` or `scandal.StreamingEngine()`: rewrites whole plans rooted at a matching operator. Automatic integer join filters can still reach scan inputs inside streaming plans.
- `scandal.collect(q, engine="in-memory")` or `scandal.InMemoryEngine()`: also rewrites matching subtrees under joins or other operators, materializing each rewritten branch.

Collection-time rewrites check Polars' internal IR visitor version `(16, 2)` (provided by Polars 2.2), not the package version. On another visitor version they turn off silently, while Polars scan requests and semi-join push-through in `.join()` still run. Automatic rewrites also skip `background=True`, `post_opt_callback`, and custom engines.

`pl.align_frames` rejects a mix of ScanDAL and plain Polars lazy frames. Call `q.as_polars()` first to unwrap a ScanDAL frame. Unwrapping skips automatic rewrites on `.collect()`, while `scandal.collect` still runs opt-in rewrites on matching plans.

## When a query gets slower

Compare identical queries built from `pl.scan_parquet(...)` and `scandal.scan_parquet(...)` across native Polars, `q.collect(engine="streaming")`, and `scandal.collect(q, engine="streaming")`. Check these four items in order:

1. **Scan label.** Plain `PYTHON SCAN []` means `scan_parquet` switched to per-file schema alignment, which disables rewrites. Passing `schema`, `missing_columns="insert"`, or `extra_columns="ignore"` forces alignment even when files match. Remove unneeded overrides, or unify schemas with Iceberg, Delta, or Lance.
2. **Visitor version and bypasses.** Confirm `q._ldf.visit().version() == (16, 2)`, and check that `.as_polars()`, `background=True`, `post_opt_callback`, or a custom engine did not bypass ScanDAL's collection hook.
3. **Residual filters.** A `FILTER` node above the scan kept a predicate in Polars. Even a filter pushed into `SELECTION:` blocks collection rewrites such as Top-N if it falls outside the smaller [rewrite expression set](../reference/polars-pushdown.md#rewrite-expressions), such as `str.len_bytes` or any `str.contains` call when `POLARS_REGEX_SIZE_LIMIT` is set.
4. **Engine mode and join order.** If `scandal.collect` beats `q.collect`, an opt-in operator applied. For a matching branch under a join, test `scandal.collect(q, engine="in-memory")` when materializing that branch fits. Because Polars 2.2.0 hardcodes `file_info.stats.rows` to `ScanStats::unknown()` for `PythonScan`/`ExternalReaderBuilder` in `polars-plan` and sets `ScanFlags::SKIPS_BATCHES_BY_STATISTICS` only for `FileScanIR::Parquet`, Polars cannot emit `BUILD SIDE` hints or `dynamic_predicate()` `KeyBitset` filters on custom scans, and orders joins without ScanDAL row estimates. Compare join order against `pl.scan_parquet(...).explain()` and check [Join key pruning](../reference/polars-pushdown.md#join-key-pruning).

## Tables on object storage

All scans accept local paths and `file://`, `s3://`, `gs://`, `az://`, or `http(s)://` URLs. URLs reject embedded credentials, `?`, and `#`. Remote tables require metadata, manifests, and data files under one storage authority, meaning the same scheme and bucket or host, and cannot reference local paths.

Pass lowercased `object_store` keys and `max_retries` in `storage_options` ([`files.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/files.rs)). Cloud clients read `AWS_*`, `GOOGLE_*`, and `AZURE_*` environment variables when not overridden. `credential_provider` defaults to `"auto"`, using Polars' cloud credential builder for S3, GCS, and Azure. Pass `None` to disable it, or a callable returning `(dict, expiry_unix_secs)`. End remote file directories with `/`, set `glob=False` to match literal `*` or `[`, and note that HTTP listings require WebDAV.

ScanDAL has no catalog client, so pass a table storage location directly. See [What is supported](../support.md) for accepted table locations, Iceberg metadata discovery, version limits, and deletes.

```python
import polars as pl
import scandal

remote_orders = scandal.scan_iceberg(
    "s3://warehouse/orders",
    ref="main",
    storage_options={"aws_region": "us-east-1"},
)
totals = (
    remote_orders.filter(pl.col("status") == "refunded")
    .group_by("customer")
    .agg(pl.col("amount").sum())
)
print(scandal.collect(totals, engine="streaming"))
```

For S3-compatible endpoints, set `"aws_endpoint"` in `storage_options`, and add `"aws_allow_http": "true"` only for `http://` endpoints.

## Settings

All `scan_*` functions ([`__init__.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/__init__.py)) return a lazy frame. File scans expand directories and globs lexically. Table scans take one path, never expand globs, and accept at most one snapshot selector.

| Function | Format | Main arguments |
| --- | --- | --- |
| `scan_parquet` | Parquet | `glob=True`, file options below |
| `scan_vortex`, `scan_arrow`, `scan_lance_file` | Vortex, Arrow IPC, Lance file | `glob=True` |
| `scan_duckdb` | DuckDB file | `table`, `glob=None` |
| `scan_iceberg` | Iceberg | `snapshot_id`, `ref`, `timestamp` (ms) |
| `scan_delta` | Delta Lake | `version`, `timestamp` (ms) |
| `scan_lance` | Lance table | `version` |

| Setting | Default | Effect |
| --- | --- | --- |
| `glob` (file scans) | `True` | Expand wildcards |
| `storage_options` (`scan_*`) | `None` | `object_store` keys and `max_retries` |
| `credential_provider` (`scan_*`) | `"auto"` | `"auto"`, `None`, or callable |
| `n_rows` (`scan_parquet`) | `None` | Pre-filter row cap |
| `row_index_name`, `row_index_offset` (`scan_parquet`) | `None`, `0` | Global row index column |
| `hive_partitioning`, `hive_schema` (`scan_parquet`) | `None`, `None` | Auto-detect Hive path columns |
| `include_file_paths` (`scan_parquet`) | `None` | Source path column |
| `schema`, `missing_columns`, `extra_columns` (`scan_parquet`) | `None`, `"raise"`, `"raise"` | Override schema, fill with nulls (`"insert"`), or drop unlisted (`"ignore"`) |
| `scandal.collect(q, engine=...)` | `"auto"` | `"auto"`, `"streaming"`, `"in-memory"` |
| `pl.Config(engine_affinity=...)` | Polars default | Default ScanDAL engine |
| `POLARS_MAX_THREADS` (env) | Unset | Cap worker pools (set before importing Polars) |
| `POLARS_REGEX_SIZE_LIMIT` (env) | Unset | Keep `str.contains` in Polars |

`glob=False` disables wildcard matching on file scans while still expanding directories. `scan_duckdb` defaults `glob` to `None`, inferring `False` for one existing local file and `True` otherwise. When `hive_partitioning` is `None`, `scan_parquet` enables Hive parsing for a single directory or when `hive_schema` is set.

**Threads.** ScanDAL sizes separate local and remote Tokio worker pools once on first use at `min(pl.thread_pool_size(), available CPUs)` threads ([`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs)).

**Working memory.** Scans share an unconfigurable soft 1 GiB working budget. Value buffers come from Polars' allocator and export compatible Arrow buffers zero-copy ([Memory](../internals/memory.md)).

**Metadata cache.** Local scans share one 1 GiB cache for footers, indexes, and dictionaries ([Caching](../internals/caching.md)). Each remote binding keeps its own 1 GiB cache to isolate credentials and endpoints. Per-file schema alignment can bind each file separately.

## Limits

ScanDAL validates pinned local files before reading and at EOF. Modifying a pinned local file after opening fails the next read or validation, while unopened middle files are not pinned yet. Open a new scan after local updates, or use Iceberg, Delta, or Lance snapshots.

ScanDAL is read-only. Write output with Polars' `write_*` or `sink_*` methods. See [What is supported](../support.md) for format limits.
