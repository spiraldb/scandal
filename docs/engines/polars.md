# ScanDAL in Polars

Building `scandal` requires Rust 1.95+, `protoc`, `maturin>=1.10,<2`, Python 3.10+, and `polars>=2.2` ([Quickstart](../quickstart.md)). Run the build from the checkout root inside an active virtual environment:

```bash
(cd python/scandal && maturin develop --release)
```

Create a five-column `orders.parquet` file, inspect the plan, and run the scan:

```python
from datetime import date
import polars as pl
import scandal

pl.DataFrame({
    "day": [date(2026, 3, 14)] * 3,
    "status": ["refunded", "paid", "refunded"],
    "customer": ["alice", "bob", "carol"],
    "amount": [42, 80, 19],
    "note": ["damaged", "ok", "late"],
}).write_parquet("orders.parquet")

orders = scandal.scan_parquet("orders.parquet")
q = (
    orders.filter((pl.col("day") == date(2026, 3, 14)) & (pl.col("status") == "refunded"))
    .select("customer", "amount")
)
print(q.explain())
print(q.collect(engine="streaming"))
```

Pass a directory or glob such as `"orders/*.parquet"` to scan multiple files. An empty glob raises `FileNotFoundError`.

To enable ScanDAL's opt-in plan rewrites, switch collection to `scandal.collect(q, engine="streaming")`.

## Seeing what was pushed down

For the five-column `orders.parquet` query above, `q.explain()` prints:

```text
simple π 2/2 ["customer", "amount"]
  PYTHON[ScanDAL] SCAN []
  PROJECT 4/6 COLUMNS
  SELECTION: (col("day") == 2026-03-14) & (col("status") == "refunded")
  INFO: parquet
```

| Plan marker | Meaning |
| --- | --- |
| `PYTHON[ScanDAL] SCAN []` with `INFO: parquet` | ScanDAL owns the scan |
| `PYTHON SCAN []` | Per-file schema alignment |
| `PROJECT 4/6 COLUMNS` | Four requested fields of six |
| `SELECTION: ...` | Filter handed off to ScanDAL |
| `FILTER` above scan | Filter kept in Polars |
| `SLICE: Positive { offset: 0, len: 20 }` | Unfiltered `.head(20)` |
| `hint.sorted(...)` | Proven global file order |
| `SEMI JOIN` below `INNER JOIN` | Semi-join push-through |

Plain `PYTHON SCAN []` means `scan_parquet` switched to per-file schema alignment. It scans one file at a time with no plan rewrites.

In `PROJECT 4/6 COLUMNS`, the four requested fields are the two outputs (`customer`, `amount`) and the two filter inputs (`day`, `status`). The six available fields are your five data columns plus a private null height column. Only an unfiltered row count, such as `orders.select(pl.len())`, requests that height column alone and prints `PROJECT 1/6 COLUMNS`. That query reads zero data columns.

`SELECTION:` is the filter Polars hands off to ScanDAL. At collection time, ScanDAL evaluates supported `&` terms and leaves the rest for Polars.

`hint.sorted(...)` appears only on eligible file scans whose bound plan proves a global leading order. Semi-join push-through appears in `explain()` because it rewrites inside `.join()`.

`explain()` cannot verify collection-time work. It hides residual filter splits, filter-only column omission, Top-N, integer join key transfer, and `scandal.collect` rewrites. The `scandal` package exposes no public scan counters or logging.

## What reaches the scan

Operators reach ScanDAL through Polars' scan request, automatic adapter work on `q.collect(...)` or `.join()`, or explicit calls to `scandal.collect` ([`_engine.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_engine.py)). See [Polars pushdown reference](../reference/polars-pushdown.md) for conditions and supported expressions.

| Operator | Path |
| --- | --- |
| Row-local `&` filters | Polars scan request |
| Column pruning | Polars scan request |
| Unfiltered `head(n)` | Polars scan request |
| Filter-only column omission | Automatic (`q.collect`) |
| Top-N and grouped Top-N | Automatic (`q.collect`) |
| Integer join key [runtime filter](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") | Automatic (`q.collect`) |
| Semi-join push-through below inner join | Automatic (`.join()`) |
| Computed `select` and `with_columns` | `scandal.collect` |
| `slice` with a filter or nonzero offset | `scandal.collect` |
| Literal `gather` | `scandal.collect` |
| Single-column `explode` | `scandal.collect` |
| Scalar and partial `group_by` aggregates | `scandal.collect` |
| Semi-join build bounds | `scandal.collect` |

Automatic Top-N skips plans with joins. Literal `gather` requires unfiltered file scans and known row positions. Semi-join build bounds cover integer, float, and string keys when integer key transfer does not already link the scans. See [Runtime filters](../internals/runtime-filters.md) and [Aggregates](../internals/aggregates.md) for execution details.

Use `scandal.collect(q, engine="streaming")` or `scandal.StreamingEngine()` for streaming execution. Opt-in replacements under streaming rewrite only whole plans rooted at a matching operator. Automatic integer join filters can still reach scan inputs inside streaming plans.

Use `scandal.collect(q, engine="in-memory")` or `scandal.InMemoryEngine()` to also replace matching subtrees under joins or other operators. In-memory execution can materialize each matching branch.

Collection-time rewrites check Polars' internal IR visitor version `(16, 2)`, not the package version. Polars 2.2 provides visitor `(16, 2)`. On another visitor version, collection-time rewrites turn off silently. Polars scan requests and semi-join push-through in `.join()` still run.

Automatic Top-N and integer join key transfer skip `background=True`, `post_opt_callback`, and custom engines. Collect synchronously on Polars' local engines or with `scandal.collect`.

`pl.align_frames` rejects a mix of ScanDAL and plain Polars lazy frames. Call `q.as_polars()` first to unwrap a ScanDAL frame. Unwrapping skips automatic rewrites on `.collect()`, while `scandal.collect` still runs opt-in rewrites on matching plans.

## When a query gets slower

Build identical queries from `pl.scan_parquet(...)` and `scandal.scan_parquet(...)` over the same files. Compare their `explain()` output and timings across native `pl.scan_parquet`, ScanDAL `q.collect(engine="streaming")`, and `scandal.collect(q, engine="streaming")`.

Check the scan label and any `FILTER` node above the scan first.

| Symptom | Next check |
| --- | --- |
| Plan shows `PYTHON SCAN []` | Remove unneeded schema overrides |
| Plan shows `FILTER` above scan | Simplify or move the unpushed filter |
| `q._ldf.visit().version() != (16, 2)` | Check the Polars version |
| `scandal.collect` beats `q.collect` | Check for an opt-in operator |
| Join is slower on both ScanDAL runs | Compare join order with `pl.scan_parquet` |
| Filtered scan or Top-N is slower | Check for a pushdown blocker |

Passing `schema`, `missing_columns="insert"`, or `extra_columns="ignore"` forces `PYTHON SCAN []` alignment even when all files have the same schema. Remove unnecessary overrides when files already match. If schemas genuinely differ, unify them or use Iceberg, Delta, or Lance.

Polars' plugin hook has no statistics callback, so Polars orders joins without ScanDAL row estimates. Compare join order against `pl.scan_parquet(...).explain()`. Check the integer key transfer conditions in [Polars pushdown reference](../reference/polars-pushdown.md).

When `scandal.collect` is faster than `q.collect`, check [What reaches the scan](#what-reaches-the-scan) to confirm an opt-in operator applies. If a matching branch sits under a join, test `scandal.collect(q, engine="in-memory")` when materializing that branch fits.

An unsupported filter before a rewrite can block pushdown. For example, a `str.contains` filter before `.sort(...).head(...)` blocks Top-N pushdown. Setting `POLARS_REGEX_SIZE_LIMIT` also keeps `str.contains` in Polars. Check that `.as_polars()`, `background=True`, `post_opt_callback`, or a custom engine did not bypass ScanDAL's hook.

## Tables on object storage

All scans accept local paths and `file://`, `s3://`, `gs://`, `az://`, or `http(s)://` URLs. URLs reject embedded credentials, `?`, and `#`. Remote tables require metadata, manifests, and data files under one storage authority, meaning the same scheme and bucket or host. They cannot reference local paths.

Pass lowercased `object_store` keys and `max_retries` in `storage_options` ([`files.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/files.rs)). Cloud clients read `AWS_*`, `GOOGLE_*`, and `AZURE_*` environment variables when not overridden. `credential_provider` defaults to `"auto"`, which uses Polars' cloud credential builder for S3, GCS, and Azure. Pass `None` to disable it, or a callable returning `(dict, expiry_unix_secs)`.

End remote file directories with `/`. Set `glob=False` to match literal `*` or `[` characters. HTTP listings require WebDAV.

ScanDAL has no catalog client, so pass a table storage location directly. See [Supported formats, tables and engines](../support.md) for Iceberg, Delta, and Lance version and delete limits.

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

`scan_iceberg` discovers the metadata file under `metadata/`, then selects the snapshot for `ref="main"`. `print` displays the customer totals returned by `scandal.collect`.

For S3-compatible endpoints, set `"aws_endpoint"` inside `storage_options`. Add `"aws_allow_http": "true"` only for an `http://` endpoint, as in `storage_options={"aws_endpoint": "http://localhost:9000", "aws_allow_http": "true", "aws_region": "us-east-1"}`.

| Table format | Accepted location | Example |
| --- | --- | --- |
| Iceberg | Root with `metadata/` | `s3://warehouse/orders` |
| Iceberg | Exact `.json` or `.json.gz` file | `s3://warehouse/orders/metadata/v2.metadata.json` |
| Delta Lake | Root with `_delta_log/` | `s3://warehouse/orders` |
| Lance | Root with `_versions/` | `s3://warehouse/orders.lance` |

When opening an Iceberg root, `version-hint.text` selects a version that must still have one matching `*.metadata.json[.gz]` file. Without a hint file, the highest numeric version must be unique. Pass the exact metadata file path when discovery is ambiguous.

## Settings

All `scan_*` functions ([`__init__.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/__init__.py)) return a lazy frame. File scans expand directories and globs lexically. Table scans take one path and never expand globs. They accept at most one snapshot selector.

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
| `schema`, `missing_columns`, `extra_columns` (`scan_parquet`) | `None`, `"raise"`, `"raise"` | Override schema, fill, or ignore |
| `scandal.collect(q, engine=...)` | `"auto"` | `"auto"`, `"streaming"`, `"in-memory"` |
| `pl.Config(engine_affinity=...)` | Polars default | Default ScanDAL engine |
| `POLARS_MAX_THREADS` (env) | Unset | Cap worker pools |
| `POLARS_REGEX_SIZE_LIMIT` (env) | Unset | Keep `str.contains` in Polars |

`glob=False` disables wildcard matching on file scans, while directories still expand. `scan_duckdb` defaults `glob` to `None`, which infers `False` for a single existing local file path and `True` otherwise.

When `hive_partitioning` is `None`, `scan_parquet` enables Hive parsing for a single directory or when `hive_schema` is set. `missing_columns="insert"` fills missing columns with nulls, and `extra_columns="ignore"` drops unlisted columns. Pass `scandal.StreamingEngine()` or `scandal.InMemoryEngine()` to `pl.Config(engine_affinity=...)`. Set `POLARS_MAX_THREADS` before importing Polars.

**Threads.** ScanDAL sizes separate local and remote Tokio [worker](../reference/glossary.md#worker "One of the host's threads while it works for a scan.") pools once on first use ([`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs)). Each pool uses `min(pl.thread_pool_size(), available CPUs)` threads.

**Working memory.** Scans share a soft 1 GiB working memory budget that cannot be configured from Python ([Memory](../internals/memory.md)). Value buffers come from Polars' allocator and export compatible Arrow buffers zero-copy. Dropping one `DataFrame` need not release buffers still shared by other slices or views.

**Metadata cache.** Local scans share one 1 GiB cache for footers, indexes, and dictionaries ([Caching](../internals/caching.md)). Each remote binding keeps its own 1 GiB cache to isolate credentials and endpoints. Per-file schema alignment can bind each file separately.

## Limits

ScanDAL checks local files whose versions it has pinned before reading and at EOF. Modifying a pinned local file after opening a scan fails the next read or validation, while unopened middle files are not pinned yet. Open a new scan after local updates, or use Iceberg, Delta, or Lance snapshots.

ScanDAL is read-only. Write output with Polars' `write_*` or `sink_*` methods. See [Supported formats, tables and engines](../support.md) for format limits.
