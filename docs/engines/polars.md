# ScanDAL in Polars

The `scandal` package registers ScanDAL as a lazy scan source for Polars 2.2. Each scan returns a `ScanFrame` (a subclass of `pl.LazyFrame`), reading Parquet, Vortex, Arrow IPC, Lance, DuckDB files, Iceberg, and Delta Lake on both Polars engines.

## Using ScanDAL

Replace `pl.scan_parquet` with `scandal.scan_parquet` and write normal Polars queries:

```python
from datetime import date
import polars as pl
import scandal

orders = scandal.scan_parquet("s3://warehouse/orders/*.parquet")

refunds = (
    orders.filter((pl.col("day") == date(2026, 3, 14)) & (pl.col("status") == "refunded"))
    .select("customer", "amount")
    .collect(engine="streaming")
)

top = (
    orders.filter(pl.col("status") == "refunded")
    .group_by("customer")
    .agg(pl.len().alias("n"), pl.col("amount").max())
    .sort("amount", descending=True)
    .head(20)
)
result = scandal.collect(top, engine="streaming")

with pl.Config(engine_affinity=scandal.StreamingEngine()):
    counts = orders.group_by("status").agg(pl.len()).collect()
```

| Source | Call | Extra arguments |
| --- | --- | --- |
| Parquet | `scan_parquet(source, ...)` | Polars file options (below) |
| Vortex / Arrow / Lance | `scan_vortex`, `scan_arrow`, `scan_lance_file` | `glob` |
| DuckDB | `scan_duckdb(path, table, ...)` | `table`, `glob` |
| Lance table | `scan_lance(path, ...)` | `version` |
| Iceberg / Delta | `scan_iceberg`, `scan_delta` | `snapshot_id`/`ref`/`timestamp` (Iceberg); `version`/`timestamp` (Delta, Unix ms) |

All scans take `storage_options`, `credential_provider` (`"auto"`, `None`, or a callable), and local, `file://`, `s3://`, `gs://`, `az://`, or `http(s)://` paths. Directories and globs expand lexically; pass `/` for remote directories and `glob=False` for literal wildcards. HTTP listings need WebDAV; embedded credentials, `?`, and `#` fail.

`scan_parquet` adds `n_rows`, `row_index_name`, `row_index_offset`, `hive_partitioning` (default on for a directory or `hive_schema`), `hive_schema`, `include_file_paths`, `schema`, `missing_columns` (`"raise"`/`"insert"`), and `extra_columns` (`"raise"`/`"ignore"`). Partitions and paths bind as per-file constants; explicit `schema`, `missing_columns="insert"`, `extra_columns="ignore"`, differing endpoint schemas, or stored Hive columns switch to lazy per-file alignment. `allow_missing_columns` raises `ArgumentRemovedError`.

`ScanFrame` leaves Polars untouched. Call `orders.as_polars()` for APIs like `pl.align_frames` requiring the exact `pl.LazyFrame` class; that skips `ScanFrame.collect`, though `scandal.collect(lf)` still rewrites the plan.

## How a scan runs

Both engines pull serially from one Python generator per scan: base scans use `LazyFrame._scan_python_function` with a [`Source`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_joins.py) callback, and rewritten scans use `polars.io.plugins.register_io_source`.

[`Host`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) owns `scandal-local` and `scandal-remote` Tokio pools, each sized to `min(pl.thread_pool_size(), CPUs)` (set `POLARS_MAX_THREADS` before importing Polars). Scans share a 1 GiB memory bank (`Config::DEFAULT_MEMORY`) and local metadata store; remote bindings get per-client stores. Workers release the GIL (`py.detach`) and export concurrently (one pending batch per seat). Value buffers allocate from `polars.polars._allocator` and cross via Arrow C Data/Stream zero-copy when types match. [`Batches`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) restores order, checks local file identities before and after execution (including metadata-only scans), and cancels on drop.

Local scans run positional reads up to worker count; remote scans share a `ReaderQueue` and size concurrency and coalescing from measured transfers ([I/O scheduling](../internals/io.md)). Given `batch_size`, `take_group` groups Arrow chunks into one stream and slices oversized batches zero-copy (`iter_slices`); early-stopping consumers wait only up to rows already taken, while join producers wait for the full hint.

ScanDAL prepends and drops a `Null` column (`__scandal_height`) so `select(pl.len())` projects zero physical columns. When a file listing proves one leading sort order across the plan (non-nested, canonical order for floats, explicit null order or zero-null proof), ScanDAL calls `set_sorted`.

| Entry point | Engine | Hook | Scope |
| --- | --- | --- | --- |
| `lf.collect(...)` on `ScanFrame` | `auto`, `streaming`, `in-memory` | IO plugin + `visit()` | Filters, projections, Top-N, integer join keys, filter-only omission |
| `StreamingEngine()` / `scandal.collect(..., engine="streaming")` | Streaming | `visit()` at root | All pushdowns on whole plans; stays streaming |
| `InMemoryEngine()` / `scandal.collect(..., engine="in-memory")` | In-memory | `post_opt_callback` (`set_udf`) | All pushdowns on matching subtrees; materializes each `DataFrame` |

`scandal.collect(lf)` (`engine="auto"`) wires join advice and tries a root rewrite before `lf.collect(engine="auto")`. Streaming cannot replace an interior subtree, so interior rewrites require `InMemoryEngine`.

## Pushdowns

Each rule gives what it matches, the plan before and after, and when it declines. ScanDAL's [evidence lattice](../internals/evidence.md) and [cost model](../internals/cost.md) apply to all pushed filters and hints; every IR rule requires visitor version `(16, 2)`.

Opt-in IR rules ([`_optimizer.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_optimizer.py)) accept a smaller expression subset than IO filters: columns, finite scalars (`str`, `int`, `bool`, `float`), same-type `+`/`-`/`*`, comparisons, `&`/`|`, and unary `is_null`/`is_not_null`/`is_nan`/`is_not_nan`/`not`.

### Filters

Matches top-level `&` conjunctions passed to the IO plugin on every scan.

Before and after: [`predicate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/predicate.rs) lowers supported row-local conjuncts into `Query.filter`; Polars runs residuals per batch (or over concatenated output for windows/reductions).

| Category | Supported in IO filters |
| --- | --- |
| Logic / nulls | `&`, `\|`, `~`, `is_null`, `is_not_null`, `is_nan`, `is_not_nan` |
| Comparisons / sets | `==`, `!=`, `<`, `<=`, `>`, `>=` (canonical `NaN`, equal signed zeros; exact stored-scale decimals through precision 38), `is_between`, `is_in` (literal `Series`/imploded list, `nulls_equal`) |
| Values / strings | `struct.field`, total numeric/boolean casts, same-type `+`/`-`/`*`, `starts_with`, `ends_with`, literal and valid Rust regex `contains` (`LIKE` or worker regex with literal prefilter when `POLARS_REGEX_SIZE_LIMIT` is unset) |
| Temporal | Coarser time-unit casts, `Date` conversion finer than ms, `convert_time_zone`, calendar parts |

Declines: unsupported terms stay in Polars. If a residual may fail (strict parsing, division) or `n_rows` hits a sparse multi-file/table scan, ScanDAL projects `__scandal_mask`, lets Polars evaluate residuals on all rows, and filters afterward.

### Projections

Matches single-use scans under `SimpleProjection` (fully bound filter, no `n_rows`) to omit filter-only columns, and `select`/`with_columns` over a scan under opt-in engines.

Before and after: `orders.filter(pl.col("status") == "refunded").select("customer", "amount")` checks `"status"` against file schemas, omits it from Arrow, and null-fills until dropped; `orders.select("customer", (pl.col("amount") * 2).alias("doubled"))` lowers to `Emit::Project`.

Declines: omission declines on shared scans, residuals, or `n_rows`; computed projection declines on pure-literal `select`, schema mismatches, or expressions outside the optimizer subset.

### Slices and gather

Matches `head`/`slice` (unfiltered `head` via IO `n_rows`; `slice` under opt-in engines) and literal `gather` over a scan under opt-in engines ([`pushdown.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/pushdown.rs)).

Before and after: unfiltered dense `orders.slice(-100, 20)` lowers to a physical `RowSet`; filtered `orders.filter(...).slice(50, 20)` (`offset >= 0`) lowers to `Wanted::First(70)` plus `.slice(50, 20)`; unfiltered dense `orders.gather([42, 7, 42])` lowers to `Gather` (`Job::Take`).

Declines: `Slice` declines negative offsets when filtered, on tables, or on non-dense files; `Gather` declines on tables, filtered scans, out-of-bounds indices (`null_on_oob=True`), negative indices on non-dense plans, scalar `gather`, duplicate columns, or differing index lists ([Row positions and gather](../internals/positions.md)).

### Explode

Matches single-column `explode(col, empty_as_null=..., keep_nulls=...)` over a scan under opt-in engines.

Before and after: lowers to `Emit::Unnest` for `(False, False)`, `(False, True)`, and `(True, True)`.

Declines: `(empty_as_null=True, keep_nulls=False)`, multi-column `explode`, or unbindable filters.

### Top-N

Matches `sort(...).head(n)`, `sort(...).slice(offset, n)`, `top_k`, and `bottom_k` over a scan (optionally under `SimpleProjection` or `set_sorted`). Runs automatically on synchronous `ScanFrame.collect()` without joins, and under opt-in engines.

Before and after: `orders.filter(pl.col("amount") > 0).sort("amount", "customer", descending=[True, False]).head(100)` lowers to `Wanted::TopN` (canonical float order; `maintain_order=True` keeps ties in input order) plus Polars `.sort(...).slice(0, 100)`.

Declines: `offset < 0`, a prefix slice below the sort, keys or filters outside the optimizer subset or [`OrderKey::supported`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), background mode, custom engines, `post_opt_callback`, or `as_polars()` on ordinary `collect()`.

### Joins

#### Integer key transfer

Matches joins between `ScanFrame` scans on unchanged, same-type integer keys up to 64 bits (no 128-bit) on synchronous `ScanFrame.collect()` and ScanDAL engines ([`_joins.py`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_joins.py), [`join.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/join.rs)). Keys trace through local filters, projections, aliases, caches, unsliced local sorts, `set_sorted`, and ordinary `group_by` (local non-decimal `sum`/`min`/`max`/`count`/`n_unique`/`len`). Inner and semi transfer both ways; left and anti filter right; right filters left; only the preserved side crosses an outer join.

Before and after: `advised()` clones the plan via Polars' binary codec with per-occurrence `Source` callbacks. At validated EOF, a producer publishes a bit set or range as `Wanted::Candidates` ([Runtime filters](../internals/runtime-filters.md)). No scan waits, null probes survive, and Polars checks tuples and order.

Declines: `validate != "m:m"`, `full`/`cross`/`asof`/`join_where`, sliced joins/inputs, windows, row indices, `pl.concat`, shared producers, `n_rows`, residuals, or planning callbacks (`pipe_with_dtype`, `pipe_with_schema`, `rename` alias callbacks, `map_field_names`).

#### Semi-join build bounds

Matches unsliced `semi` joins (`maintain_order` `"none"`/`"left"`, no extra predicate) on same-type integer, float, or string keys under opt-in engines: left is a direct scan without cooperating links, right is a `DataFrame` or direct ScanDAL scan.

Before and after: reads build keys once, attaches whole-build min/max bounds (keeping float `NaN`, and `null` if `nulls_equal=True`) as `Wanted::Candidates`, then runs Polars' semi-join.

Declines: other joins, unsupported key types, duplicate right keys, or scans wired by integer key transfer.

#### Semi-join push-through

Matches eagerly in [`ScanFrame.join`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/scandal/_frame.py) when two disjoint-schema direct scans join via an unordered, unvalidated (`validate="m:m"`) single-column same-type inner join, followed by a single-column `semi` join on a payload column.

Before and after: pushes the semi-join onto the owning scan before the inner join.

Declines: overlapping schemas, multi-column/regex/wildcard keys, `validate != "m:m"`, set `maintain_order`, or a semi-join on an inner join key.

### Aggregates

Matches scalar `select(...)` of aggregates and unordered `group_by(...).agg(...)` over a scan under opt-in engines.

Before and after:

```python
orders.group_by("customer").agg(
    pl.len().alias("n"),
    pl.when(pl.col("status") == "refunded").then(1).otherwise(0).sum().alias("refunds"),
    pl.col("amount").filter(pl.col("status") == "refunded").max().alias("max_refund"),
)  # -> Emit::Aggregate (partials k0.., a0..) -> Polars merge .group_by().agg()
```

Supports `pl.len()`, `count` (no nulls, keeps `NaN`), wrapping integer `sum`, non-nested `min`/`max` (ignores float `NaN`; partial `count` preserves all-`NaN` groups), and `.filter(cond)`/`pl.when(cond).then(val)` with null default (or `0` for integer `sum`) ([Aggregates](../internals/aggregates.md)).

Declines: `maintain_order=True`, dynamic/rolling/sliced `group_by`, `apply`, float/decimal `sum`, nested keys or `min`/`max`, expressions outside the optimizer subset, constant-only measures (`pl.lit(1).sum()`), or conditional `count` with non-null `otherwise`.

## Private plan visitor and version fallback

Polars 2.2 has no public hook for parent Top-N, join keys, or filter-only columns. `scan_external_reader` hides Top-N behind an opaque `dynamic_pred` marker; `LazyFrameResolver` hides parent plans and runtime filters; `file_reader.v1` omits arithmetic, struct fields, `NaN` tests, temporal functions, and regexes while discarding `row_estimate`.

ScanDAL therefore inspects Polars' optimized IR via private `PyLazyFrame.visit()` (`polars._plr._ir_nodes`, `_expr_nodes`), gated on version `(16, 2)`. On any other version or without those modules, automatic Top-N, integer key transfer, filter-only omission, and opt-in rewrites switch off to a plain IO scan. Answers stay identical, but joins, ranked queries, and aggregates read more data until ScanDAL supports the new visitor.

## Why Polars' own Parquet reader is faster locally

On local TPC-H SF10 (8 workers, local page cache, streaming), ScanDAL Parquet averages 0.76× Polars' native Parquet reader (0.80× CPU) and is slower on all 22 queries ([Benchmarks](../reference/benchmarks.md)). Four limits explain why:

- Polars' Python IO plugin pulls serially from one generator per source, without per-pipeline Arrow pulls. ScanDAL decodes on `scandal-local` beside Polars' pool, reorders batches via a bounded channel and map, exports Vortex arrays to Arrow structs across PyCapsule FFI, and slices batches in Python; Polars' native reader decodes straight into Polars chunks inside its streaming pipelines.
- The Python IO source lacks a cardinality or statistics callback (`file_reader.v1` also discards `row_estimate` after join ordering), so Polars orders joins without ScanDAL's estimates.
- Only Polars' Parquet reader advertises batch skipping for native runtime join filters. ScanDAL's integer key transfer publishes keys at producer EOF instead of from Polars' hash-join build tables, covering integer keys up to 64 bits only.
- `StreamingEngine` rewrites whole plans at the root only; aggregates or projections under joins stay in Polars unless you use `InMemoryEngine`, which materializes each replaced subtree as a `DataFrame`.
