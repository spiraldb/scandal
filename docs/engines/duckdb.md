# ScanDAL in DuckDB

`scandal-duckdb` registers `scandal_*` table functions, a C++ optimizer extension, and a Vortex-to-DuckDB vector exporter in DuckDB v2.0.

## Loading and querying

Call [`initialize`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/src/lib.rs) on a `Database` to install default formats, optimizer rules, and merge aggregates, then query in SQL:

```rust
use scandal_duckdb::Database;

let db = Database::open_in_memory()?;
scandal_duckdb::initialize(&db)?;
let conn = db.connect()?;
let result = conn.query(
    "SELECT customer, amount FROM scandal_parquet('s3://bucket/orders/*.parquet') \
     WHERE day = DATE '2026-03-14' AND status = 'refunded'",
)?;
```

C API hosts call [`initialize_extension_from_raw`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/src/lib.rs). Call [`DatabaseRef::register_formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/registration.rs) for custom `Formats`, and `LOAD httpfs` for HTTP or S3 paths.

| Function | Input | Named options |
| --- | --- | --- |
| `scandal_parquet`, `scandal_vortex`, `scandal_arrow`, `scandal_lance_file`, `scandal_duckdb(path, table)` | path, glob, or `VARCHAR[]` | `filename`, `hive_partitioning`, `allow_empty`, `union_by_name`, `position`, `revision` |
| `scandal_delta(path)`, `scandal_iceberg(path)`, `scandal_lance(path)` | single location | Delta: `version`, `timestamp`; Iceberg: `snapshot_id`, `ref`, `timestamp`; Lance: `version`; all: `position`, `revision` |
| `scandal_revision_<name>(...)` | same as `scandal_<name>` | source options; returns snapshot revision |
| `scandal_take_<name>(..., input)` | source and input relation | `position` (required `UBIGINT`), `revision`, source options |

| Setting | Default | Effect |
| --- | --- | --- |
| `SET scandal_aggregate_pushdown = true\|false` | `true` | Enables pre- and post-optimize aggregate and distinct rules |
| `VORTEX_DUCKDB_ALLOCATOR=0` (env var) | enabled | Disables `DuckDbAllocator` on `scandal-duckdb` sessions |

## How the scan runs

Each pipeline task owns one `Worker` seat across callbacks in `TableLocalState` ([`scan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs)). Local scans read inline after `Idle`, or after `Continue` when reads wait, passing remaining demand on output. Remote scans dispatch to DuckDB's `AsyncPool` (`TaskExecutor` on `TaskSchedulerType::ASYNC`), falling back to pipeline workers when `async_threads = 0`. In `TASK_EXECUTOR` mode with a callback-capable `InterruptState`, `TableScanFunction` returns `AsyncResultType::BLOCKED` while waiting and reschedules via `InterruptState::Callback`; synchronous callers block. `ClientContext::IsInterrupted` cancels the scan and drains tasks.

All I/O uses DuckDB's `FileSystem` with `FILE_FLAGS_READ | FILE_FLAGS_PARALLEL_ACCESS` ([`file_system.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/cpp/file_system.cpp)). Uncompressed on-disk `LocalFileSystem` handles (`SharedLocalFsFile`) are shared across workers for positional reads; Unix `(dev, ino)` is verified at open and path metadata (`len`, `mtime`, `ctime`) on delivery ([`file_system.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/native_io/file_system.rs)). Remote opens set `CachingMode::CACHE_REMOTE_ONLY` and `RequestSizing::BY_READER` so DuckDB's external file cache handles remote caching while keeping ScanDAL's [coalesced ranges](../internals/io.md); cold remote opens still incur DuckDB's `HEAD` before the suffix `GET`. A connection-scoped `values::Store` on `ClientContext` caches footers, indexes, and dictionaries.

`DatabaseRef::scan_allocator` wraps [`DuckDbAllocator`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/allocator.rs) (`duckdb_malloc`/`duckdb_free` up to pointer alignment; system allocator for wider alignments) in a 32 MiB sharded idle pool; local read buffers use `Allocator::DefaultAllocator()`. ScanDAL's shared `Memory` bank (keyed by `BufferManager`, bounded by `GetMaxMemory()`), idle pool slabs, and the per-scan 64 MiB `ConversionCache` charge `MemoryTag::EXTENSION` via `UpdateUsedMemory`.

[`ArrayExporter`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/exporter/mod.rs) writes Vortex batches into DuckDB `DataChunk`s. Flat primitives and width-matched decimals attach buffers zero-copy via `ExternalVectorBuffer`; zero-offset, 8-byte-aligned validity bitmaps attach via `ExternalValidityMask`; `VarBinView` strings inline up to 12 bytes and attach longer buffers via `StringVector::AddAuxiliaryData`. `Constant`, signed-integer `Sequence`, and `Dictionary` vectors (`Dict`, `RunEnd`, non-null `RLE`, sharing `ReusableDict` via `ConversionCache`) stay encoded.

Scans declare `INSERTION_ORDER` and report `Batch::sequence` plus single-value `filename`/Hive constants via `get_partition_data`. `TableScanSerialize` writes paths, arguments, protobuf scan state (query ID, observed revisions, table-open digests), constants, and limits so common-subplan elimination never merges distinct scans. Named `position` scans and table URLs with userinfo, queries, or fragments disable serialization.

## Optimizer rules

[`vortex_duckdb.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/vortex_duckdb.cpp) registers two passes:

```text
Pre:   position_joins -> limits(before) -> topn(before) -> RestoreSpatialOverrides -> aggregates(before_split)
Post:  aggregates     -> unnest/guards  -> topn(after)  -> limits(after)           -> projections
```

Every rule declines `WITH ORDINALITY`; row-producing rules decline scans already carrying an aggregate or `UNNEST`. `EXPLAIN` shows pushed state (`Filters`, `Aggregations`, `Grouped Keys`, `Grouped Measures`, `Unnest`, `Top N`, `Scan Limit`, `SELECT projections`).

### Aggregate pushdown (ungrouped)

Gated by `scandal_aggregate_pushdown` (default `true`). Post-optimize [`TryPushdownGroupedAggregate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/grouped_aggregate.cpp) handles ungrouped `scandal_*` aggregates with projections, filters, constant `LIMIT`/`OFFSET`, `FILTER`, or single-branch `CASE`. Otherwise [`TryReplaceAggregate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/aggregate.cpp) matches plain ungrouped `count(*)`, `count`, `min`, `max`, `sum`/`sum_no_overflow`, `avg`/`mean`, or `any_value` over a scan or pass-through projection.

```text
Before: AGGREGATE(count(*), max(amount)) -> [PROJECTION] -> GET(orders)
After:  GET(orders, Aggregations: count(*), max(amount))
```

ScanDAL answers counts and extrema from [zone metadata](../internals/aggregates.md) without reading data pages. Declines when disabled, on `ORDER BY`, `StateExportMode`, non-builtin/unsupported aggregates (`FIRST`, list `MIN`/`MAX`), or (in `TryReplaceAggregate`) `DISTINCT`, `FILTER`, or dynamic filters.

### Grouped aggregates

[`TryPushdownGroupedAggregate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/grouped_aggregate.cpp) runs under `scandal_aggregate_pushdown` in both passes: pre-optimize (`before_split = true`) catches mixed `DISTINCT` and non-`DISTINCT` aggregates before DuckDB introduces a shared CTE; post-optimize matches any `LOGICAL_AGGREGATE_AND_GROUP_BY` over a `scandal_*` scan (through projections, constant limits, or filters).

```text
Before: AGGREGATE(GROUP BY status; count(*), avg(amount), count(DISTINCT customer)) -> GET(orders)
After:  AGGREGATE(GROUP BY k0; scandal_merge_count(a0), scandal_merge_avg(a1, a2), count(DISTINCT k1))
          -> GET(orders, Grouped Keys: status, customer; Grouped Measures: count_star, sum(amount), count(amount))
```

Batch pre-aggregation shrinks tuples DuckDB hashes; `scandal_merge_count`, `scandal_merge_avg`, and `sum_no_overflow` skip overflow checks when `max_cardinality` proves bounds. Declines on multiple `GROUPING SETS`, `GROUPING()`, differently filtered `DISTINCT` sets, non-`count` `DISTINCT`, `ORDER BY`, unsupported types, sampling, or row-group order.

### Distinct

[`TryPushdownDistinct`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/distinct.cpp) runs post-optimize under `scandal_aggregate_pushdown`, matching `LOGICAL_DISTINCT` (`DistinctType::DISTINCT`, no `ORDER BY`) over a `scandal_*` scan (with projection, limit, or filter) whose targets are unique column references.

```text
Before: DISTINCT(status, customer) -> [PROJECTION] -> GET(orders)
After:  DISTINCT(k0, k1) -> GET(orders, Grouped Keys: status, customer)
```

Batch deduplication shrinks rows hashed by DuckDB's `LOGICAL_DISTINCT`. Declines on `DISTINCT ON`, ordered distinct, non-column targets, a `GET` with `projection_ids` and no projection, or unsupported keys.

### UNNEST

[`TryPushdownUnnest`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/unnest.cpp) matches post-optimize single-expression `LOGICAL_UNNEST` over a `scandal_*` scan (through pass-through projections) whose list column has one consumer and is not at a positional root, absorbing safe enclosing `LOGICAL_FILTER` conjuncts and pruning unused struct subfields.

```text
Before: FILTER(item.price > 50 AND status = 'refunded') -> UNNEST(items) -> GET(orders)
After:  GET(orders, Filters: status = 'refunded', Unnest: items, Unnest Element Filters: price > 50)
```

Filtering inside the list skips unmatched elements and unread struct fields before expansion. Declines on multi-column `UNNEST`, multi-column table filters, `file_row_number`, reused/projected list columns, non-`IS NOT NULL` list filters, or volatile/throwing predicates.

### Residual filter guards

On a `LOGICAL_FILTER` above a non-unnested ScanDAL scan, `SeparateGuards` ([`unnest.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/unnest.cpp)) splits mixed throwing and non-throwing conjuncts.

```text
Before: FILTER(CAST(note AS TINYINT) = 1, status = 'refunded') -> GET(orders)
After:  FILTER(CAST(note AS TINYINT) = 1) -> FILTER(status = 'refunded') -> GET(orders)
```

Child guards stop DuckDB from running a throwing cast ahead of its guard. Declines with fewer than two conjuncts, volatile terms, or no mix.

### Top-N

[`plan_topn`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/topk.cpp) matches `LOGICAL_TOP_N` or constant `LOGICAL_LIMIT -> LOGICAL_ORDER_BY` over a `scandal_*` scan (through projections). Pre-optimize probes the leading key and clears `late_materialization` to block DuckDB's row-id semi-join; post-optimize installs leading sort keys and clears `top.dynamic_filter`.

```text
Before: TOP_N(ORDER BY amount DESC LIMIT 10) -> GET(orders)
After:  TOP_N(ORDER BY amount DESC LIMIT 10) -> GET(orders, Top N: 10 + 0, 1 keys)
```

ScanDAL visits promising zones first and tightens a live cutoff ([runtime filters](../internals/runtime-filters.md)); partial prefixes keep boundary ties for DuckDB. Declines on post-optimize residual filters, sampling, row-group order, or unsupported/fallible/non-builtin leading keys.

### Limits

[`plan_table_scan_limits`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/limit.cpp) matches constant `LOGICAL_LIMIT` over a `scandal_*` scan (through projections). Pre-optimize clears `late_materialization` for `OFFSET = 0`; post-optimize sets `output_limit = limit + offset` and removes `LOGICAL_LIMIT` when exact.

```text
Before: LIMIT(100) -> GET(orders, Filters: status = 'refunded')
After:  GET(orders, Filters: status = 'refunded', Scan Limit: 100)
```

Stopping in one scan skips later row groups without DuckDB's two-pass row-id fetch. Declines on percentage/non-constant limits, post-optimize residual filters, sampling, or row-group order; `LOGICAL_LIMIT` stays when `OFFSET > 0`, table/dynamic filters remain, or advisory/Top-N state is active.

### Projections

DuckDB calls `projection_expression_pushdown` ([`table_scan.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/cpp/table_scan.cpp)) per column for `strlen`, list lengths, and non-throwing integer casts, and passes struct subfield paths via `column_indexes`. Post-optimize [`plan_projections`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/project.cpp) matches `LOGICAL_PROJECTION` above a `scandal_*` scan with at least one computed expression.

```text
Before: PROJECTION(customer, amount * 1.1) -> GET(orders)
After:  PROJECTION(expr_0, expr_1) -> GET(orders, SELECT projections: expr_0: customer, expr_1: amount * 1.1)
```

Evaluating expressions in the scan avoids intermediate exports and keeps [encoded execution](../internals/decoding.md). Declines on non-builtin/unsupported functions, checked integer arithmetic, narrowing casts, or mismatched result types.

### Position joins

[`plan_position_joins`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/cpp/table_scan.cpp) runs first in pre-optimize, matching a bare `INNER` equality join between a scan's named `position` (`UBIGINT`) column and a `UBIGINT` column from the other side.

```text
Before: COMPARISON_JOIN(INNER, orders.pos = keys.pos) -> [GET(orders, position='pos'), keys]
After:  GET(scandal_take, orders, key=keys.pos) -> keys
```

`Gather` reads only requested rows and shares page decodes across batches ([row positions](../internals/positions.md)). Declines on non-inner joins, extra conditions, scan filters/projections, missing `position`, struct extracts, or sampling.

### Spatial overrides

[`DatabaseRef::register_spatial_overrides`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/src/registration.rs) (after `LOAD spatial`) shadows `st_dwithin` (dropping its bind callback so child 2 keeps the radius) and `st_intersects`, `st_contains`, `st_within` (setting `CANNOT_ERROR` so filters push through views) in the default catalog ([`spatial_overrides.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/spatial_overrides.cpp)). Pre-optimize `RestoreSpatialOverrides` rebinds those four calls inside `COMPARISON`, `ANY`, `DELIM`, and `ASOF` joins back to `spatial`'s system-catalog entries.

```text
Before: COMPARISON_JOIN(default.st_intersects(a.geom, b.geom))
After:  COMPARISON_JOIN(system.st_intersects(a.geom, b.geom))
```

Non-nullable native Vortex geometry filters push through views while preserving DuckDB's spatial join planner. Filter lowering declines on nullable/WKB columns and mismatched CRS; `RestoreSpatialOverrides` ignores non-joins.

## Dynamic filters and prefix range filters

Filter lowering checks recursive `Expression::IsConsistent()` first, so `CONSISTENT_WITHIN_QUERY` calls enter only once folded to constants ([`expr.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/cpp/expr.cpp)). `OutsideDomain` leaves out-of-range integer equalities for subtree pruning; `ReportsNoNulls` leaves `IS [NOT] NULL` when the scan proves no nulls so statistics propagation drops it.

Dynamic filters (`DynamicFilterData`) reread their shared bound per evaluation (`dynamic_with_mode`), passing all rows until initialized ([`table_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/convert/table_filter.rs)).

DuckDB 2.0 wraps hash-join Bloom (`BloomFilterScalarFun`) and prefix-range (`PrefixRangeScalarFun`) filters as optional expression filters. ScanDAL binds them as advisory `Wanted::Candidates` via a thread-local `JoinScope` and integer handles (`JoinFilter`), matching direct keys and narrowing `TRY_CAST(BIGINT AS INTEGER)` ([`table_filter.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/cpp/table_filter.cpp)). Integer keys query `PrefixRangeFilter::LookupRange` to skip pages in gaps between build keys ([`join_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/convert/join_filter.rs)); `VARCHAR`, `DATE`, and `DECIMAL` keys probe `LookupKeys`/`LookupHashes`. DuckDB's hash join confirms every match.

## Statistics and cardinality

`TableScanCardinality` reports `estimated_cardinality` (plus `max_cardinality` on pinned scans without `UNNEST` or reductions) using ScanDAL's [cardinality estimator](../internals/estimates.md) over resident zone statistics and absorbed filters. Multi-file listings sample first and last files at bind unless `union_by_name=true`.

`TableScanStatistics` (`statistics_extended`) exposes resident min/max bounds for primitives, decimals, `VARCHAR`, `DATE`, `TIMESTAMP`, and nested `STRUCT` children, sets `CANNOT_HAVE_NULL_VALUES` when schema, null counts, or absorbed filters prove no nulls, and reports measured or estimated distinct counts without inventing NDV from integer widths ([`statistics.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/statistics.rs)). Float bounds require facts excluding NaNs; `HUGEINT` has no 128-bit Vortex key. Iceberg `EXPLAIN` uses snapshot summary counts without opening manifest lists.

`TableScanProgress` reports 0 to 100% by completed bytes against a frozen size estimate; `EXPLAIN ANALYZE` exposes `Scan::stats` via `TableScanMetrics`.

## Missing DuckDB hooks and known limits

| Area | Limit and ScanDAL behavior |
| --- | --- |
| Runtime registration | SQL and separate extensions cannot register Rust `FileFormat` or `TableFormat` types; compile with `scandal-duckdb-adapter` and call `DatabaseRef::register_formats`. |
| Partition stats | `get_partition_stats` and `set_partitions_to_scan` expect an indexed file list, with no callback to fetch missing stats during planning. Lazy listings expose `SINGLE_VALUE_PARTITIONS` for `filename`/Hive columns and prune at execution. |
| Sort order | `get_partition_data` advertises insertion order; DuckDB has no callback for a general sorted column (`set_scan_order` only requests row-group order). |
| Table-in-out parking | `scandal_take_*` shares `Gather` and overlaps remote reads on `AsyncPool`, but `in_out_function` lacks a resumable `InterruptState`, so workers block until their batch arrives. |
| Table formats | `scandal_delta`, `scandal_iceberg`, and `scandal_lance` accept one location; file-listing options apply only to file readers. Pass `version` to `scandal_lance` to pin replay. |

On Parquet, DuckDB picks a worse join order for TPC-DS Q17, Q25, Q29, and Q72 when ScanDAL supplies more accurate row and distinct estimates, making those queries slower ([Benchmarks](../reference/benchmarks.md)).
