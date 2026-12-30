# ScanDAL in DuckDB

`scandal-duckdb` embeds ScanDAL in DuckDB 2.0, registering `scandal_*` table functions for each format and an optimizer extension that pushes SQL operators into the scan.

## Install and first query

Call [`initialize`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/src/lib.rs) on a `Database` to install the default formats, optimizer rules, and merge aggregates, then query in SQL:

```rust
use scandal_duckdb::Database;

let db = Database::open_in_memory()?;
scandal_duckdb::initialize(&db)?;
let conn = db.connect()?;
let result = conn.query(
    "SELECT customer, amount \
     FROM scandal_parquet('s3://bucket/orders/*.parquet') \
     WHERE day = DATE '2026-03-14' AND status = 'refunded'",
)?;
```

C API hosts call [`initialize_extension_from_raw`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/src/lib.rs), custom bundles call [`DatabaseRef::register_formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/registration.rs), and S3 or HTTP paths require `LOAD httpfs`.

| Rule | What moves into the scan |
| --- | --- |
| [Ungrouped aggregates](#ungrouped-aggregates) | Whole-table counts, extrema, sums, averages |
| [Grouped aggregates](#grouped-aggregates) | Per-batch `GROUP BY` and `count(DISTINCT ...)` |
| [Distinct](#distinct) | Per-batch `SELECT DISTINCT` deduplication |
| [UNNEST](#unnest) | Single-column `UNNEST(list)` with element filters and struct pruning |
| [Residual filter guards](#residual-filter-guards) | Throwing predicates separated above a safe guard |
| [Top-N](#top-n) | Leading `ORDER BY ... LIMIT` keys and cutoffs |
| [Limits](#limits) | Constant `LIMIT` row caps |
| [Projections](#projections) | Computed `SELECT` expressions, lengths, widening casts, struct fields |
| [Position joins](#position-joins) | Inner equality joins on `position` rewritten to gather |
| [Spatial overrides](#spatial-overrides) | Native spatial functions restored in joins |

## Checking pushdowns with EXPLAIN

Run `EXPLAIN` to see what moved into the scan:

```sql
EXPLAIN
SELECT customer, amount
FROM scandal_parquet('orders/*.parquet')
WHERE day = DATE '2026-03-14' AND status = 'refunded'
LIMIT 100;
```

DuckDB prints one `SCANDAL_PARQUET` operator with no `FILTER` or `LIMIT` above it:

```text
SCANDAL_PARQUET
  Projections: customer, amount
  Filters:     ($.day = 2026-03-14)
               ($.status = "refunded")
  Function:    scandal_parquet
  files:       4
  Scan Limit:  100
```

Each pushdown prints a label on the scan operator:

| Label | Meaning |
| --- | --- |
| `Filters` | Predicates evaluated in ScanDAL |
| `Aggregations` | Ungrouped aggregates computed by the scan |
| `Grouped Keys`, `Grouped Measures` | Partial groups and measures; `DISTINCT` prints `Grouped Keys` alone |
| `Unnest`, `Unnest Element Filters`, `Unnest Post Filters` | List expansion, element filters, and parent-element filters |
| `Top N` | Pushed ranking as `limit + offset, N keys` |
| `Scan Limit` | Row cap enforced by the scan |
| `SELECT projections` | Computed expressions evaluated in the scan |
| `SCANDAL_TAKE` | Replaces `COMPARISON_JOIN` for a lowered position join |

Filter pushdown handles comparisons, `IN`, `BETWEEN`, ASCII `LIKE`, `contains`, `prefix`, `suffix`, `IS [NOT] NULL`, struct extracts, and floating-point `+`, `-`, `*`. Hash joins also push dynamic prefix-range filters on integer keys and Bloom or key lookups on `VARCHAR`, `DATE`, and `DECIMAL` keys, with DuckDB confirming matches. A `FILTER` stays above the scan for `ILIKE`, checked integer arithmetic, division, or volatile functions.

`EXPLAIN ANALYZE` adds scan counters including `files_opened`, `files_excluded`, `rows_considered`, `rows_delivered`, `reads`, `bytes_read`, `bytes_decoded`, `store_hits`, `read_ns`, `decode_ns`, and non-zero pruning counts such as `zones_stats`, `zones_index`, `zones_bloom`, `zones_dict`, `zones_join`, and `zones_top`.

## Settings

| Setting | Default | Effect |
| --- | --- | --- |
| `SET scandal_aggregate_pushdown = true\|false` | `true` | Enables ungrouped aggregate, grouped aggregate, and `DISTINCT` pushdown |
| `VORTEX_DUCKDB_ALLOCATOR=0` | enabled | Disables DuckDB's allocator for ScanDAL value buffers |

The default bundle registers four function patterns:

| Function | Input | Named options |
| --- | --- | --- |
| `scandal_parquet`, `scandal_vortex`, `scandal_arrow`, `scandal_lance_file`, `scandal_duckdb(path, table)` | path, glob, `VARCHAR[]` | `filename`, `hive_partitioning`, `allow_empty`, `union_by_name`, `position`, `revision` |
| `scandal_delta(path)`, `scandal_iceberg(path)`, `scandal_lance(path)` | single path | Delta: `version`, `timestamp`; Iceberg: `snapshot_id`, `ref`, `timestamp`; Lance: `version`; all: `position`, `revision` |
| `scandal_revision_<name>(...)` | same as `scandal_<name>` | source options only; returns `VARCHAR` `revision` |
| `scandal_take_<name>(..., input)` | source, relation | `position` (`UBIGINT` column in `input`), `revision`, source options |

`revision` requires `position`, and a stale revision fails at bind time. Delta and Iceberg accept at most one snapshot selector.

## Optimizer rules

`scandal-duckdb` runs passes before and after DuckDB's optimizer to claim plans before DuckDB builds row-id joins or shared CTEs. All rules skip `WITH ORDINALITY`; row-producing rules skip scans with an aggregate or `UNNEST`; `USING SAMPLE` disables aggregates, `DISTINCT`, Top-N, limits, and position joins; and `scandal_aggregate_pushdown = false` disables aggregates and `DISTINCT`.

### Ungrouped aggregates

Matches ungrouped `count(*)`, `count`, `min`, `max`, `sum`, `sum_no_overflow`, `avg`, `mean`, or `any_value`, including `WHERE`, `FILTER (WHERE ...)`, single-branch `CASE`, or constant `LIMIT`/`OFFSET` ([`aggregate.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/aggregate.cpp)). Removing the aggregate lets ScanDAL answer counts and extrema from metadata ([Aggregates](../internals/aggregates.md)).

```text
Before: AGGREGATE(count(*), max(amount)) -> GET(orders)
After:  GET(orders, Aggregations: count(*), max(amount))
```

Declines when:

- An aggregate uses `ORDER BY`, `FIRST`, `LAST`, list `min`/`max`, or unsigned `sum`.
- `any_value` has `DISTINCT`, `FILTER`, or a computed argument.

### Grouped aggregates

Matches `GROUP BY` computing `count(*)`, `count`, `min`, `max`, `sum`, `sum_no_overflow`, `avg`/`mean`, or `count(DISTINCT ...)`, with optional `FILTER (WHERE ...)` or single-branch `CASE`, through projections, `WHERE`, or constant `LIMIT`/`OFFSET` ([`grouped_aggregate.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/grouped_aggregate.cpp)). Batch pre-aggregation reduces the rows DuckDB hashes, merged via `scandal_merge_count` and `scandal_merge_avg`.

```text
Before: AGGREGATE(GROUP BY status; count(*), avg(amount), count(DISTINCT customer)) -> GET(orders)
After:  AGGREGATE(GROUP BY k0; scandal_merge_count(a0), scandal_merge_avg(a1, a2), count(DISTINCT k1))
          -> GET(orders, Grouped Keys: status, customer; Grouped Measures: count(*), sum(amount), count(amount))
```

Declines when:

- The query uses `ROLLUP`, `CUBE`, multiple `GROUPING SETS`, or `GROUPING()`.
- Two `DISTINCT` aggregates use different `FILTER` clauses, or `DISTINCT` wraps anything other than `count`.
- An aggregate uses `ORDER BY`, an unsupported function, or an unsupported key or measure type.

### Distinct

Matches `SELECT DISTINCT` over a scan through projections, `WHERE`, or constant `LIMIT`/`OFFSET` ([`distinct.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/distinct.cpp)). Batch deduplication shrinks the input to DuckDB's `DISTINCT`.

```text
Before: DISTINCT(status, customer) -> GET(orders)
After:  DISTINCT(k0, k1) -> GET(orders, Grouped Keys: status, customer)
```

Declines when:

- The query uses `DISTINCT ON (...)` or an ordered distinct.
- An expression or filter uses an unsupported function or key type.

### UNNEST

Matches one `UNNEST(list_col)` over a scan or view, pushing safe element filters into the list and pruning unread struct subfields before expansion ([`unnest.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/unnest.cpp)):

```sql
SELECT customer, item.sku
FROM (SELECT customer, status, UNNEST(items) AS item FROM scandal_parquet('orders/*.parquet'))
WHERE item.price > 50 AND status = 'refunded';
```

```text
Before: FILTER(item.price > 50 AND status = 'refunded') -> UNNEST(items) -> GET(orders)
After:  GET(orders, Filters: status = 'refunded', Unnest: items, Unnest Element Filters: price > 50)
```

Declines when:

- The query unnests multiple list columns.
- The list column is also projected or referenced elsewhere, or feeds `UNION`, `EXCEPT`, `INTERSECT`, or `PIVOT`.
- The scan selects `file_row_number` or filters the list column with anything other than `IS NOT NULL`.
- A post-unnest filter is volatile or can throw; `UNNEST` still pushes while that filter stays in DuckDB.

### Residual filter guards

Matches a `FILTER` left above a scan that mixes a throwing predicate with a safe guard ([`unnest.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/unnest.cpp)). Stacking the guard underneath stops DuckDB from running the cast on excluded rows:

```sql
SELECT * FROM scandal_parquet('orders/*.parquet')
WHERE status = 'refunded' AND CAST(note AS TINYINT) = 1;
```

```text
Before: FILTER(CAST(note AS TINYINT) = 1, status = 'refunded') -> GET(orders)
After:  FILTER(CAST(note AS TINYINT) = 1) -> FILTER(status = 'refunded') -> GET(orders)
```

Declines when:

- Fewer than two predicates remain, none can throw, or all can throw.
- Any predicate is volatile.

### Top-N

Matches `ORDER BY ... LIMIT k` with optional `OFFSET` over a scan, including computed sort keys ([`topk.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/topk.cpp)). ScanDAL visits promising zones first and tightens a live cutoff ([Runtime filters](../internals/runtime-filters.md)), while DuckDB's `TOP_N` completes the sort.

```text
Before: TOP_N(ORDER BY amount DESC LIMIT 10) -> GET(orders)
After:  TOP_N(ORDER BY amount DESC LIMIT 10) -> GET(orders, Top N: 10 + 0, 1 keys)
```

Declines when:

- A `WHERE` predicate stayed above the scan.
- The leading key uses a UDF, a fallible expression, or an unsupported type. Later unsupported keys still push the leading prefix, keeping ties for DuckDB.
- `LIMIT` or `OFFSET` is not a constant integer.

### Limits

Matches a constant `LIMIT` with optional `OFFSET` over a scan, stopping after `limit + offset` rows so later files and row groups are skipped ([`limit.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/limit.cpp)). With `OFFSET 0` and no residual or dynamic filters, DuckDB's `LIMIT` is removed.

```text
Before: LIMIT(100) -> GET(orders, Filters: status = 'refunded')
After:  GET(orders, Filters: status = 'refunded', Scan Limit: 100)
```

Declines when:

- `LIMIT` or `OFFSET` is a percentage or non-constant.
- A `WHERE` predicate stayed above the scan.
- With `OFFSET > 0` or a dynamic join filter, ScanDAL still sets `Scan Limit` while DuckDB keeps `LIMIT`.

### Projections

Matches computed `SELECT` expressions directly above a scan ([`project.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/project.cpp)), avoiding intermediate exports and keeping [encoded execution](../internals/decoding.md). DuckDB also pushes `strlen`, list `len` or `array_length`, widening integer casts, and struct fields per column even when other expressions stay in DuckDB.

```text
Before: PROJECTION(customer, amount * 1.1) -> GET(orders)
After:  PROJECTION(expr_0, expr_1) -> GET(orders, SELECT projections: expr_0: customer, expr_1: amount * 1.1)
```

Declines when:

- Every `SELECT` item is a plain column reference.
- Any expression uses a UDF, an unsupported built-in, checked integer arithmetic, division, or a fallible cast. Floating-point `+`, `-`, `*` on matching `FLOAT` or `DOUBLE` columns does push.

### Position joins

Matches an `INNER JOIN` on equality between a scan's named `position` column and a `UBIGINT` column, with no extra conditions ([`table_scan.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/cpp/table_scan.cpp)). Replacing the join with `scandal_take` reads only requested rows and shares page decodes across batches ([Row positions](../internals/positions.md)):

```sql
SELECT o.customer, o.note
FROM scandal_parquet('orders/*.parquet', position='pos') o
JOIN picked_rows k ON o.pos = k.pos;
```

```text
Before: COMPARISON_JOIN(INNER, orders.pos = picked_rows.pos) -> [GET(orders, position='pos'), picked_rows]
After:  SCANDAL_TAKE(orders, key=picked_rows.pos) -> picked_rows
```

Declines when:

- The join is not `INNER`, or has extra `ON` conditions or non-equality predicates.
- The scan lacks a named `position` option, or the other key is not `UBIGINT`.
- The scan has pushed filters, projections, or struct extracts.

### Spatial overrides

Matches `ST_DWithin`, `ST_Intersects`, `ST_Contains`, and `ST_Within` after `LOAD spatial` and `db.register_spatial_overrides()` ([`spatial_overrides.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/spatial_overrides.cpp)). The overrides let filters on non-nullable native Vortex geometry push through views while this rule restores DuckDB's original functions in joins so the spatial join planner runs. `ST_Distance` pushes without an override.

```text
Before: COMPARISON_JOIN(default.st_intersects(a.geom, b.geom))
After:  COMPARISON_JOIN(system.st_intersects(a.geom, b.geom))
```

Declines when:

- You have not called `db.register_spatial_overrides()` after `LOAD spatial`.
- The geometry column is nullable, WKB instead of native Vortex geometry, or has a mismatched CRS, or `ST_DWithin` uses a non-constant radius.
- The call is in `WHERE` rather than a join condition.

## Threads, I/O and memory

Local scans run on DuckDB's pipeline threads via `SET threads`. Remote scans use DuckDB's async pool via `SET async_threads`, falling back to pipeline threads when zero, while waiting tasks yield to DuckDB's scheduler.

All I/O uses DuckDB's file system, so `httpfs`, secrets, and virtual file systems work normally. Uncompressed local files share handles across workers for parallel reads, and mid-scan file changes fail the query. Remote reads use DuckDB's external file cache while keeping ScanDAL's [coalesced ranges](../internals/io.md), though cold opens still pay DuckDB's initial metadata request. Parsed footers, page indexes, and dictionaries stay cached per connection while files remain unchanged.

Value buffers use DuckDB's allocator with a 32 MiB idle pool per database unless `VORTEX_DUCKDB_ALLOCATOR=0` is set. ScanDAL's memory bank, bounded by `memory_limit`, the idle pool, and the 64 MiB per-scan dictionary cache report under `EXTENSION` in `duckdb_memory()`. The limit is a soft target so concurrent scans cannot deadlock ([Memory and caching](../internals/memory.md)).

Scans preserve insertion order when downstream operators need it and drop ordering under aggregates or Top-N. Batches export directly into DuckDB vectors without Arrow conversion, preserving dictionary, constant, run-end, and sequence encodings.

Interrupting a query cancels the scan, drains queued remote reads, and returns an interrupt error. DuckDB's progress bar tracks completed bytes against estimated scan size.

## Limits

- Runtime format registration from SQL or another extension is unsupported; embed `scandal-duckdb-adapter` and call `DatabaseRef::register_formats`.
- `scandal_delta`, `scandal_iceberg`, and `scandal_lance` take one path and reject file-listing options; pass `version` to `scandal_lance` to pin a snapshot.
- `scandal_duckdb` rejects `.duckdb` files with an uncheckpointed write-ahead log; run `CHECKPOINT` first.
- `scandal_take_*` overlaps remote reads on the async pool, but DuckDB cannot park waiting workers in a table-in-out function; keep key streams small or use a filtered scan when most rows match.
- DuckDB lacks callbacks for sorted column output or lazy per-file partition stats during planning, so ScanDAL prunes files at execution and DuckDB still plans a sort; use `ORDER BY ... LIMIT` so Top-N skips files early.
- More accurate estimates occasionally cause DuckDB to choose a slower join order, observed on Parquet for TPC-DS Q17, Q25, Q29, and Q72; check `EXPLAIN` and adjust the join or use `read_parquet` for that query.
- ScanDAL reports no bounds for `HUGEINT` columns or floats that may contain `NaN`, and leaves `ILIKE`, checked integer arithmetic, and division in DuckDB; rewrite filters to ASCII `LIKE` or explicit ranges for pushdown.
