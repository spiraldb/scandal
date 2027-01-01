# ScanDAL in DuckDB

`scandal-duckdb` is the DuckDB adapter for ScanDAL, a library that reads columnar files and tables. It embeds ScanDAL in DuckDB 2.0, registering `scandal_*` table functions for each format and an optimizer extension that pushes SQL operators into the scan.

## Install and first query

Call [`initialize`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/src/lib.rs) on a `Database` to install the default formats, optimizer rules, and helper aggregates for merging partial results, then query in SQL:

```rust
use scandal_duckdb::Database;

let db = Database::open_in_memory()?;
scandal_duckdb::initialize(&db)?;
let conn = db.connect()?;
let result = conn.query(
    "SELECT customer, amount \
     FROM scandal_parquet('orders/*.parquet') \
     WHERE day = DATE '2026-03-14' AND status = 'refunded'",
)?;
```

Programs using DuckDB's C API call [`initialize_extension_from_raw`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/src/lib.rs), applications registering a custom set of formats call [`DatabaseRef::register_formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/registration.rs), and `LOAD httpfs` enables S3 and HTTP paths.

| Rule | What moves into the scan |
| --- | --- |
| [Ungrouped aggregates](#ungrouped-aggregates) | Whole-table counts, extrema, sums, averages |
| [Grouped aggregates](#grouped-aggregates) | Per-batch `GROUP BY` and `count(DISTINCT ...)` |
| [Distinct](#distinct) | Per-batch `SELECT DISTINCT` deduplication |
| [UNNEST](#unnest) | `UNNEST` of one or more lists with element filters |
| [Scalar functions](#scalar-functions) | DuckDB functions in filters, grouping keys and measures |
| [Residual filter guards](#residual-filter-guards) | Throwing conditions separated above a safe guard |
| [Top-N](#top-n) | Leading `ORDER BY ... LIMIT` keys and cutoffs |
| [Limits](#limits) | Constant `LIMIT` row caps |
| [Projections](#projections) | Computed `SELECT` expressions, lengths, widening casts, struct fields |
| [Position joins](#position-joins) | Inner equality joins on the virtual row-position column rewritten to direct row lookups |
| [Spatial overrides](#spatial-overrides) | Vortex spatial filter pushdown, keeping DuckDB spatial joins |

## Checking pushdowns with EXPLAIN

Run `EXPLAIN` to see what moved into the scan:

```sql
EXPLAIN
SELECT customer, amount
FROM scandal_parquet('orders/*.parquet')
WHERE day = DATE '2026-03-14' AND status = 'refunded'
LIMIT 100;
```

With both conditions pushed completely into the scan, this four-file scan needs no separate `FILTER` or `LIMIT`.

```text
SCANDAL_PARQUET
  Projections: customer, amount
  Filters:     ($.day = 2026-03-14)
               ($.status = "refunded")
  Function:    scandal_parquet
  files:       4
  Scan Limit:  100
```

Look for these labels and operators in the plan.

| Label | Meaning |
| --- | --- |
| `Filters` | Filter conditions evaluated in ScanDAL |
| `Aggregations` | Ungrouped aggregates computed by the scan |
| `Grouped Keys`, `Grouped Measures` | Partial groups and measures; `DISTINCT` prints `Grouped Keys` alone |
| `Unnest`, `Unnest Element Filters`, `Unnest Post Filters` | List expansion, element filters, and filters combining list elements with other columns |
| `Top N` | Pushed ranking as `limit + offset, N keys` |
| `Scan Limit` | Requested row cap |
| `SELECT projections` | Computed expressions evaluated in the scan |
| `SCANDAL_TAKE` | Replaces `COMPARISON_JOIN` for a pushed-down position join |

Filter pushdown handles comparisons, `IN` with literal values, `BETWEEN`, `LIKE`, `contains`, `prefix` and `suffix` with constant patterns, `IS [NOT] NULL`, struct extracts, and floating-point `+`, `-`, `*`. Hash joins also push runtime filters (DuckDB's dynamic filters): prefix-range filters on integer keys and Bloom or key lookups on `VARCHAR`, `DATE`, and `DECIMAL` keys, with DuckDB confirming matches. DuckDB evaluates remaining conditions such as `ILIKE`, checked integer arithmetic, division, and volatile calls.

Unless metadata alone answers the query, `EXPLAIN ANALYZE` adds scan counters including `files_opened`, `files_excluded`, `rows_considered`, `rows_delivered`, `reads`, `bytes_read`, `bytes_decoded`, `read_ns`, `decode_ns`, and connection metadata cache hits (`store_hits`). When non-zero, it also reports counts of whole ranges of rows ruled out by statistics, page indexes, Bloom filters, dictionaries, join runtime filters, and Top-N cutoffs (`zones_stats`, `zones_index`, `zones_bloom`, `zones_dict`, `zones_join`, `zones_top`).

## Settings

| Setting | Default | Effect |
| --- | --- | --- |
| `SET scandal_aggregate_pushdown = true\|false` | `true` | Enables ungrouped aggregate, grouped aggregate, and `DISTINCT` pushdown |
| `VORTEX_DUCKDB_ALLOCATOR=0` | enabled | Disables DuckDB's allocator for ScanDAL decoded value buffers |

The default bundle registers these functions.

| Function | Input | Named options |
| --- | --- | --- |
| `scandal_parquet`, `scandal_vortex`, `scandal_arrow`, `scandal_lance_file`, `scandal_duckdb(path, table)` | path, glob, `VARCHAR[]` | `filename`, `hive_partitioning`, `allow_empty`, `union_by_name`, `position`, `revision` |
| `scandal_delta(path)`, `scandal_iceberg(path)`, `scandal_lance(path)` | single path | Delta: `version`, `timestamp`; Iceberg: `snapshot_id`, `ref`, `timestamp`; Lance: `version`; all: `position`, `revision` |
| `scandal_revision_<name>(...)` | same as `scandal_<name>` | source options only; returns `VARCHAR` `revision` |
| `scandal_take_<name>(..., input)` | source, relation | `position` (`UBIGINT` column in `input`), `revision`, source options |

On `scandal_<name>`, passing `position='col'` adds a virtual `UBIGINT` row-address column. Save the result of `scandal_revision_<name>` with the addresses. When you pass the addresses to `scandal_take_<name>`, use `revision` to check that they still refer to the same snapshot. `revision` requires `position`, and a stale revision fails at bind time. Delta and Iceberg accept at most one snapshot selector.

## Optimizer rules

`scandal-duckdb` runs passes before and after DuckDB's optimizer. The first pass rewrites eligible subplans before DuckDB builds row-id joins or shared CTEs. Scan rewrites skip `WITH ORDINALITY`. Limits and projections skip scans with an aggregate or `UNNEST`. Top-N skips `UNNEST`. Aggregates, `DISTINCT`, Top-N, limits, and position joins cannot push through a `SAMPLE` operator. `scandal_aggregate_pushdown = false` disables aggregates and `DISTINCT`.

### Ungrouped aggregates

Matches ungrouped `count(*)`, `count`, `min`, `max`, `sum`, `sum_no_overflow`, `avg`, `mean`, or `any_value` ([`aggregate.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/aggregate.cpp)). The grouped rule runs first. For measures other than `any_value` it also handles `FILTER (WHERE ...)`, single-branch `CASE`, or constant `LIMIT`/`OFFSET` on unfiltered input. Removing the aggregate lets ScanDAL answer counts and extrema from metadata ([Aggregates](../internals/aggregates.md)).

```text
Before: AGGREGATE(count(*), max(amount)) -> GET(orders)
After:  GET(orders, Aggregations: count(*), max($.amount))
```

Declines when:

- An aggregate uses `ORDER BY`, `FIRST`, `LAST`, list `min`/`max`, or unsigned `sum`.
- `any_value` has `DISTINCT`, `FILTER`, or a computed argument.

### Grouped aggregates

Matches `GROUP BY` computing `count(*)`, `count`, `min`, `max`, `sum`, `sum_no_overflow`, `avg`/`mean`, or `count(DISTINCT ...)`, with optional `FILTER (WHERE ...)` or single-branch `CASE`, through projections, `WHERE`, or constant `LIMIT`/`OFFSET` on unfiltered input ([`grouped_aggregate.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/grouped_aggregate.cpp)). Batch pre-aggregation reduces the rows DuckDB hashes. DuckDB merges ordinary counts and averages with `scandal_merge_count` and `scandal_merge_avg`.

```text
Before: AGGREGATE(GROUP BY status; count(*), avg(amount), count(DISTINCT customer)) -> GET(orders)
After:  AGGREGATE(GROUP BY k0; scandal_merge_count(a0), scandal_merge_avg(a1, a2), count(DISTINCT k1))
          -> GET(orders, Grouped Keys: $.status, $.customer; Grouped Measures: count(*), wide_sum($.amount), count($.amount))
```

Declines when:

- The query uses `ROLLUP`, `CUBE`, multiple `GROUPING SETS`, or `GROUPING()`.
- Two `DISTINCT` aggregates use different `FILTER` clauses, or `DISTINCT` wraps anything other than `count`.
- An aggregate uses `ORDER BY`, an unsupported function, or an unsupported key or measure type.

### Distinct

Matches `SELECT DISTINCT` over a scan through projections, `WHERE`, or constant `LIMIT`/`OFFSET` on unfiltered input ([`distinct.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/distinct.cpp)). Batch deduplication shrinks the input to DuckDB's `DISTINCT`.

```text
Before: DISTINCT(status, customer) -> GET(orders)
After:  DISTINCT(k0, k1) -> GET(orders, Grouped Keys: $.status, $.customer)
```

Declines when:

- The query uses `DISTINCT ON (...)` or an ordered distinct.
- An expression or filter uses an unsupported function or key type.

### UNNEST

Matches `UNNEST(list_col)` over a scan or view. For one list, ScanDAL evaluates safe element filters and prunes unread struct subfields before expansion. For side-by-side lists, ScanDAL pads shorter lists with nulls before filtering the expanded row ([`unnest.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/unnest.cpp)). Volatile or throwing filters stay in DuckDB.

When one expansion produces a list of structs for a second `UNNEST`, DuckDB performs the second expansion. If only named fields of its elements are used, ScanDAL can skip the other fields while reading the first list. Selecting the whole element keeps all fields.

```sql
SELECT customer, item.sku
FROM (SELECT customer, status, UNNEST(items) AS item FROM scandal_parquet('orders/*.parquet'))
WHERE item.price > 50 AND status = 'refunded';
```

```text
Before: FILTER(item.price > 50 AND status = 'refunded') -> UNNEST(items) -> GET(orders)
After:  GET(orders, Filters: ($.status = "refunded"), Unnest: items, Unnest Element Filters: ($.price > 50i64))
```

Declines when:

- The query unnests multiple lists and the scan has a table filter on any of them.
- The list column is also projected or referenced elsewhere, or feeds `UNION`, `EXCEPT`, `INTERSECT`, or `PIVOT`.
- The scan selects the virtual row number or has a table filter on the list column other than a simple `IS NOT NULL`.

### Scalar functions

Filters, grouping keys and measures can contain any deterministic DuckDB scalar function. The adapter translates the functions that ScanDAL can use for pruning or run faster on encoded data, such as comparisons, prefixes and list lengths. For the others it hands over DuckDB's own bound expression, and ScanDAL's workers evaluate it with DuckDB's executor ([`opaque.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/convert/opaque.rs)). The results are therefore DuckDB's, collations and error messages included. On a dictionary column the function runs once per entry when it can't fail:

```sql
SELECT lower(status), sum(amount) FROM scandal_parquet('orders/*.parquet') GROUP BY 1;
```

Filters keep the order in which DuckDB would have run them, so a cast that can fail never sees a row that an earlier condition removed.

Declines when:

- The function is volatile (`random()`), depends on row order, or refers to an outer query.
- An input or the result has the type `NULL`, or a type such as `JSON` that adds a name to another type.
- The expression appears only in the final `SELECT` list. DuckDB computes it from the vectors that the scan returns.

### Residual filter guards

Matches a `FILTER` left above a scan that mixes a throwing condition with a safe guard ([`unnest.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/unnest.cpp)). Stacking the guard underneath stops DuckDB from running the cast on excluded rows:

```sql
SELECT * FROM scandal_parquet('orders/*.parquet')
WHERE sign(amount) = 0 AND CAST(note AS TINYINT) = 1;
```

```text
Before: FILTER(CAST(note AS TINYINT) = 1, sign(amount) = 0) -> GET(orders)
After:  FILTER(CAST(note AS TINYINT) = 1) -> FILTER(sign(amount) = 0) -> GET(orders)
```

Declines when:

- Fewer than two conditions remain, none can throw, or all can throw.
- Any condition is volatile.

### Top-N

DuckDB can pass leading grouping columns through column aliases to the final aggregate over a rewritten scan. A remaining `HAVING`, a computed projection, or a slice below the aggregate prevents this rewrite. The [grouped cutoff](../internals/runtime-filters.md#grouped-top-n) keeps boundary ties for the final merge, sort and slice.

Matches `ORDER BY ... LIMIT k` with optional `OFFSET` over a scan, including computed sort keys ([`topk.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/topk.cpp)). ScanDAL uses min/max statistics to prioritize files and row groups and tightens a cutoff as rows arrive when the filter cannot fail ([Runtime filters](../internals/runtime-filters.md)). DuckDB completes the sort with `TOP_N` or `ORDER BY` and `LIMIT`.

```text
Before: TOP_N(ORDER BY amount DESC LIMIT 10) -> GET(orders)
After:  TOP_N(ORDER BY amount DESC LIMIT 10) -> GET(orders, Top N: 10 + 0, 1 keys)
```

Declines when:

- A `WHERE` condition stayed above the scan.
- The leading key uses a UDF, a fallible expression, or an unsupported type. Later unsupported keys still push the leading prefix, keeping ties for DuckDB.
- `LIMIT` or `OFFSET` is not a constant integer.

### Limits

Matches a constant `LIMIT` with optional `OFFSET` over a scan, requesting `limit + offset` rows so the scan can skip later files and row groups ([`limit.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/limit.cpp)). DuckDB removes `LIMIT` for zero offset when the scan counts exact matches and has no remaining table filters, runtime filters, or Top-N. When DuckDB attaches a filter it will recheck, such as a runtime join filter, ScanDAL disables the scan row cap so DuckDB does not drop rows below the limit.

```text
Before: LIMIT(100) -> GET(orders, Filters: ($.status = "refunded"))
After:  GET(orders, Filters: ($.status = "refunded"), Scan Limit: 100)
```

Declines when:

- `LIMIT` or `OFFSET` is a percentage or non-constant.
- A `WHERE` condition stayed above the scan.

### Projections

Matches computed `SELECT` expressions directly above a scan ([`project.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/rules/project.cpp)), avoiding intermediate exports and evaluating expressions directly on encoded columns such as dictionaries ([Decoding](../internals/decoding.md)). DuckDB also pushes `strlen`, list `len` or `array_length`, widening integer casts, and struct fields per column even when other expressions stay in DuckDB.

A filter that remains in DuckDB can reuse a computed output by name. The rewrite requires a deterministic expression that every branch of the filter evaluates. All filter inputs must be available in the output, and moving the projection must preserve any guards on expressions that can fail.

For variable-length lists of integers up to 64 bits, ScanDAL can return `list_count(v)` or `list_sum(v)` directly. It also sums the results of `list_transform(v, lambda x: x IS NOT NULL)` and comparisons of the form `x = 2` with an integer literal. An empty list has count zero and sum null. On a nonempty list of only nulls, the first predicate sums to zero and the comparison sums to null. DuckDB receives `BIGINT` counts and `HUGEINT` sums, so a surrounding division, cast or aggregate can keep its original semantics.

```text
-- Four input columns
Before: PROJECTION(customer, amount > 100) -> GET(orders)
After:  PROJECTION(expr_4, expr_5) -> GET(orders, SELECT projections: expr_4: $.customer, expr_5: ($.amount > 100i64))
```

Declines when:

- Every `SELECT` item is a plain column reference.
- A UDF, an unsupported built-in, checked integer arithmetic, division, or a fallible cast prevents pushing the whole projection. Supported list reductions can still push below these expressions. Floating-point `+`, `-`, `*` on matching `FLOAT` or `DOUBLE` columns does push.

### Position joins

Matches an `INNER JOIN` on equality between a scan's named `position` column and a `UBIGINT` column, with no extra conditions ([`table_scan.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/cpp/table_scan.cpp)). `SCANDAL_TAKE` looks up rows by position and shares page decodes across batches ([Row positions](../internals/positions.md)):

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

- The join is not `INNER`, or has extra `ON` conditions or non-equality conditions.
- The scan lacks a named `position` option, or the other key is not `UBIGINT`.
- The scan has pushed filters, projections, or struct extracts.

### Spatial overrides

Call `db.register_spatial_overrides()` after `LOAD spatial` to override `ST_DWithin`, `ST_Intersects`, `ST_Contains`, and `ST_Within` ([`spatial_overrides.cpp`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/cpp/spatial_overrides.cpp)). The overrides let filters on non-nullable native Vortex geometry push through views. Filter pushdown requires matching coordinate systems and a constant radius for `ST_DWithin`. `ST_Distance` pushes without an override. In joins the rule restores DuckDB's original functions so the spatial join planner can run.

```text
Before: ANY_JOIN(default.st_intersects(a.geom, b.geom))
After:  ANY_JOIN(system.st_intersects(a.geom, b.geom))
```

Declines when:

- DuckDB has no matching system overload for the call.
- The call is in `WHERE` rather than a join condition.

## Threads, I/O and memory

Local scans run on DuckDB's pipeline threads via `SET threads`. Remote scans use DuckDB's async pool via `SET async_threads`, falling back to pipeline threads when zero, while waiting tasks yield to DuckDB's scheduler.

ScanDAL reads file contents through DuckDB's file system with `httpfs`, secrets, and virtual file systems. Remote files need a stable version. Uncompressed local files share handles across workers for parallel reads, and local files that change after opening fail validation.

By default, remote reads use DuckDB's external file cache with ScanDAL's [merged byte ranges](../internals/io.md), though cold opens still pay DuckDB's initial metadata request. A bounded cache per connection reuses parsed footers, page indexes, and dictionaries for unchanged files with stable versions.

Decoded value buffers use DuckDB's allocator with a 32 MiB idle pool per database unless `VORTEX_DUCKDB_ALLOCATOR=0` is set. ScanDAL's working memory, the idle pool, and the 64 MiB per-scan vector conversion cache report under `EXTENSION` in `duckdb_memory()`. ScanDAL uses `memory_limit` as a soft memory budget to avoid deadlock ([Memory and caching](../internals/memory.md)).

Scans preserve insertion order when downstream operators need it and drop ordering under aggregates or Top-N. Batches export directly into DuckDB vectors without Arrow conversion, preserving supported dictionary, constant, and signed sequence encodings. Run-end arrays export as constant, dictionary, or flat vectors.

Interrupting a query cancels the scan, drains queued remote reads, and returns an interrupt error. DuckDB's progress bar tracks completed bytes against estimated scan size.

## Limits

- SQL cannot register formats. A custom Rust extension can embed the `scandal-duckdb-adapter` crate and call `DatabaseRef::register_formats`.
- `scandal_delta`, `scandal_iceberg`, and `scandal_lance` take one path and reject file-listing options; pass `version` to `scandal_lance` to pin a snapshot.
- `scandal_duckdb` rejects `.duckdb` files with an uncheckpointed write-ahead log; run `CHECKPOINT` first.
- `scandal_take_*` overlaps remote reads when the async pool is available. Waiting workers block because DuckDB's `in_out_function` callback has no resumable interrupt state, so keep key streams small or use a filtered scan when most rows match.
- DuckDB's `get_partition_stats` and `set_partitions_to_scan` expect an indexed partition list with no callback to fetch missing stats during optimization, and `get_partition_data` / `set_scan_order` do not advertise general sorted column output. ScanDAL prunes files at execution and DuckDB still plans a sort; use `ORDER BY ... LIMIT` so Top-N skips files early.
- In the TPC-DS scale factor 10 comparison, Q17, Q25, Q29, and Q72 run more slowly with ScanDAL than with DuckDB's Parquet reader. DuckDB chooses a slower join order for them, even when it plans with measured row counts. Check `EXPLAIN` or use `read_parquet` for those queries.
- ScanDAL reports no bounds for `HUGEINT` columns or floats that may contain `NaN`. Filters that run as DuckDB functions, such as `ILIKE` or a division, can't use minimum and maximum statistics, though they do skip data that is entirely null.
