# DuckDB pushdown reference

Calling `scandal_duckdb::initialize` registers the ScanDAL table-function hooks and optimizer passes. See [ScanDAL in DuckDB](../engines/duckdb.md) for setup. Setting `SET scandal_aggregate_pushdown = false` switches off ungrouped aggregate, grouped aggregate, `DISTINCT`, and grouped Top-N pushdown. Its default is `true`, and the other rewrites have no adapter setting. When a rewrite declines, DuckDB executes the operator itself.

Inspect plans with `EXPLAIN (FORMAT JSON)`. The plan excerpts below are abbreviated from `physical_plan`.

| Query shape | Scan plan clue | Operator above scan | Section |
| --- | --- | --- | --- |
| `SELECT` columns and expressions | `Projections:` or `SELECT projections:` | `PROJECTION` stays | [Projections](#projections) |
| `WHERE` predicates | `Filters:` | `FILTER` removed | [Filters](#filters) |
| Hash join probe scan | `IN PRF(...)` or `IN BF(...)` | `HASH_JOIN` stays | [Runtime filters](#runtime-filters) |
| DuckDB scalar functions | `scandal.duckdb.scalar` | Depends on enclosing rule | [Scalar functions](#scalar-functions) |
| Two residual `FILTER`s | None | Stacked `FILTER`s stay | [Residual filter guards](#residual-filter-guards) |
| Constant `LIMIT` and `OFFSET` | `Scan Limit:` | `LIMIT` removed or stays | [Limits](#limits) |
| `ORDER BY ... LIMIT` | `Top N:` | `TOP_N` or `ORDER BY` stays | [Top-N](#top-n) |
| Aggregates, no `GROUP BY` | `Aggregations:` | `UNGROUPED_AGGREGATE` removed | [Ungrouped aggregates](#ungrouped-aggregates) |
| `GROUP BY` aggregates | `Grouped Keys:`, `Grouped Measures:` | `HASH_GROUP_BY` stays | [Grouped aggregates](#grouped-aggregates) |
| `SELECT DISTINCT` | `Grouped Keys:` | `HASH_GROUP_BY` stays | [Distinct](#distinct) |
| Single-column `UNNEST(list)` | `Unnest:` | `UNNEST` removed | [UNNEST](#unnest) |
| `INNER JOIN` on `position` | `SCANDAL_TAKE` | Join removed | [Joins on row position](#joins-on-row-position) |
| `ST_*` on Vortex geometry | `Filters:` | `FILTER` removed, joins stay | [Spatial filters and joins](#spatial-filters-and-joins) |

A residual filter is a predicate that stays in a `FILTER` operator for DuckDB to evaluate.

## Projections

DuckDB passes referenced columns and struct subfields to the scan so unread data is neither read nor decoded. Computed `SELECT` expressions also move into the scan through per-column pushdown or whole-projection pushdown, running directly on encoded pages before export ([Staying encoded](../internals/encoded.md)).

```sql
SELECT customer, amount > 100
FROM scandal_parquet('orders/*.parquet');
```

```text
PROJECTION (expr_4, expr_5)
SCANDAL_PARQUET
  SELECT projections: expr_4: $.customer
                      expr_5: ($.amount > 100i64)
```

`PROJECTION` stays above the scan even on success to preserve column aliases and bindings. Whole-projection pushdown shows `SELECT projections:` with `expr_N` slots, where `N` starts at the scan's source column count (here, four columns). Per-column pushdown keeps the original column name, such as `customer: cast(byte_length($.customer), i64)` for `strlen(customer)`. Plain column pruning lists only the needed columns under `Projections:`.

- Column and struct-subfield pruning requires a row-emitting scan, not an aggregate or `DISTINCT`.
- Per-column pushdown requires a built-in `strlen` on strings, one-argument `len`, `length`, or `array_length` on `LIST` or `ARRAY`, or an infallible integer-to-integer cast on a physical non-struct column.
- Whole-projection pushdown requires a `PROJECTION` directly above a row-emitting `scandal_*` scan with no `WITH ORDINALITY`, `UNNEST`, aggregate, or `DISTINCT`.
- Whole-projection pushdown requires at least one computed output.
- Every output must use only the natively translated built-in operations below and match ScanDAL's emitted return type.

| Category | Native operations |
| --- | --- |
| Comparisons and logic | `=`, `<>`, `<`, `<=`, `>`, `>=`, `IS [NOT] DISTINCT FROM`, `BETWEEN`, `IN`, `NOT IN`, `IS [NOT] NULL`, `NOT`, `AND`, `OR` |
| Strings | Case-sensitive `LIKE`/`NOT LIKE`, `contains`, `prefix`, `strlen` |
| Lists and structs | One-argument `len`, `length`, `array_length` on `LIST` or `ARRAY`, `struct_extract` |
| Casts and spatial | Infallible integer-to-integer casts, native Vortex spatial calls |

`IN` and `NOT IN` require literal lists. `LIKE`, `NOT LIKE`, `contains`, and `prefix` require a constant pattern on `VARCHAR`.

When any output fails whole-projection pushdown (such as arithmetic or a UDF), `SELECT projections:` has no `expr_N` slots and DuckDB evaluates the expressions in `PROJECTION`. Eligible `strlen`, list-length, and integer-cast columns can still push individually under their original column names.

## Filters

`WHERE` predicates move into the scan through DuckDB's table-filter and complex-filter hooks, removing `FILTER`. ScanDAL skips files, row groups, and pages from [facts](glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") and decodes other columns only for surviving rows ([The evidence lattice](../internals/evidence.md)).

```sql
SELECT customer, amount
FROM scandal_parquet('orders/*.parquet')
WHERE day = DATE '2026-03-14' AND status = 'refunded';
```

```text
SCANDAL_PARQUET
  Filters: ($.day = 2026-03-14)
           ($.status = "refunded")
```

When a scan sets `position='pos'`, pushed predicates on `pos` restrict the scan's row set directly and remove `FILTER` without adding a `Filters:` line.

- Every pushed predicate must be consistent, non-volatile (unlike `random()`), and free of query parameters.
- Natively translated predicates use the operations below. Other deterministic DuckDB expressions push only on `scandal_*` scans under [Scalar functions](#scalar-functions).
- A predicate that can throw (such as checked arithmetic, division, or a fallible cast) pushes through the complex-filter hook only when DuckDB offers it alone to that hook. DuckDB can offer terms separately, or several together. When several terms arrive together, throwing predicates remain in DuckDB so evaluation order is settled first.
- On a `position='col'` scan, a pushed position predicate must be a single equality, an `IN` list of non-negative integer constants, or a comparison (`<`, `<=`, `>`, `>=`) with a non-negative integer constant.

| Category | Native operations |
| --- | --- |
| Comparisons and logic | `=`, `<>`, `<`, `<=`, `>`, `>=`, `IS [NOT] DISTINCT FROM`, `BETWEEN`, `IN`, `NOT IN`, `IS [NOT] NULL`, `NOT`, `AND`, `OR` |
| Strings | Case-sensitive `LIKE`/`NOT LIKE`, `contains`, `prefix`, `strlen` |
| Lists and structs | One-argument `len`, `length`, `array_length` on `LIST` or `ARRAY`, `struct_extract` |
| Casts and spatial | Infallible integer-to-integer casts, native Vortex spatial calls |

`IN` and `NOT IN` require literal lists. `LIKE`, `NOT LIKE`, `contains`, and `prefix` require a constant pattern on `VARCHAR`.

Two kinds of predicates stay in DuckDB so its optimizer can simplify the plan. An integer equality outside the scan's min/max bounds stays so DuckDB can fold the subtree to `Empty Result` in text `EXPLAIN`. An `IS NULL` or `IS NOT NULL` predicate on a column proven to have no nulls also stays. Any residual predicate above the scan blocks ScanDAL's `LIMIT` and Top-N rewrites.

## Runtime filters

Hash joins attach a [runtime filter](glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") to the probe scan as an optional DuckDB table filter. ScanDAL uses it to discard non-matching files, row groups, pages, and rows while DuckDB's `HASH_JOIN` stays in the plan to confirm every match ([Runtime filters](../internals/runtime-filters.md)).

Here `selected_keys` is a separate build relation whose `order_id` column matches the scan's key type. Use `EXPLAIN (ANALYZE, FORMAT JSON)` because DuckDB chooses and attaches runtime filters at execution time.

```sql
EXPLAIN (ANALYZE, FORMAT JSON)
SELECT o.customer, o.amount
FROM scandal_parquet('orders/*.parquet') o
JOIN selected_keys k ON o.order_id = k.order_id;
```

```text
HASH_JOIN
  SCANDAL_PARQUET
    Filters: ... IN PRF(...)
```

Bloom filters appear as `IN BF(...)` on the `Filters:` line. Dynamic min/max bounds appear as DuckDB dynamic filters.

- The scan must be the probe input of the hash join.
- DuckDB must choose a dynamic min/max filter, an `IN` filter, an initialized prefix-range filter (`IN PRF(...)`), or a sealed Bloom filter (`IN BF(...)`) for a scan column.
- Prefix-range and Bloom filters support integer (`TINYINT` through `UBIGINT`), `VARCHAR`, `DATE`, and `DECIMAL` probe columns, plus `BIGINT` narrowed by DuckDB's default `TRY_CAST` to `INTEGER`.
- For Bloom filters, neither the probe column nor the build key may carry a type alias such as `JSON`.
- Row-group and page min/max range pruning applies only to integer prefix-range filters when nulls are dropped or the probe column is non-nullable. Other supported keys and Bloom filters prune per batch.

Because `HASH_JOIN` confirms every match, an unsupported or unavailable optional filter is ignored while the scan continues normally.

## Scalar functions

Deterministic DuckDB scalar expressions without native translation (such as `ILIKE`, `suffix`, `lower`, `regexp_matches`, arithmetic, division, and casts) wrap as `scandal.duckdb.scalar` and run inside ScanDAL workers via DuckDB's expression executor ([Staying encoded](../internals/encoded.md)).

```sql
SELECT lower(status), sum(amount)
FROM scandal_parquet('orders/*.parquet')
GROUP BY 1;
```

```text
HASH_GROUP_BY
  SCANDAL_PARQUET
    Grouped Keys:     scandal.duckdb.scalar($.status, opts=lower(status))
    Grouped Measures: wide_sum($.amount)
```

Expressions evaluated through `scandal.duckdb.scalar` cannot prune with min/max statistics. Strict expressions, where a null input forces a null result, still skip all-null data.

- The expression must appear in a filter, grouping key, `SELECT DISTINCT` key, or aggregate measure on a `scandal_*` scan. Expressions needing this fallback in the final `SELECT` list stay in DuckDB. Native projections use [Projections](#projections).
- Every function in the expression must be consistent, non-volatile, and independent of row order, with no query parameters or outer-query references.
- The expression must reference at least one scan column and serialize with DuckDB's binary serializer.
- Every input column and the result type must match ScanDAL's emitted DuckDB type and collation.
- Input and result types cannot contain `NULL` at any nesting depth or carry a custom type alias such as `JSON`.
- When DuckDB offers several filter terms together to the complex-filter hook, throwing expressions are left in DuckDB. They can still enter through an aggregate or `DISTINCT` rewrite that preserves filter order.
- The linked DuckDB library version must be `v2.0.0`.

To disable scalar functions inside grouping keys, `DISTINCT` keys, and aggregate measures, set `SET scandal_aggregate_pushdown = false`.

## Residual filter guards

When a single residual `FILTER` above a scan still holds both a throwing predicate and a non-throwing guard, the adapter splits it into two stacked `FILTER` operators with the safe guard underneath. Running the guard first prevents DuckDB from evaluating a throwing cast or division on excluded rows.

```sql
SELECT *
FROM scandal_parquet('orders/*.parquet')
WHERE sign(amount) = 0 AND CAST(note AS TINYINT) = 1;
```

On a `scandal_*` scan, a deterministic guard like `sign(amount) = 0` can itself push into the scan. When both predicates remain in one residual `FILTER`, the plan splits conditionally:

```text
FILTER (CAST(note AS TINYINT) = 1)
  FILTER (sign(amount) = 0)
    SCANDAL_PARQUET
```

- A single residual `FILTER` must sit directly above a scan, or pass-through column projections over a scan, that was not rewritten by `UNNEST`.
- That residual `FILTER` must contain at least one predicate that can throw and at least one non-throwing predicate.
- No predicate in that `FILTER` may be volatile.

## Limits

A constant `LIMIT` with optional `OFFSET` sets `Scan Limit: limit + offset` on the scan so ScanDAL stops once enough surviving rows are produced and skips unread files and row groups.

```sql
SELECT customer, amount
FROM scandal_parquet('orders/*.parquet')
WHERE status = 'refunded'
LIMIT 100;
```

```text
SCANDAL_PARQUET
  Filters:    ($.status = "refunded")
  Scan Limit: 100
```

- `LIMIT` must be a constant integer row count, not a percentage or expression.
- `OFFSET` must be unset or a constant integer whose sum with `LIMIT` does not overflow.
- Only projections may sit between `LIMIT` and a row-emitting `scandal_*` scan, with no residual `FILTER`, `ORDER BY`, `TOP_N`, aggregate, `DISTINCT`, or `UNNEST`.
- The scan must not use `WITH ORDINALITY`, `SAMPLE`, or explicit row-group ordering.

Whether `LIMIT` disappears depends on three cases:

- **Exact survivors and `OFFSET 0`:** DuckDB's `LIMIT` operator is removed.
- **Non-zero `OFFSET` or host rechecks:** `LIMIT` stays above the scan alongside `Scan Limit` when `OFFSET` is non-zero, or when table filters, dynamic filters, optional runtime filters, or a pushed Top-N remain.
- **Active optional runtime filter:** `Scan Limit` can remain printed in the plan while execution ignores the row cap so DuckDB does not drop rows below the limit.

## Top-N

`ORDER BY ... LIMIT k` with optional `OFFSET` records leading sort keys and `limit + offset` on the scan (`Top N: limit + offset, N keys`). ScanDAL prioritizes promising files and row groups from statistics and tightens a cutoff as rows or groups arrive, while DuckDB's `TOP_N`, or `ORDER BY` and `LIMIT`, stays in the plan to finish the sort ([Runtime filters](../internals/runtime-filters.md#top-n-and-the-order-of-visiting)).

```sql
SELECT customer, amount
FROM scandal_parquet('orders/*.parquet')
ORDER BY amount DESC
LIMIT 10;
```

```text
TOP_N
  SCANDAL_PARQUET
    Top N: 10 + 0, 1 keys
```

If only a leading prefix of `ORDER BY` keys pushes (for example, `1 keys` on a two-key `ORDER BY`), the scan ranks by that prefix and keeps boundary ties at the cutoff for DuckDB to sort.

On a grouped query, Top-N pushes only when `ORDER BY` leads with a grouping key, such as `ORDER BY status DESC LIMIT 5`. Ordering by a measure such as `ORDER BY sum(amount) DESC LIMIT 5` stays in DuckDB. When grouped Top-N pushes, `Top N` appears alongside `Grouped Keys` and `Grouped Measures`.

Shared conditions:

- `LIMIT` must be a constant integer, and `OFFSET` must be unset or a constant integer.
- No `WHERE` or `HAVING` filter may remain above the scan, or above the aggregate for grouped Top-N.
- DuckDB must have resolved each pushed key's sort direction and null order before optimization.

Plain Top-N conditions:

- Only projections may sit between `TOP_N` or `ORDER BY` and a row-emitting `scandal_*` scan. Between `LIMIT` and `ORDER BY`, only column-alias projections are allowed.
- The scan must not use `WITH ORDINALITY`, `SAMPLE`, `UNNEST`, aggregate, `DISTINCT`, or explicit row-group ordering.
- The leading sort key must translate natively, cannot fail, and must not be dynamic.
- The leading sort key must be a primitive, `BOOLEAN`, `VARCHAR`, `BLOB`, `DECIMAL`, or integer-backed temporal type (`DATE`, `TIME`, `TIMESTAMP`).

Grouped Top-N conditions:

- The aggregate below `ORDER BY ... LIMIT` must be rewritten by [Grouped aggregates](#grouped-aggregates) without a row slice (`LIMIT`/`OFFSET` below the aggregate) or optional runtime filters.
- Only column-alias projections may sit between the aggregate and `TOP_N` or `ORDER BY`.
- Every `ORDER BY` key must be a plain column reference, and the leading key must map to a supported grouping key.

Cutoff sharing across workers has stricter rules than ranking eligibility:

- Plain Top-N still ranks surviving rows when a pushed `WHERE` predicate can throw, but shares no cutoff and skips no files.
- Grouped Top-N withholds its cutoff when any pushed filter, grouping key, or measure input can throw, when a measure cannot merge reordered partials, or when the leading key is floating-point. Checked `TINYINT` and `SMALLINT` `sum` or `avg`, and checked `INTEGER` `sum`, withhold the cutoff. Ordinary unordered `FLOAT` and `DOUBLE` `sum` and `avg` permit reordered partials.

To disable grouped Top-N, set `SET scandal_aggregate_pushdown = false`, which disables the grouped aggregate rewrite underneath it. Plain Top-N has no adapter setting.

## Ungrouped aggregates

Aggregates with no `GROUP BY` move into the scan and remove DuckDB's `UNGROUPED_AGGREGATE` operator. ScanDAL can answer counts, extrema, and eligible sums and averages directly from file metadata without decoding pages ([Aggregates](../internals/aggregates.md)).

```sql
SELECT count(*), max(amount)
FROM scandal_parquet('orders/*.parquet');
```

```text
SCANDAL_PARQUET
  Aggregations: count(*)
                max($.amount)
```

- Every aggregate must be a built-in `count(*)`, `count`, `min`, `max`, `sum`, `sum_no_overflow`, `avg`, `mean`, or `any_value`, with no `ORDER BY` inside the aggregate and no state export mode. Compensated floating-point aggregates such as `fsum` and `favg`, and aggregates with `ORDER BY`, stay in DuckDB.
- Only projections, `WHERE` filters, or constant `LIMIT`/`OFFSET` may sit between `UNGROUPED_AGGREGATE` and the scan.
- The scan must be a `scandal_*` scan with no `WITH ORDINALITY`, `SAMPLE`, `UNNEST`, or explicit row-group ordering.
- Every intervening `WHERE` filter must push into the scan.
- A `LIMIT`/`OFFSET` below the aggregate requires an unfiltered input with contiguous physical rows without gaps or deletes.
- Any `FILTER (WHERE ...)` clause and its aggregate argument must be non-throwing.
- A single-branch non-throwing `CASE` translates natively. Other deterministic `CASE` expressions can still push via [Scalar functions](#scalar-functions).
- `any_value` requires a direct scan column or one column-alias projection, with no `DISTINCT`, `FILTER`, computed argument, residual `WHERE` filter, or dynamic filters.

| Aggregate | Supported input types |
| --- | --- |
| `count(*)`, `count` | Any type |
| `sum`, `sum_no_overflow` | Signed integers, `FLOAT`, `DOUBLE`, `DECIMAL`, `BOOLEAN` |
| `avg`, `mean` | Signed integers, `FLOAT`, `DOUBLE`, `DECIMAL` |
| `min`, `max` | Most types, no `LIST` or `ARRAY` |
| `any_value` | Most types |

Signed integers cover `TINYINT` through `BIGINT`, excluding unsigned integers and `HUGEINT`. `DECIMAL` sums require a `DECIMAL(38, scale)` output type. Ordinary unordered `FLOAT` and `DOUBLE` `sum`, `sum_no_overflow`, `avg`, and `mean` bind with permission to regroup additions. `BOOLEAN` sums push only on a direct scan column without `FILTER` or a computed argument. `min`, `max`, and `any_value` exclude `UNION`, `VARIANT`, `UUID`, fixed-size binary, and native geometry, including inside nested structs, lists, and maps.

Two ungrouped shapes keep `UNGROUPED_AGGREGATE` above the scan so DuckDB performs the final merge or division:

- **Ungrouped `DECIMAL` `avg` or `mean`:** emits a constant `true` grouping key with `decimal_sum` and `count` measures.

```text
UNGROUPED_AGGREGATE
  Aggregates: scandal_merge_avg(#1, #2)
  SCANDAL_PARQUET
    Grouped Keys:     true
    Grouped Measures: decimal_sum($.price)
                      count($.price)
```

- **A lone ungrouped `count(DISTINCT x)`:** emits `x` as a grouping key with no `Grouped Measures`.

```text
UNGROUPED_AGGREGATE
  Aggregates: count(DISTINCT #0)
  SCANDAL_PARQUET
    Grouped Keys: $.customer
```

If other measures appear alongside `count(DISTINCT x)`, `Grouped Measures` lists them.

Switch off with `SET scandal_aggregate_pushdown = false`. The default is `true`.

## Grouped aggregates

`GROUP BY` aggregates pre-aggregate each [batch](glossary.md#batch "A run of result rows handed to the host at once.") inside the scan, shrinking the rows DuckDB's `HASH_GROUP_BY` merges ([Aggregates](../internals/aggregates.md)). DuckDB keeps `HASH_GROUP_BY` and merges partial counts with `scandal_merge_count`, partial averages with `scandal_merge_avg`, partial sums with `sum` or `sum_no_overflow`, and `count(DISTINCT ...)` over deduplicated keys.

```sql
SELECT status, count(*), avg(amount), count(DISTINCT customer)
FROM scandal_parquet('orders/*.parquet')
GROUP BY status;
```

```text
HASH_GROUP_BY
  Aggregates: scandal_merge_count(#2), scandal_merge_avg(#3, #4), count(DISTINCT #1)
  SCANDAL_PARQUET
    Grouped Keys:     $.status, $.customer
    Grouped Measures: count(*)
                      wide_sum($.amount)
                      count($.amount)
```

- The query must use a single grouping set covering all `GROUP BY` keys (no `ROLLUP`, `CUBE`, multiple `GROUPING SETS`, or `GROUPING()`).
- Every aggregate must be a built-in `count(*)`, `count`, `min`, `max`, `sum`, `sum_no_overflow`, `avg`, or `mean`, excluding `any_value`, with no `ORDER BY` inside the aggregate and no state export mode. Compensated floating-point aggregates such as `fsum` and `favg`, and aggregates with `ORDER BY`, stay in DuckDB.
- Any `DISTINCT` aggregate must be `count(DISTINCT ...)`. Multiple `count(DISTINCT ...)` aggregates must share the same `FILTER (WHERE ...)` clause.
- Only projections, `WHERE` filters, or constant `LIMIT`/`OFFSET` may sit between `HASH_GROUP_BY` and the scan.
- The scan must be a `scandal_*` scan with no `WITH ORDINALITY`, `SAMPLE`, `UNNEST`, or explicit row-group ordering.
- Every intervening `WHERE` filter must push into the scan.
- A `LIMIT`/`OFFSET` below the aggregate requires an unfiltered input with contiguous physical rows without gaps or deletes.
- Any `FILTER (WHERE ...)` clause and its aggregate argument must be non-throwing.
- A single-branch non-throwing `CASE` translates natively. Other deterministic `CASE` expressions can still push via [Scalar functions](#scalar-functions).
- Grouping keys and measure arguments must translate natively or as deterministic `scandal.duckdb.scalar` expressions, with types matching ScanDAL's output. Native translation here adds `minute`, `date_trunc('minute', ...)`, and decimal `+`, `-`, and `*`.

| Role | Supported types |
| --- | --- |
| Grouping keys | Most types |
| `count(*)`, `count` | Any type |
| `sum`, `sum_no_overflow`, `avg`, `mean` | Signed integers, `FLOAT`, `DOUBLE`, `DECIMAL` |
| `min`, `max` | Most types, no `LIST` or `ARRAY` |

Signed integers cover `TINYINT` through `BIGINT`, excluding unsigned integers and `HUGEINT`. `DECIMAL` sums require a `DECIMAL(38, scale)` output type. Ordinary unordered `FLOAT` and `DOUBLE` `sum`, `sum_no_overflow`, `avg`, and `mean` bind with permission to regroup additions. Grouping keys, `min`, and `max` exclude `UNION`, `VARIANT`, `UUID`, fixed-size binary, and native geometry, including inside nested structs, lists, and maps.

Switch off with `SET scandal_aggregate_pushdown = false`. The default is `true`.

## Distinct

`SELECT DISTINCT` deduplicates keys per batch inside the scan before DuckDB deduplicates globally in `HASH_GROUP_BY` ([Aggregates](../internals/aggregates.md)).

```sql
SELECT DISTINCT status, customer
FROM scandal_parquet('orders/*.parquet');
```

```text
HASH_GROUP_BY
  SCANDAL_PARQUET
    Grouped Keys: $.status, $.customer
```

No `Grouped Measures` line appears because only distinct keys are emitted.

- The query must use plain `SELECT DISTINCT`, not `DISTINCT ON (...)` or an ordered distinct.
- Only projections, `WHERE` filters, or constant `LIMIT`/`OFFSET` may sit between `DISTINCT` and the scan.
- The scan must be a `scandal_*` scan with no `WITH ORDINALITY`, `SAMPLE`, `UNNEST`, or explicit row-group ordering.
- Every intervening `WHERE` filter must push into the scan.
- A `LIMIT`/`OFFSET` below `DISTINCT` requires an unfiltered input with contiguous physical rows without gaps or deletes.
- When a `PROJECTION` sits below `DISTINCT`, every projected column must be a distinct target. Without a `PROJECTION`, every column read by the scan must be output by the scan, with no filter-only column pruning.
- Every distinct key and pushed `WHERE` predicate must translate natively or as a deterministic `scandal.duckdb.scalar` expression with a type matching ScanDAL's output.
- Distinct keys cannot be `UNION`, `VARIANT`, `UUID`, fixed-size binary, or native geometry, including inside nested structs, lists, and maps.

Switch off with `SET scandal_aggregate_pushdown = false`. The default is `true`.

## UNNEST

Single-column `UNNEST(list_col)` moves into the scan and removes DuckDB's `UNNEST` operator, avoiding building list vectors only to unpack them ([Lists and UNNEST](../internals/lists.md)). Unread subfields of struct elements are pruned, and filters above `UNNEST` are placed by the columns they reference.

| Columns referenced | Where the filter runs | Plan label |
| --- | --- | --- |
| Parent columns only | Before expansion | `Filters:` |
| Unnested element only | Element space, before expanding parent columns | `Unnest Element Filters:` |
| Both parent and element | After expansion, in the scan | `Unnest Post Filters:` |

```sql
SELECT customer, item.sku
FROM (
    SELECT customer, status, UNNEST(items) AS item
    FROM scandal_parquet('orders/*.parquet')
)
WHERE item.price > 50 AND status = 'refunded';
```

```text
SCANDAL_PARQUET
  Filters:                ($.status = "refunded")
  Unnest:                 items
  Unnest Element Filters: ($.price > 50i64)
```

- `UNNEST` must expand a single list column directly from a row-emitting `scandal_*` scan or through pass-through column-alias projections (such as a view).
- The scan must have no `WITH ORDINALITY`, existing aggregate, `DISTINCT`, `UNNEST`, multi-column table filters, selected virtual row-number column, or pushed projection expression on the list column.
- The list column and its aliases must be referenced only by `UNNEST`, and no parent operator above it may consume child columns by position (such as `UNION` or `POSITIONAL JOIN`).
- Any existing table filter on the list column must be absent or a plain `IS NOT NULL` on that column.
- Pushed element and post filters must translate natively and contain no subqueries, aggregates, windows, parameters, volatile functions, or throwing expressions.
- Pushed element and post filters may reference only columns without prior pushed projection expressions.

If `UNNEST` pushes while an element or post filter is volatile, throwing, or not natively translatable, only that filter remains in a `FILTER` operator above the scan. Struct subfield pruning applies only when the struct element is accessed exclusively through field extracts, never as a whole struct.

## Joins on row position

An `INNER JOIN` on equality between a scan's named `position` column and a `UBIGINT` column rewrites to `SCANDAL_TAKE`. This removes the join and replaces a full scan with direct row lookups that share decoded pages across batches ([Random access](../internals/positions.md)).

Here `picked_rows` has a `pos` column of type `UBIGINT`. Pass `revision='...'` alongside `position='pos'` to verify saved positions against snapshot changes.

```sql
SELECT o.customer, o.note
FROM scandal_parquet('orders/*.parquet', position='pos') o
JOIN picked_rows k ON o.pos = k.pos;
```

```text
SCANDAL_TAKE
  picked_rows
```

- The join must be an `INNER JOIN` with one equality condition (`=`) between two plain `UBIGINT` column references and no extra `ON` predicates.
- One side must be a `scandal_*` scan bound with `position='col'` directly below the join, with no intervening `FILTER` or `PROJECTION`.
- The equality must match that position column to a `UBIGINT` column on the other side.
- The scan must have no `WITH ORDINALITY`, `SAMPLE`, table filters, pushed projections, filter-only column pruning, dynamic filters, struct subfield extracts, or other selected virtual columns.

There is no adapter setting to switch this rewrite off.

## Spatial filters and joins

`ST_Distance` returns a distance to compare, and comparisons on it push into `Filters:` alongside `ST_DWithin`, `ST_Intersects`, `ST_Contains`, and `ST_Within` on native Vortex geometry scans. When spatial overrides are registered, a pre-optimization pass restores DuckDB's `system` catalog functions inside join conditions so DuckDB's spatial join planner can still run.

Load DuckDB's `spatial` extension first. Call `db.register_spatial_overrides()?` after `LOAD spatial` when you need `ST_DWithin` pushdown or pushdown of `ST_Intersects`, `ST_Contains`, or `ST_Within` through a view. `ST_Distance` pushes without overrides.

```rust
use scandal_duckdb::DatabaseExt;

conn.query("LOAD spatial")?;
db.register_spatial_overrides()?;
```

```sql
SELECT count(*)
FROM scandal_vortex('places.vortex')
WHERE ST_Intersects(geom, ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'));
```

```text
SCANDAL_VORTEX
  Filters:      ...
  Aggregations: count(*)
```

- Every geometry column operand must be a non-nullable native Vortex geometry column (`Point`, `LineString`, `MultiPoint`, `Polygon`, `MultiLineString`, or `MultiPolygon`), not WKB.
- Every other geometry operand must be a constant `GEOMETRY` literal.
- Operands must have matching coordinate reference systems. An empty CRS string in Vortex differs from no CRS.
- `ST_DWithin` requires a constant numeric radius and `db.register_spatial_overrides()` called after `LOAD spatial`.
- Pushing `ST_Intersects`, `ST_Contains`, or `ST_Within` through a view also requires `db.register_spatial_overrides()` called after `LOAD spatial`.
- Join restoration applies to overridden `ST_DWithin`, `ST_Intersects`, `ST_Contains`, and `ST_Within` calls in join conditions when DuckDB's `system` catalog has a matching overload.

If DuckDB's `system` catalog has no matching overload for an overridden join call, the override stays in place and executes as a normal scalar call.
