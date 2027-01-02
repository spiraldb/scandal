# DuckDB pushdown reference

Calling `scandal_duckdb::initialize` registers the ScanDAL table-function hooks and optimizer passes ([ScanDAL in DuckDB](../engines/duckdb.md)). When a rewrite declines, DuckDB executes the operator itself. [Optimizer rules](../extend/optimizer-rules.md) explains what these rewrites have in common across engines. Inspect plans with `EXPLAIN (FORMAT JSON)`. The plan excerpts below are abbreviated from `physical_plan` using this small input and two helper tables:

```sql
COPY (
    SELECT 1::BIGINT AS order_id, DATE '2026-03-14' AS day, 'refunded' AS status,
           'alice' AS customer, 42::BIGINT AS amount, 'rush' AS note,
           [{'sku': 'A1', 'price': 60::BIGINT}] AS items
    UNION ALL
    SELECT 2, DATE '2026-03-14', 'paid', 'bob', 80, 'ok',
           [{'sku': 'B2', 'price': 20::BIGINT}]
) TO 'order_details.parquet' (FORMAT parquet);

CREATE TEMP TABLE selected_keys AS SELECT 1::BIGINT AS order_id;
CREATE TEMP TABLE picked_rows AS SELECT 0::UBIGINT AS pos;
```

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
| `UNNEST` of one or more lists | `Unnest:` | `UNNEST` removed | [UNNEST](#unnest) |
| `INNER JOIN` on `position` | `SCANDAL_TAKE` | Join removed | [Joins on row position](#joins-on-row-position) |
| `ST_*` on Vortex geometry | `Filters:` | `FILTER` removed, joins stay | [Spatial filters and joins](#spatial-filters-and-joins) |

## Common rules and native operations

Setting `SET scandal_aggregate_pushdown = false` switches off ungrouped aggregate, grouped aggregate, `DISTINCT`, and grouped Top-N pushdown. Its default is `true`, and the other rewrites have no adapter toggle.

Unless a section notes an exception, optimizer rewrites (`LIMIT`, `Top-N`, aggregates, `DISTINCT`, `UNNEST`, and `SCANDAL_TAKE`) require a `scandal_*` scan without any of these:

- `WITH ORDINALITY`, `SAMPLE`, or explicit row-group ordering
- an already pushed aggregate, `DISTINCT`, or `UNNEST`

A residual filter is any predicate left in a `FILTER` operator above the scan for DuckDB to evaluate. Residual filters block `LIMIT`, `Top-N`, aggregates, `DISTINCT`, and `SCANDAL_TAKE`.

Natively translated expressions in [Projections](#projections) and [Filters](#filters) support these built-in operations:

| Category | Native operations |
| --- | --- |
| Comparisons and logic | `=`, `<>`, `<`, `<=`, `>`, `>=`, `IS [NOT] DISTINCT FROM`, `BETWEEN`, `IN`, `NOT IN`, `IS [NOT] NULL`, `NOT`, `AND`, `OR` |
| Strings | Case-sensitive `LIKE`/`NOT LIKE`, `contains`, `prefix`, `strlen` |
| Lists and structs | One-argument `len`, `length`, `array_length` on `LIST` or `ARRAY`, `struct_extract`, integer `list_count` and `list_sum` as described below |
| Casts and spatial | Infallible integer-to-integer casts, decimal widening, decimal through precision 18 to `DOUBLE`, native Vortex spatial calls |

`IN` and `NOT IN` require literal lists. `LIKE`, `NOT LIKE`, `contains`, and `prefix` require a constant pattern on `VARCHAR`.

## Projections

DuckDB passes referenced columns and struct subfields to the scan so unreferenced fields are not decoded. Physical reads can still transfer unused bytes inside opening reads or bridged gaps ([I/O](../internals/io.md)). Computed `SELECT` expressions also move into the scan through per-column or whole-projection pushdown, running directly on encoded pages before export ([Staying encoded](../internals/encoded.md)).

```sql
SELECT customer, amount > 100
FROM scandal_parquet('order_details.parquet');
```

```text
PROJECTION (expr_7, expr_8)
SCANDAL_PARQUET
  SELECT projections: expr_7: $.customer
                      expr_8: ($.amount > 100i64)
```

`PROJECTION` stays above the scan even on success to preserve column aliases and bindings. Whole-projection pushdown shows `SELECT projections:` with `expr_N` slots starting at the source column count. Per-column pushdown keeps the original column name, such as `customer: cast(byte_length($.customer), i64)` for `strlen(customer)`. Plain column pruning lists needed columns under `Projections:`.

- Column and struct-subfield pruning requires a row-emitting scan.
- Per-column pushdown handles three cases on a physical non-struct column: `strlen` on strings, one-argument `len`, `length`, or `array_length` on `LIST` or `ARRAY`, or an infallible cast listed above.
- Whole-projection pushdown requires at least one computed output in a `PROJECTION` above a row-emitting `scandal_*` scan, looking through an intervening projection that only renames or reorders columns. That scan must have no `WITH ORDINALITY`, `UNNEST`, aggregate, or `DISTINCT`.
- Every whole-projection output must use only [Native operations](#common-rules-and-native-operations) and match ScanDAL's emitted return type.

When whole-projection pushdown fails, DuckDB can still push eligible `strlen`, list-length, and cast columns individually under their original names. It can also push list reductions below expressions it evaluates itself, and below a retained aggregate directly over the scan or its key-compression projection.

For variable-length lists of integers up to 64 bits, ScanDAL can return `list_count(v)` or `list_sum(v)` directly. It also sums the results of `list_transform(v, lambda x: x IS NOT NULL)` and comparisons of the form `x = 2` with an integer literal. An empty list has count zero and sum null. On a nonempty list of only nulls, the first predicate sums to zero and the comparison sums to null. DuckDB receives `BIGINT` counts and `HUGEINT` sums, so a surrounding division, cast or aggregate can keep its original semantics.

A filter that remains in DuckDB can reuse a computed output by name. The rewrite requires a deterministic expression that every branch of the filter evaluates. All filter inputs must be available in the output, and moving the projection must preserve any guards on expressions that can fail.

## Filters

`WHERE` predicates move into the scan through DuckDB's table-filter and complex-filter hooks, removing `FILTER`. ScanDAL skips files, row groups, and pages from [facts](glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") and decodes other columns only for surviving rows ([The evidence lattice](../internals/evidence.md)).

```sql
SELECT customer, amount
FROM scandal_parquet('order_details.parquet')
WHERE day = DATE '2026-03-14' AND status = 'refunded';
```

```text
SCANDAL_PARQUET
  Filters: ($.day = 2026-03-14)
           ($.status = "refunded")
```

On a `position='pos'` scan, pushed predicates on `pos` restrict the scan's row set directly and remove `FILTER` without adding a `Filters:` line.

- Every pushed predicate must be consistent, non-volatile (unlike `random()`), and free of query parameters.
- Predicates use [Native operations](#common-rules-and-native-operations), or fall back on `scandal_*` scans to [Scalar functions](#scalar-functions).
- A predicate that can throw (such as checked arithmetic, division, or a fallible cast) pushes through the complex-filter hook only when DuckDB offers it alone. When several terms arrive together, throwing predicates remain in DuckDB so evaluation order is settled first.
- Position predicates on `position='col'` must be a single equality, an `IN` list of non-negative integer constants, or `<`, `<=`, `>`, `>=` against a non-negative integer constant.

Two kinds of predicates stay in DuckDB so its optimizer can simplify the plan. An integer equality outside the scan's min/max bounds stays so DuckDB can fold the subtree to `Empty Result` in text `EXPLAIN`. An `IS NULL` or `IS NOT NULL` predicate on a column proven to have no nulls also stays.

## Runtime filters

Hash joins attach a [runtime filter](glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") to the probe scan as an optional DuckDB table filter. ScanDAL discards non-matching files, row groups, pages, and rows while DuckDB's `HASH_JOIN` stays in the plan to confirm every match ([Runtime filters](../internals/runtime-filters.md)).

Use `EXPLAIN (ANALYZE, FORMAT JSON)` because DuckDB attaches runtime filters at execution time:

```sql
EXPLAIN (ANALYZE, FORMAT JSON)
SELECT o.customer, o.amount
FROM scandal_parquet('order_details.parquet') o
JOIN selected_keys k ON o.order_id = k.order_id;
```

```text
HASH_JOIN
  SCANDAL_PARQUET
    Filters: ... IN PRF(...)
```

Bloom filters appear as `IN BF(...)` on `Filters:`, and dynamic min/max bounds appear as DuckDB dynamic filters.

- The scan must be the probe input of a hash join with an optional dynamic min/max filter, `IN` filter, initialized prefix-range filter (`IN PRF(...)`), or sealed Bloom filter (`IN BF(...)`).
- Prefix-range and Bloom filters support integers (`TINYINT` through `UBIGINT`), `VARCHAR`, `DATE`, and `DECIMAL`, plus `BIGINT` narrowed by DuckDB's default `TRY_CAST` to `INTEGER`.
- For Bloom filters, neither probe column nor build key may carry a type alias such as `JSON`.
- Row-group and page min/max pruning applies only to integer prefix-range filters when nulls are dropped or the probe column is non-nullable. Other supported keys and Bloom filters prune per batch.

Because `HASH_JOIN` confirms every match, an unsupported or unavailable optional filter is ignored while the scan continues normally.

## Scalar functions

Deterministic DuckDB scalar expressions without native translation, such as `ILIKE`, `suffix`, `lower`, `regexp_matches`, arithmetic, division, and casts, wrap as `scandal.duckdb.scalar` and run inside ScanDAL workers via DuckDB's expression executor ([Staying encoded](../internals/encoded.md)).

```sql
SELECT lower(status), sum(amount)
FROM scandal_parquet('order_details.parquet')
GROUP BY 1;
```

```text
HASH_GROUP_BY
  SCANDAL_PARQUET
    Grouped Keys:     scandal.duckdb.scalar($.status, opts=lower(status))
    Grouped Measures: wide_sum($.amount)
```

Expressions wrapped as `scandal.duckdb.scalar` cannot prune with min/max statistics. Only a strict expression, where a null input forces a null result, lets ScanDAL skip all-null ranges. A function that supplies a default for `NULL` cannot skip them.

- Applies to filters, grouping keys, `SELECT DISTINCT` keys, and aggregate measures on `scandal_*` scans. Final `SELECT` expressions needing this fallback stay in DuckDB.
- Every function must be consistent, non-volatile, and order-independent, with no query parameters or outer-query references.
- Must reference at least one scan column and serialize with DuckDB's binary serializer.
- Input columns and result type must match ScanDAL's emitted DuckDB type and collation, with no `NULL` type at any nesting depth and no custom type alias such as `JSON`.
- Throwing expressions left out of multi-term complex filters can still enter through an aggregate or `DISTINCT` rewrite that preserves filter order.
- Requires linked DuckDB version `v2.0.0`.

## Residual filter guards

When a single residual `FILTER` above a scan holds both a throwing predicate and a non-throwing guard, the adapter splits it into two stacked `FILTER` operators with the safe guard underneath so DuckDB does not evaluate the throwing predicate on excluded rows.

```sql
SELECT *
FROM scandal_parquet('order_details.parquet')
WHERE sign(amount) = 0 AND CAST(note AS TINYINT) = 1;
```

When neither predicate pushes into the scan, the residual `FILTER` splits conditionally:

```text
FILTER (CAST(note AS TINYINT) = 1)
  FILTER (sign(amount) = 0)
    SCANDAL_PARQUET
```

- Requires one residual `FILTER` directly above a scan, or pass-through column projections over a scan, without `UNNEST`.
- That `FILTER` must hold at least one throwing predicate, at least one non-throwing predicate, and no volatile predicates.

## Limits

A constant `LIMIT` with optional `OFFSET` records `Scan Limit: limit + offset` on the scan so ScanDAL can stop once enough surviving rows are produced.

```sql
SELECT customer, amount
FROM scandal_parquet('order_details.parquet')
WHERE status = 'refunded'
LIMIT 100;
```

```text
SCANDAL_PARQUET
  Filters:    ($.status = "refunded")
  Scan Limit: 100
```

Distinguish three things when reading `Scan Limit`:

- **Proposed cap:** `Scan Limit` always prints `limit + offset` on the scan node.
- **Enforced cap:** execution ignores `Scan Limit` while an optional runtime filter is active so DuckDB does not drop rows below the limit.
- **DuckDB's `LIMIT` operator:** removed only when survivors are exact and `OFFSET` is `0`. `LIMIT` stays above the scan for non-zero `OFFSET`, or when table filters, dynamic filters, optional runtime filters, or a pushed Top-N remain.

Conditions beyond [Common rules](#common-rules-and-native-operations):

- `LIMIT` must be a constant integer row count, not a percentage or expression, and `OFFSET` must be unset or a constant integer whose sum with `LIMIT` does not overflow.
- Only projections may sit between `LIMIT` and a row-emitting scan, with no `ORDER BY` or `TOP_N`.

## Top-N

`ORDER BY ... LIMIT k` with optional `OFFSET` records leading sort keys and `limit + offset` (`Top N: limit + offset, N keys`). ScanDAL prioritizes promising files and row groups from statistics and tightens a cutoff as rows or groups arrive, while DuckDB's `TOP_N`, or `ORDER BY` and `LIMIT`, stays in the plan to finish the sort ([Runtime filters](../internals/runtime-filters.md#top-n-and-the-order-of-visiting)).

```sql
SELECT customer, amount
FROM scandal_parquet('order_details.parquet')
ORDER BY amount DESC
LIMIT 10;
```

```text
TOP_N
  SCANDAL_PARQUET
    Top N: 10 + 0, 1 keys
```

If only a leading prefix of `ORDER BY` keys pushes, the scan ranks by that prefix and keeps boundary ties at the cutoff for DuckDB to sort. On grouped queries, Top-N pushes only when `ORDER BY` leads with a grouping key, showing `Top N` alongside `Grouped Keys` and `Grouped Measures`. Ordering by a measure such as `sum(amount)` stays in DuckDB.

- `LIMIT` and optional `OFFSET` must be constant integers, with no `HAVING` above an aggregate and every pushed key's sort direction and null order resolved before optimization.
- **Plain Top-N:** only projections may sit between `TOP_N` or `ORDER BY` and a row-emitting scan, and only column-alias projections between `LIMIT` and `ORDER BY`. The leading sort key must translate natively, be infallible and non-dynamic, and have a primitive, `BOOLEAN`, `VARCHAR`, `BLOB`, `DECIMAL`, or integer-backed temporal type (`DATE`, `TIME`, `TIMESTAMP`).
- **Grouped Top-N:** the aggregate underneath must be rewritten by [Grouped aggregates](#grouped-aggregates), with no row slice below it and no optional runtime filters. Only column-alias projections may sit between the aggregate and `TOP_N` or `ORDER BY`. Every `ORDER BY` key must be a plain column reference leading with a supported grouping key.

Cutoff sharing across workers is stricter than ranking eligibility. Plain Top-N still ranks survivors when a pushed `WHERE` predicate can throw, but shares no cutoff. Grouped Top-N withholds its cutoff when any pushed filter, grouping key, or measure input can throw, when the leading key is floating-point, or when a measure cannot merge reordered partials. Checked `TINYINT` and `SMALLINT` `sum` or `avg`, and checked `INTEGER` `sum`, withhold the cutoff. Ordinary unordered `FLOAT` and `DOUBLE` `sum` and `avg` permit reordered partials.

## Shared aggregate and distinct rules

[Ungrouped aggregates](#ungrouped-aggregates), [Grouped aggregates](#grouped-aggregates), and [Distinct](#distinct) share these conditions in addition to [Common rules](#common-rules-and-native-operations):

- Only projections, pushed `WHERE` filters, or a constant `LIMIT`/`OFFSET` may sit between the operator and the scan. A `LIMIT`/`OFFSET` below it requires an unfiltered input with contiguous physical rows and no gaps or deletes.
- Built-in aggregates must have no `ORDER BY` inside the aggregate and no state export mode. Compensated floating-point aggregates (`fsum`, `favg`) and ordered aggregates stay in DuckDB.
- Any `FILTER (WHERE ...)` clause and its aggregate argument must be non-throwing. A single-branch non-throwing `CASE` translates natively, and other deterministic `CASE` expressions can push through [Scalar functions](#scalar-functions).
- Grouping keys, `DISTINCT` keys, and measure arguments must translate natively (adding `minute`, `date_trunc('minute', ...)`, and decimal `+`, `-`, `*`) or as deterministic `scandal.duckdb.scalar` expressions matching ScanDAL's output type.

**Scalar-exportable types** include:

- `SQLNULL`, `BOOLEAN`, `VARCHAR`, `BLOB`, and WKB `GEOMETRY`
- signed and unsigned integers up to 64 bits (`TINYINT` through `BIGINT`, `UTINYINT` through `UBIGINT`)
- `FLOAT`, `DOUBLE`, and `DECIMAL`
- temporal types: `DATE`, `TIME`, `TIMESTAMP`, and `TIMESTAMPTZ`
- `STRUCT`, `LIST`, `ARRAY`, and `MAP` whose children are also scalar-exportable

`UNION`, `VARIANT`, `UUID`, fixed-size binary, and native Vortex geometry are excluded at any nesting depth. For example, a `STRUCT` containing a `UUID` field is rejected.

| Role or function | Ungrouped | Grouped | `DISTINCT` |
| --- | --- | --- | --- |
| `count(*)`, `count` | Any type | Any type | — |
| `sum`, `sum_no_overflow` | Signed `TINYINT`..`BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL` (`DECIMAL(38, scale)` output), `BOOLEAN` (direct column only) | Signed `TINYINT`..`BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL` (`DECIMAL(38, scale)` output) | — |
| `avg`, `mean` | Signed `TINYINT`..`BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL` | Signed `TINYINT`..`BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL` | — |
| `min`, `max` | Scalar-exportable, excluding top-level `LIST` and `ARRAY` | Scalar-exportable, excluding top-level `LIST` and `ARRAY` | — |
| `any_value` | Scalar-exportable | Not pushed | — |
| Keys | — | Scalar-exportable | Scalar-exportable |

Unsigned integers and `HUGEINT` stay in DuckDB for `sum` and `avg`. Ordinary unordered `FLOAT` and `DOUBLE` `sum`, `sum_no_overflow`, `avg`, and `mean` bind with permission to regroup additions ([Aggregates](../internals/aggregates.md)).

## Ungrouped aggregates

Aggregates with no `GROUP BY` move into the scan and remove DuckDB's `UNGROUPED_AGGREGATE` operator, answering counts, extrema, and eligible sums and averages from metadata without decoding pages when possible ([Aggregates](../internals/aggregates.md)).

```sql
SELECT count(*), max(amount)
FROM scandal_parquet('order_details.parquet');
```

```text
SCANDAL_PARQUET
  Aggregations: count(*)
                max($.amount)
```

Differences from [Shared aggregate and distinct rules](#shared-aggregate-and-distinct-rules):

- `BOOLEAN` sums require a direct scan column with no `FILTER` or computed argument.
- `any_value` requires a direct scan column or one column-alias projection, with no `DISTINCT`, `FILTER`, computed argument, residual `WHERE` filter, or dynamic filters.

Two ungrouped shapes keep `UNGROUPED_AGGREGATE` above the scan for DuckDB's final merge or division:

- **Ungrouped `DECIMAL` `avg` or `mean`:** emits a constant `true` grouping key with `decimal_sum` and `count` measures merged by `scandal_merge_avg(#1, #2)`.
- **A lone ungrouped `count(DISTINCT x)`:** emits `x` under `Grouped Keys:` with no `Grouped Measures` line, merged by `count(DISTINCT #0)`. Other measures alongside it appear under `Grouped Measures:`.

## Grouped aggregates

`GROUP BY` aggregates emit mergeable partial states from the scan for DuckDB's `HASH_GROUP_BY` to merge with `scandal_merge_count`, `scandal_merge_avg`, `sum` or `sum_no_overflow`, and `count(DISTINCT ...)` ([Aggregates](../internals/aggregates.md)). Under high group cardinality, adaptive bypass can pass through unmerged rows and duplicate keys in one batch, so DuckDB's `HASH_GROUP_BY` is always required.

```sql
SELECT status, count(*), avg(amount), count(DISTINCT customer)
FROM scandal_parquet('order_details.parquet')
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

Differences from [Shared aggregate and distinct rules](#shared-aggregate-and-distinct-rules):

- Must use a single grouping set covering all `GROUP BY` keys (no `ROLLUP`, `CUBE`, multiple `GROUPING SETS`, or `GROUPING()`).
- Excludes `any_value`.
- Any `DISTINCT` aggregate must be `count(DISTINCT ...)`, and multiple `count(DISTINCT ...)` aggregates must share the same `FILTER (WHERE ...)` clause.

## Distinct

`SELECT DISTINCT` emits partial keys from the scan for DuckDB's `HASH_GROUP_BY` to deduplicate globally ([Aggregates](../internals/aggregates.md)). Adaptive bypass can pass through duplicate keys in one batch on high-cardinality columns, so DuckDB keeps `HASH_GROUP_BY`.

```sql
SELECT DISTINCT status, customer
FROM scandal_parquet('order_details.parquet');
```

```text
HASH_GROUP_BY
  SCANDAL_PARQUET
    Grouped Keys: $.status, $.customer
```

No `Grouped Measures` line appears. Differences from [Shared aggregate and distinct rules](#shared-aggregate-and-distinct-rules):

- Must be plain `SELECT DISTINCT`, not `DISTINCT ON (...)` or an ordered distinct.
- With a `PROJECTION` below `DISTINCT`, every projected column must be a distinct target. Without a `PROJECTION`, every column read by the scan must be output by the scan, with no filter-only column pruning.

## UNNEST

`UNNEST` of one or more lists moves into the scan and removes DuckDB's `UNNEST` operator ([Lists and UNNEST](../internals/lists.md)). For side-by-side lists, predicates on any element run under `Unnest Post Filters:` after the scan pads shorter lists with nulls. For a single list, placement depends on which columns the filter references.

| Columns referenced | Where the filter runs | Plan label |
| --- | --- | --- |
| Parent columns only | Before expansion | `Filters:` |
| Unnested element only | Element space, before expanding parent columns | `Unnest Element Filters:` |
| Both parent and element | After expansion, in the scan | `Unnest Post Filters:` |

```sql
SELECT customer, item.sku
FROM (
    SELECT customer, status, UNNEST(items) AS item
    FROM scandal_parquet('order_details.parquet')
)
WHERE item.price > 50 AND status = 'refunded';
```

```text
SCANDAL_PARQUET
  Filters:                ($.status = "refunded")
  Unnest:                 items
  Unnest Element Filters: ($.price > 50i64)
```

Conditions beyond [Common rules](#common-rules-and-native-operations):

- Expands one or more list columns directly from a row-emitting scan or through pass-through column-alias projections.
- The scan has no multi-column table filters, no selected virtual row-number column, and no pushed projection expression on the list column.
- Only `UNNEST` references the list column and its aliases, and no parent operator consumes child columns by position (such as `UNION` or `POSITIONAL JOIN`).
- A single list allows a plain `IS NOT NULL` table filter. Side-by-side expansion requires no table filter on any expanded list.
- Pushed element and post filters use [Native operations](#common-rules-and-native-operations) and reference only columns without pushed projection expressions.
- Pushed element and post filters contain no subqueries, aggregates, windows, parameters, volatile functions, or throwing expressions.

Unpushed element or post filters stay in a `FILTER` operator above the scan while `UNNEST` still pushes. Struct-element subfield pruning requires accessing the element exclusively through field extracts.

DuckDB performs subsequent expansions of nested lists. The adapter follows field references through aliases and successive `UNNEST` operations so ScanDAL can skip independently stored fields at any depth. Selecting a whole element keeps all its fields.

## Joins on row position

An `INNER JOIN` on equality between a scan's named `position` column and a `UBIGINT` column rewrites to `SCANDAL_TAKE`, removing the join and fetching only matching rows while sharing decoded pages across batches ([Random access](../internals/positions.md)). Pass `revision='...'` alongside `position='pos'` to check saved positions against snapshot changes.

```sql
SELECT o.customer, o.note
FROM scandal_parquet('order_details.parquet', position='pos') o
JOIN picked_rows k ON o.pos = k.pos;
```

```text
SCANDAL_TAKE
  picked_rows
```

Conditions beyond [Common rules](#common-rules-and-native-operations):

- Must be an `INNER JOIN` with one `=` condition between the scan's `position='col'` column and a `UBIGINT` column on the other side, with no extra `ON` predicates.
- The `scandal_*` scan must sit directly below the join with no `FILTER` or `PROJECTION` in between.
- The scan must have no table filters, dynamic filters, pushed projections, filter-only column pruning, struct subfield extracts, or other selected virtual columns.

## Spatial filters and joins

Comparisons on `ST_Distance` and calls to `ST_DWithin`, `ST_Intersects`, `ST_Contains`, and `ST_Within` push into `Filters:` on native Vortex geometry scans. When spatial overrides are registered, a pre-optimization pass restores DuckDB's `system` catalog functions inside join conditions so DuckDB's spatial join planner can still run.

Load DuckDB's `spatial` extension first. Call `db.register_spatial_overrides()?` after `LOAD spatial` for `ST_DWithin`, or to push `ST_Intersects`, `ST_Contains`, or `ST_Within` through a view. `ST_Distance` pushes without overrides.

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

- Every geometry column operand must be a non-nullable native Vortex geometry column (`Point`, `LineString`, `MultiPoint`, `Polygon`, `MultiLineString`, or `MultiPolygon`), not WKB, with matching CRS. An empty CRS string in Vortex differs from no CRS.
- Every other geometry operand must be a constant `GEOMETRY` literal, and `ST_DWithin` requires a constant numeric radius.
- Join restoration applies to overridden calls when DuckDB's `system` catalog has a matching overload. Otherwise the override runs as a normal scalar call.
