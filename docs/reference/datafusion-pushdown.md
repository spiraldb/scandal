# DataFusion pushdown reference

DataFusion's standard hooks push column pruning, scalar projections, `WHERE` filters, `LIMIT`, `OFFSET`, existing sort order, and runtime filters into `ScandalExec` automatically. Call one of `register_rules`, `register_rules_with_aggregates`, or `register_rules_with_join_counts` on a fresh `SessionStateBuilder` to add ScanDAL's optimizer rules. See [ScanDAL in DataFusion](../engines/datafusion.md) for setup and for filtering individual optional physical rules by name without removing the `LIMIT` guard `scandal_restore_fetch`. Unless a section states otherwise, whenever a condition fails DataFusion leaves the operator above `ScandalExec` and performs that work itself. Plan blocks below are abbreviated `EXPLAIN` excerpts with omitted fields marked `...`.

| Query shape | Look for |
| --- | --- |
| [`SELECT col, expr FROM t`](#column-and-scalar-projections) | `projection=[...]`, `emit=project(...)` |
| [`WHERE ...`](#filters) | `filters=[...]`, no `FilterExec` |
| [`LIMIT n [OFFSET s]`](#limits-and-offsets) | `skip=s, limit=n` or `GlobalLimitExec` over `limit=n+s` |
| [`ORDER BY col` on ordered data](#existing-sort-order) | No `SortExec`, or `SortPreservingMergeExec` |
| [Join or Top-N above a scan](#runtime-filters) | `dynamic=[...]` |
| [Multi-partition hash-join probe](#deferred-join-probes) | `OnDemand` over `CoalescePartitionsExec` or `SortPreservingMergeExec` |
| [Outer `WHERE` above `LIMIT`](#protecting-limits-from-outer-filters) | `LocalLimitExec` below outer `FilterExec` |
| [`ORDER BY ... LIMIT k [OFFSET s]`](#top-n) | `SortExec` over `top_n=...` |
| [Ungrouped `COUNT`, `MIN`, `MAX`, `SUM`, `AVG`](#ungrouped-aggregates) | `emit=aggregate(...)` |
| [`GROUP BY` or `SELECT DISTINCT`](#grouped-aggregates) | `AggregateExec(Final...)` over `emit=group_by(...)` |
| [`GROUP BY ... ORDER BY key LIMIT k`](#grouped-top-n) | `emit=group_by(...)` with `top_n=..., complete=false` |
| [Retained aggregate with computed inputs](#computed-aggregate-inputs) | `AggregateExec` over `emit=project(...)` |
| [`LEFT JOIN ... GROUP BY a.k` with `COUNT(b.c)`](#left-join-match-counts) | Logical `Aggregate(count)` below `Left Join` |
| [Single-column `UNNEST(list_col)`](#list-unnesting) | `emit=unnest(...)`, `element_filter`, `post_filter` |
| [Inner join on virtual row position](#joins-on-row-position) | `PositionGather` |

## Column and scalar projections

DataFusion passes only referenced columns in `projection`, so unused columns are neither read nor decoded. Its projection hook moves qualifying computed expressions into `emit=project(...)` so they run on encoded values before Arrow export ([Staying encoded](../internals/encoded.md)). The `scandal_scalar_inputs` rule catches projections introduced later in physical optimization.

```sql
SELECT customer, amount > 100 AS large FROM orders;
```

```text
ScandalExec: ..., projection=[customer, large], ..., emit=project(...)
```

Column pruning always applies. Moving computed expressions into `emit=project(...)` requires:

- The scan emits plain columns with no virtual `position` column, `position` filter, or `top_n`.
- At least one output in `ProjectionExec` is not a plain column reference.
- Each pushed expression is non-volatile, converts natively without an Arrow fallback, and matches the target Arrow type.
- Any expression returning a nested type is a struct field extraction.
- Each fixed-width computed expression passes one of three tests:
  - It reads no input columns.
  - At least one input column is wider than the result or has no fixed bit width.
  - It frees at least two input columns that are neither direct outputs nor needed by residual expressions. Other pushed expressions may still share those inputs.

When only some expressions qualify, those move into `emit=project(...)` and a smaller `ProjectionExec` stays above `ScandalExec` for the rest.

Disable computed projection pushdown on one table with `ScandalTable::with_projection_pushdown(false)`. Column pruning cannot be switched off.

## Filters

DataFusion pushes `WHERE` predicates into `ScandalExec` so ScanDAL can prune files, row groups, and pages and skip decoding non-filter columns for rejected rows ([The evidence lattice](../internals/evidence.md)). An exact filter requires no DataFusion recheck, so `FilterExec` disappears. An inexact filter prunes inside ScanDAL while DataFusion keeps `FilterExec` above `ScandalExec` to recheck every row.

On tables with a virtual `position` column, equality and `IN` predicates on that column restrict the scan directly to those row addresses. An accepted position lookup drops `FilterExec` and does not appear in `filters`.

```sql
-- Exact: every condition pushes down
SELECT customer, amount FROM orders WHERE status = 'refunded' AND amount > 100;

-- Partial: md5 stays in FilterExec
SELECT customer FROM orders WHERE amount > 100 AND md5(status) < '8';
```

```text
-- Exact
ScandalExec: ..., projection=[customer, amount], ..., filters=[($.status = "refunded"), ($.amount > 100i64)]

-- Partial
FilterExec: md5(status) < 8, ...
  ScandalExec: ..., projection=[customer, status], ..., filters=[($.amount > 100i64)]
```

Conditions are tested in order. An earlier unsupported or inexact [condition](glossary.md#condition "One of the parts of a filter that are joined by AND.") blocks any later expression that might fail at runtime.

Logical filter pushdown at scan creation requires:

- The expression is non-volatile, contains no runtime filter, and translates to a boolean Vortex predicate.
- Any `position` filter has the form `pos = k` or `pos IN (...)` with non-negative 64-bit integer literals.
- Any expression that might fail at runtime is not preceded by an unpushed or inexact condition.

Physical filter pushdown after scan creation requires:

- The condition is exact and infallible.
- The scan emits plain columns and does not project the virtual `position` column.
- The scan has no `limit`, `skip`, `top_n`, or grouped input slice.

When a filter is inexact or unpushed, DataFusion keeps `FilterExec` above `ScandalExec` and withholds `LIMIT` from the scan.

Filter pushdown uses DataFusion's standard hooks and has no ScanDAL toggle.

## Limits and offsets

DataFusion passes `LIMIT` and `OFFSET` into `ScandalExec` so the scan stops after enough rows arrive ([I/O scheduling](../internals/io.md)). A dense prefix is the initial range of physical row addresses known to have no gaps or deletes. Within that prefix, an unfiltered `OFFSET` becomes a direct `skip` on `ScandalExec`. Otherwise ScanDAL falls back to a counted lookup that reads up to `skip + limit` surviving rows and leaves `GlobalLimitExec` above the scan to drop the leading rows.

```sql
-- Direct skip within a dense prefix
SELECT customer, amount FROM orders LIMIT 10 OFFSET 500;

-- Counted lookup with a WHERE filter
SELECT customer, amount FROM orders WHERE amount > 100 LIMIT 10 OFFSET 500;
```

```text
-- Direct skip
ScandalExec: ..., projection=[customer, amount], ..., skip=500, limit=10

-- Counted lookup
GlobalLimitExec: skip=500, fetch=10
  CoalescePartitionsExec
    ScandalExec: ..., projection=[customer, amount], ..., filters=[($.amount > 100i64)], limit=510
```

Direct pushdown onto `ScandalExec` requires:

- For `limit` at scan creation, every `WHERE` filter is exact so no `FilterExec` remains above the scan.
- For direct `skip` on `ScandalExec`, there are no `WHERE` filters, not even exact ones, and no `position` filter. The offset must also lie within the table's known dense prefix.
- For physical `LIMIT` pushdown after scan creation, the scan runs on one partition or already carries a scan `limit` no larger than the new fetch. It must emit rows rather than aggregates and carry no `top_n`, runtime filters, or inexact filters.

When `OFFSET` cannot use direct `skip`, `ScandalTable` wraps `ScandalExec` in `CoalescePartitionsExec` and `GlobalLimitExec` and raises the scan's `limit` to `skip + limit` if a `LIMIT` is present.

Limit and offset pushdown use DataFusion's standard hooks and have no ScanDAL toggle.

## Existing sort order

`ScandalTable` reports per-partition ordering so DataFusion can remove `SortExec` on one partition or replace it with `SortPreservingMergeExec` across multiple partitions.

Order comes from four independent sources:

- Resident metadata already loaded when the table opens.
- A per-file declaration from `ScandalTable::with_sort_order` or `WITH ORDER`, which asserts order within each file of a file listing.
- A virtual `position` column, which is always ascending and needs no file statistics.
- Exact non-float, non-nested scalar equalities, which advertise that column as a uniform constant.

```sql
SELECT k FROM orders ORDER BY k NULLS FIRST;
```

```text
-- Single partition
ScandalExec: partitions=1, projection=[k], ...

-- Multiple partitions
SortPreservingMergeExec: [k ASC]
  ScandalExec: partitions=4, projection=[k], ...
```

Removing `SortExec` from metadata or a declaration requires:

- For inferred order, every non-empty file's resident metadata agrees on column, direction, and null placement. When null placement is unspecified on a nullable column, metadata must prove zero nulls.
- For declared order, the table is a file listing rather than a table format (such as Iceberg, Delta, or Lance), and the column is scalar.
- On a multi-file listing, adjacent non-empty files have monotonic resident min/max bounds. Empty files are skipped, and null counts are required only for nullable columns.
- Dropping `SortPreservingMergeExec` as well as `SortExec` requires `partitions=1` (for example `datafusion.execution.target_partitions = 1`).

Inferred sort order from resident metadata has no toggle.

## Runtime filters

`ScandalExec` subscribes to live [runtime filters](glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") from `HashJoinExec` and `SortExec` above it. As bounds arrive, ScanDAL prunes files, row groups, and pages ([Runtime filters](../internals/runtime-filters.md)). When a single-column integer hash join supplies a build-side key-range bitmap on a bare column of matching integer type, ScanDAL can also probe that bitmap to skip key gaps.

```sql
SELECT o.amount FROM small_customers c JOIN orders o ON c.customer_id = o.customer_id;
```

```text
HashJoinExec: mode=CollectLeft, join_type=Inner, ...
  ...
  ScandalExec: ..., projection=[customer_id, amount], ..., dynamic=[DynamicFilter [ empty ]]
```

Seeing `dynamic=[...]` in `EXPLAIN` shows only that `ScandalExec` subscribed to the filter, not that pruning occurred. Filters that cannot be used safely are ignored at execution time, and DataFusion always keeps the join or sort above `ScandalExec` to check exact matches.

Subscribing `ScandalExec` to a runtime filter requires:

- The scan has no `limit`, `skip`, `top_n`, grouped input slice, or ungrouped aggregate output (`emit=aggregate(...)`).
- The runtime filter maps back to table columns for the scan's emit mode:
  - Plain scan: any non-position column.
  - `emit=project(...)`: any expression whose inputs resolve to table columns.
  - `emit=group_by(...)`: a plain-column grouping key.
  - `emit=unnest(...)`: a parent table column passed through the unnest.

For multi-key Top-N dynamic filters, ScanDAL also extracts a relaxed bound on the leading key so it can prune before reading later key columns.

Runtime filter subscription uses DataFusion's standard hook. Control filter generation with `datafusion.optimizer.enable_join_dynamic_filter_pushdown` and `datafusion.optimizer.enable_topk_dynamic_filter_pushdown`. Both default to `true`, and setting `datafusion.optimizer.enable_dynamic_filter_pushdown` updates both.

## Deferred join probes

DataFusion opens both children of a `HashJoinExec` before polling the build side. When the probe side contains a multi-partition `CoalescePartitionsExec` or `SortPreservingMergeExec`, opening it starts probe tasks before the build-side runtime filter arrives. The physical rule `scandal_defer_probe` wraps that operator in `OnDemand` so the probe subtree opens on its first poll ([Runtime filters](../internals/runtime-filters.md)).

```sql
SELECT o.amount FROM small_customers c JOIN orders o ON c.customer_id = o.customer_id;
```

When DataFusion places a multi-partition `CoalescePartitionsExec` or `SortPreservingMergeExec` on the probe side:

```text
HashJoinExec: mode=CollectLeft, join_type=Inner, ...
  ...
  OnDemand
    CoalescePartitionsExec
      ScandalExec: partitions=4, ..., dynamic=[DynamicFilter [ empty ]]
```

Inserting `OnDemand` requires:

- ScanDAL's physical rules are installed.
- The probe side of `HashJoinExec` contains a `CoalescePartitionsExec` or `SortPreservingMergeExec` whose child has more than one partition.
- A `ScandalExec` beneath that operator subscribes to a runtime filter produced by that join.

To disable `scandal_defer_probe` on its own, filter it out of `physical_optimizers()` by name ([When a query gets slower](../engines/datafusion.md#when-a-query-gets-slower)).

## Protecting limits from outer filters

In DataFusion 56, some operators can carry a fused `fetch` from `LIMIT` and still forward parent filters past it into `ScandalExec`. The physical rule `scandal_restore_fetch` wraps those operators in `LocalLimitExec` so outer filters cannot cross `LIMIT` and change which rows the subquery keeps.

```sql
SELECT * FROM (SELECT customer FROM orders LIMIT 10) t WHERE t.customer = 'alice';
```

```text
FilterExec: customer = alice
  LocalLimitExec: fetch=10
    CoalescePartitionsExec: fetch=10
      ScandalExec: ..., projection=[customer], ...
```

Inserting `LocalLimitExec` requires:

- ScanDAL's physical rules are installed.
- A `FilterExec`, `CoalescePartitionsExec`, `CoalesceBatchesExec`, or `HashJoinExec` above `ScandalExec` has `fetch` set and is not already directly under `LocalLimitExec`.

`SortExec` with `fetch` is left unwrapped because it already blocks parent filters and needs its `fetch` for Top-K.

`scandal_restore_fetch` is a correctness guard. Keep it installed whenever ScanDAL scans run under DataFusion.

## Top-N

The physical rule `scandal_topn` attaches global `ORDER BY ... LIMIT k [OFFSET s]` to `ScandalExec` with a bound of `k + s`. ScanDAL orders files and row groups by min/max statistics and skips ranges that cannot enter the top `k + s` rows ([Top-N and the order of visiting](../internals/runtime-filters.md#top-n-and-the-order-of-visiting)). `SortExec` stays in the plan for final ordering and slicing, and `SortPreservingMergeExec` stays above it on parallel scans.

```sql
SELECT customer, amount FROM orders ORDER BY amount DESC LIMIT 10;
```

```text
-- Single partition
SortExec: TopK(fetch=10), expr=[amount DESC]
  ScandalExec: partitions=1, projection=[customer, amount], ..., top_n=10, keys=1, complete=true

-- Multiple partitions
SortPreservingMergeExec: [amount DESC], fetch=10
  SortExec: TopK(fetch=10), expr=[amount DESC], ...
    ScandalExec: partitions=4, projection=[customer, amount], ..., top_n=10, keys=1, complete=true
```

Attaching `top_n` to a row scan requires:

- ScanDAL's physical rules are installed.
- `SortExec` has `fetch` set and runs on one partition, or sits beneath `SortPreservingMergeExec` with a `fetch` no larger than the sort's `fetch`. No computed projection or intermediate `fetch` may sit between the merge and the sort.
- No `FilterExec`, intermediate `LIMIT`, or other row-changing operator sits between `SortExec` and `ScandalExec`.
- `ScandalExec` emits plain columns or `emit=project(...)` and has no `position` column or filter, `limit`, `skip`, `top_n`, runtime filter, or inexact filter.
- At least the leading `ORDER BY` expression converts to an infallible, non-dynamic Vortex expression of a supported order type: primitive, boolean, UTF-8, binary, decimal, date, timestamp, or integer-backed extension.

When only a leading prefix of the `ORDER BY` keys converts, `ScandalExec` shows `complete=false` and keeps all ties at the cutoff for `SortExec`. If a pushed `WHERE` filter can fail at runtime, ScanDAL still ranks surviving rows but publishes no pruning cutoff so errors cannot be hidden.

To disable `scandal_topn` on its own, filter it out of `physical_optimizers()` by name ([When a query gets slower](../engines/datafusion.md#when-a-query-gets-slower)).

## Ungrouped aggregates

The physical rule `scandal_aggregate_pushdown` moves ungrouped `COUNT`, `MIN`, `MAX`, `SUM`, and `AVG` into `ScandalExec`. ScanDAL answers directly from file and row-group [facts](glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") when exact and aggregates inside the scan otherwise ([Aggregates](../internals/aggregates.md)).

```sql
SELECT COUNT(*), MIN(amount), SUM(amount) FROM orders;
```

```text
ScandalExec: partitions=1, projection=[count(*), min(orders.amount), sum(orders.amount)], ..., estimated_rows=Exact(1), emit=aggregate(...)
```

| Clause or function | Supported input types |
| --- | --- |
| `COUNT`, `MIN`, `MAX`, `GROUP BY` keys | `Boolean`, integers, `Float32`/`Float64`, `Decimal32`/`64`/`128`, `Date32`/`Date64`, `Timestamp`, UTF-8, binary |
| `SUM`, `AVG` | Integers, `Float32`/`Float64`, `Decimal32`/`64`/`128` |

`COUNT(*)` is always supported. `SUM` widens signed integers to `Int64`, unsigned integers to `UInt64`, floats to `Float64`, and decimals within the same bit width. Unordered `Float32` and `Float64` `SUM` and `AVG`, plus integer `AVG` widened to `Float64`, bind with permission to regroup additions.

Pushing ungrouped aggregates requires:

- Aggregate rules are installed.
- Every aggregate is built-in `COUNT`, `MIN`, `MAX`, `SUM`, or `AVG` with non-volatile inputs from the table above, no `ORDER BY`, and no `IGNORE NULLS`. Aggregates with `ORDER BY` stay in DataFusion.
- Any `DISTINCT` `COUNT`, `SUM`, or `AVG` aggregates share one `FILTER` clause.
- Neither `AggregateExec` nor a coalescer directly above partial states carries `fetch`.
- **Filters.** Any `FilterExec` between `AggregateExec` and `ScandalExec` has no `fetch` and translates as exact. Filters cannot be combined with an input `LIMIT` or `OFFSET`.
- **Input limits.** A `GlobalLimitExec` supplies an input range even for a global `OFFSET` with no `LIMIT`. A `LocalLimitExec` on multiple partitions must already be redundant under a tighter global bound. Any scan `skip` needs a `limit` or outer range, and any `OFFSET` must lie inside the table's known dense prefix.
- **Scan state.** `ScandalExec` emits plain columns or `emit=project(...)`, has no `top_n`, no virtual `position` column or filter, and no hash `RepartitionExec` above it.

What stays in the plan depends on the aggregate and partition count:

- **Ordinary aggregates.** On one partition, `ScandalExec` with `emit=aggregate(...)` replaces `AggregateExec` completely. On multiple partitions, `AggregateExec(Final)` stays above `CoalescePartitionsExec` and `ScandalExec(..., emit=aggregate(...))`.
- **Decimal `AVG`.** `AggregateExec(Final)` always stays above `ScandalExec(..., emit=aggregate(...))`, even on one partition.
- **Ungrouped `DISTINCT`.** `COUNT`, `SUM`, and `AVG` with `DISTINCT` always keep `AggregateExec(Final)` above `ScandalExec`, which runs as `emit=aggregate(...)` or `emit=group_by(...)`. `MIN(DISTINCT ...)` and `MAX(DISTINCT ...)` run as ordinary extrema.

Disable this rule along with grouped aggregates, grouped Top-N, and left-join counts with `register_rules_with_aggregates(builder, false)`. To disable only `scandal_aggregate_pushdown`, filter it out of `physical_optimizers()` by name ([When a query gets slower](../engines/datafusion.md#when-a-query-gets-slower)).

## Grouped aggregates

The physical rule `scandal_aggregate_pushdown` replaces partial `GROUP BY` and `SELECT DISTINCT` operators with `ScandalExec(..., emit=group_by(...))`. ScanDAL aggregates partial groups before Arrow export and groups single dictionary columns by dictionary code ([Aggregates](../internals/aggregates.md)). DataFusion always keeps the final merge above `ScandalExec`.

```sql
SELECT status, COUNT(*), SUM(amount) FROM orders GROUP BY status;
```

```text
AggregateExec: mode=FinalPartitioned, gby=[status], aggr=[count(*), sum(orders.amount)]
  RepartitionExec: partitioning=Hash([status], ...)
    ScandalExec: ..., emit=group_by(...)
```

Pushing grouped aggregates or `SELECT DISTINCT` requires:

- Aggregate rules are installed.
- `AggregateExec` is in non-hash-partitioned `Partial` mode or `Single` mode, with no `fetch` and no `output_ordering`.
- The query uses plain `GROUP BY` or `SELECT DISTINCT`, with no `GROUPING SETS`, `ROLLUP`, or `CUBE`.
- Every grouping key and aggregate function converts to Vortex with non-volatile inputs and a supported type from the [aggregate type table](#ungrouped-aggregates).
- Aggregates have no `ORDER BY` or `IGNORE NULLS`, and any `DISTINCT` counts, sums, or averages share one `FILTER` clause. Unordered floating-point `SUM` and `AVG` bind with permission to regroup additions, while aggregates with `ORDER BY` stay in DataFusion.
- Filters, input limits, and scan state pass the same checks as [ungrouped aggregates](#ungrouped-aggregates).

On single-partition `Single` mode, the rule wraps `ScandalExec` in `AggregateExec(Final)` so repeated partial keys merge. Runtime join filters on plain grouping keys stay attached to `ScandalExec` when there is no input row limit.

Disable this rule along with ungrouped aggregates, grouped Top-N, and left-join counts with `register_rules_with_aggregates(builder, false)`. To disable only `scandal_aggregate_pushdown`, filter it out of `physical_optimizers()` by name ([When a query gets slower](../engines/datafusion.md#when-a-query-gets-slower)).

## Grouped Top-N

The physical rule `scandal_group_topn` attaches `top_n` to a scan already running `emit=group_by(...)` under `ORDER BY ... LIMIT k [OFFSET s]`. When the execution checks below also hold, ScanDAL publishes a grouped key cutoff to skip files, row groups, and groups outside the bound ([Grouped Top-N](../internals/runtime-filters.md#grouped-top-n)). The adapter records `complete=false` even for a single matching key so every tie at the cutoff reaches DataFusion's final merge and sort.

```sql
SELECT status, COUNT(*) FROM orders GROUP BY status ORDER BY status DESC LIMIT 5;
```

```text
SortPreservingMergeExec: [status DESC], fetch=5
  SortExec: TopK(fetch=5), expr=[status DESC], ...
    AggregateExec: mode=FinalPartitioned, gby=[status], aggr=[count(*)]
      RepartitionExec: partitioning=Hash([status], ...)
        ScandalExec: ..., emit=group_by(...), top_n=5, keys=1, complete=false
```

Attaching `top_n` in the plan requires:

- Aggregate rules are installed.
- `SortExec` has `fetch` set and runs on one partition, or sits beneath `SortPreservingMergeExec` with a `fetch` no larger than the sort's `fetch`.
- Exactly one `AggregateExec` in `Final` or `FinalPartitioned` mode sits between `SortExec` and `ScandalExec`.
- That merge has a non-empty single `GROUP BY` whose grouping keys keep their input column slots unchanged.
- No `HAVING` filter, intermediate `fetch`, or computed `ProjectionExec` sits between `SortExec` and `ScandalExec`.
- Every `ORDER BY` key at the merge is a plain column, and the leading key is a grouping key of a supported order type. A trailing aggregate column is allowed, but a computed sort expression at the merge blocks the rule.
- `ScandalExec` emits `emit=group_by(...)` with no input row slice, `position`, `limit`, `skip`, `top_n`, or inexact filter.

Seeing `top_n` on `ScandalExec` does not guarantee that ScanDAL publishes a grouped pruning cutoff. Only the leading run of direct, non-float grouping fields can drive pruning. Any fallible filter, grouping key, or aggregate input disables the cutoff. Every grouped aggregate that DataFusion pushes down permits reordered partials, including floating-point `SUM`, decimal `SUM`, and `AVG`.

Pushing grouped `top_n` clears any dynamic filter already attached to `ScandalExec` so only the scan's grouped cutoff prunes partial groups.

Disable this rule along with aggregate pushdown and left-join counts with `register_rules_with_aggregates(builder, false)`. To disable only `scandal_group_topn`, filter it out of `physical_optimizers()` by name ([When a query gets slower](../engines/datafusion.md#when-a-query-gets-slower)).

## Computed aggregate inputs

When `AggregateExec` stays in DataFusion (for example with `BOOL_OR` or a registered UDAF), the physical rule `scandal_scalar_inputs` moves qualifying computed grouping keys and aggregate arguments into `emit=project(...)` on `ScandalExec` ([Staying encoded](../internals/encoded.md)). `AggregateExec` remains in the plan and reads the computed columns from the scan.

```sql
SELECT status, BOOL_OR(amount > 100) FROM orders GROUP BY status;
```

```text
AggregateExec: mode=Partial, ...
  ScandalExec: ..., projection=[arg0, arg1], ..., emit=project(...)
```

Extracting computed aggregate inputs requires:

- ScanDAL's physical rules are installed, and `with_projection_pushdown` is `true` on the table.
- `AggregateExec` is in `Partial`, `Single`, or `SinglePartitioned` mode directly above `ScandalExec`.
- The aggregate has no `GROUPING SETS`, `FILTER` clauses, `ORDER BY`, fused limit, volatile inputs, or dynamic filters produced by the aggregate.
- Every aggregate supports rebuilding its arguments and preserves its output schema.
- At least one grouping key or aggregate argument is neither a plain column nor a literal and qualifies under [Column and scalar projections](#column-and-scalar-projections).

Disable on one table with `ScandalTable::with_projection_pushdown(false)`, or filter `scandal_scalar_inputs` out of `physical_optimizers()` by name ([When a query gets slower](../engines/datafusion.md#when-a-query-gets-slower)).

## Left-join match counts

The logical rule `scandal_preaggregate_join_counts` counts non-null values from a right-side `ScandalTable` by join key before a `LEFT JOIN`, then sums those counts with `COALESCE(..., 0)` after the join. Moving the count below the join lets `scandal_aggregate_pushdown` compute per-key counts inside the right-side scan ([Aggregates](../internals/aggregates.md)).

With `customers.customer_id` and `orders.customer_id` of the same integer type:

```sql
SELECT a.customer_id, COUNT(b.amount)
FROM customers a LEFT JOIN orders b ON a.customer_id = b.customer_id
GROUP BY a.customer_id;
```

Abbreviated logical plan, with a generated `__scandal_counts_*` alias:

```text
Projection: a.customer_id, coalesce(sum(__scandal_counts_<id>.n), Int64(0)) AS count(b.amount)
  Aggregate: groupBy=[[a.customer_id]], aggr=[[sum(__scandal_counts_<id>.n)]]
    Left Join: a.customer_id = __scandal_counts_<id>.key
      SubqueryAlias: a
        TableScan: customers
      SubqueryAlias: __scandal_counts_<id>
        Aggregate: groupBy=[[b.customer_id AS key]], aggr=[[count(b.amount) AS n]]
          SubqueryAlias: b
            TableScan: orders
```

Preaggregating right-side counts requires:

- Join-count preaggregation is enabled via `register_rules` or `register_rules_with_join_counts(builder, true)`.
- The query has one grouping key `a.key` and one aggregate `COUNT(b.col)` over a single right-side column, with no `DISTINCT`, `FILTER`, `ORDER BY`, `IGNORE NULLS`, or `RESPECT NULLS`.
- Directly below the aggregate, with at most a plain-column projection between them, sits `LEFT JOIN ... ON a.key = b.key` with no `USING`, `IS NOT DISTINCT FROM`, extra keys, or join filter.
- `a.key`, `b.key`, and `b.col` are table-qualified, `b.col` appears only on the right side, and `a.key` and `b.key` have the same integer type.
- The right side walks through only plain-column projections, filters, and aliases to a `ScandalTable` scan without `LIMIT` or `OFFSET`.

Disable only this rule with `register_rules_with_join_counts(builder, false)`, or disable all aggregate rules with `register_rules_with_aggregates(builder, false)`.

## List unnesting

The physical rule `scandal_unnest_pushdown` replaces a single-column `UnnestExec` and its surrounding filters and projections with `emit=unnest(...)` on `ScandalExec`. ScanDAL expands the list inside the scan and can apply element filters before decoding output-only parent columns ([Lists and UNNEST](../internals/lists.md)).

```sql
SELECT customer, tag
FROM (SELECT customer, UNNEST(tags) AS tag FROM orders)
WHERE tag = 'rush';
```

```text
ScandalExec: ..., projection=[customer, tag], ..., emit=unnest($tags), element_filter=Some(...), post_filter=None
```

Pushing `UNNEST` into `ScandalExec` requires:

- ScanDAL's physical rules are installed, and `with_projection_pushdown` is `true` on the table.
- The outer partitioning is not hash-partitioned, and no `FilterExec` directly above or below `UnnestExec` has `fetch` set.
- `UnnestExec` expands one list column at depth 1, with no struct unnesting and the same column count in and out.
- The unnested input is a list column or nested struct field, and no other column entering `UnnestExec` overlaps that field path.
- Any projection below `UnnestExec` is non-volatile. Any filter below `UnnestExec` is non-volatile, contains no runtime filter, and converts completely to Vortex.
- `ScandalExec` emits plain columns with no `limit`, `skip`, `position` column or filter, `top_n`, or inexact filter.

Outer filters above `UnnestExec` land in one of three places:

- **`element_filter`.** Infallible pure-element conditions when null lists are dropped. Under null-preserving `UNNEST`, a pure-element condition such as `tag = 'rush'` proves that null elements are rejected, so ScanDAL drops null lists and runs eligible conditions early.
- **`post_filter`.** Mixed parent-and-element conditions, fallible conditions, and pure-element conditions when null lists must be kept.
- **Remaining `FilterExec`.** Volatile, dynamic, or unconvertible conditions stay above `ScandalExec` while `UNNEST` still pushes down.

Disable on one table with `ScandalTable::with_projection_pushdown(false)`, or filter `scandal_unnest_pushdown` out of `physical_optimizers()` by name ([When a query gets slower](../engines/datafusion.md#when-a-query-gets-slower)).

## Joins on row position

The physical rule `scandal_position_join` replaces an inner `HashJoinExec` on a `ScandalTable`'s virtual `position` column with `PositionGather`. ScanDAL fetches only the requested rows by physical address and returns matches in the order of the address input within each partition ([Random access](../internals/positions.md)).

With `hits.addr` of type `UInt64` and `orders` exposing `row_pos`:

```sql
SELECT o.customer, o.amount
FROM orders o JOIN hits h ON o.row_pos = h.addr;
```

```text
PositionGather
  ...
```

Rewriting a join into `PositionGather` requires:

- ScanDAL's physical rules are installed, and the table exposes a virtual position column via `ScandalTable::with_position` or `OPTIONS ('position' ...)`.
- `HashJoinExec` is an `INNER JOIN` on one equality between two bare columns, with no join filter, `fetch`, fused projection, or runtime filter produced by the join.
- Either join child is a `ScandalExec` emitting plain columns and projecting its virtual `position` column as the join key. That scan must have no `WHERE` filters, runtime filters, `position` filter, `limit`, `skip`, or `top_n`.
- The other join child is bounded and its join key has type `UInt64`.

Saved row addresses are valid only for the same table revision. Pin and check the revision with `ScandalTable::position_revision` and `ScandalTable::at_revision` before reusing addresses across opens.

To disable `scandal_position_join` on its own, filter it out of `physical_optimizers()` by name ([When a query gets slower](../engines/datafusion.md#when-a-query-gets-slower)).
