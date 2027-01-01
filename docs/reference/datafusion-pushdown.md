# DataFusion pushdown reference

DataFusion's standard hooks push column pruning, scalar projections, table-scan `WHERE` filters, `LIMIT`, `OFFSET`, and existing sort order into `ScandalExec`. Queries return the right results with or without `register_rules`. Without `register_rules`, `ScandalExec` declines filters pushed during physical planning, runtime filters included. Call `register_rules`, `register_rules_with_aggregates`, or `register_rules_with_join_counts` on a fresh `SessionStateBuilder` to install ScanDAL's optimizer rules. See [When a query gets slower](../engines/datafusion.md#when-a-query-gets-slower) for filtering one physical rule out of `physical_optimizers()` by name. Whenever a pushdown condition fails, DataFusion leaves the operator above `ScandalExec` and runs it itself. Plan blocks below abbreviate omitted fields with `...`.

| Query shape | Look for | Hook or rule | Disable with |
| --- | --- | --- | --- |
| [`SELECT col, expr`](#column-and-scalar-projections) | `projection=[...]`, `emit=project(...)` | Hook, `scandal_scalar_inputs` | `with_projection_pushdown(false)` for `emit` |
| [`WHERE ...`](#filters) | `filters=[...]`, no `FilterExec` | Hook, `scandal_restore_fetch` | Physical only: remove `scandal_restore_fetch` |
| [`LIMIT n [OFFSET s]`](#limits-and-offsets) | `skip=s, limit=n` or `GlobalLimitExec` | Hook | Always on |
| [`ORDER BY col` on ordered data](#existing-sort-order) | No `SortExec`, or `SortPreservingMergeExec` | Hook | Always on for metadata |
| [Join or Top-N above a scan](#runtime-filters) | `dynamic=[...]` | Hook + `scandal_restore_fetch` | `enable_*_dynamic_filter_pushdown` |
| [Multi-partition hash-join probe](#deferred-join-probes) | `OnDemand` over coalesce or merge | `scandal_defer_probe` | Filter rule by name |
| [Outer `WHERE` above `LIMIT`](#protecting-limits-from-outer-filters) | `LocalLimitExec` below outer `FilterExec` | `scandal_restore_fetch` | Filter rule by name, which disables physical filters |
| [`ORDER BY ... LIMIT k [OFFSET s]`](#top-n) | `SortExec` over `top_n=...` | `scandal_topn` | Filter rule by name |
| [Ungrouped `COUNT`, `MIN`, `MAX`, `SUM`, `AVG`](#ungrouped-aggregates) | `emit=aggregate(...)` | `scandal_aggregate_pushdown` | `register_rules_with_aggregates(..., false)` or filter |
| [`GROUP BY` or `SELECT DISTINCT`](#grouped-aggregates) | `AggregateExec(Final...)` over `emit=group_by(...)` | `scandal_aggregate_pushdown` | `register_rules_with_aggregates(..., false)` or filter |
| [`GROUP BY ... ORDER BY key LIMIT k`](#grouped-top-n) | `emit=group_by(...)`, `top_n=...`, `complete=false` | `scandal_group_topn` | `register_rules_with_aggregates(..., false)` or filter |
| [Retained aggregate with computed inputs](#computed-aggregate-inputs) | `AggregateExec` over `emit=project(...)` | `scandal_scalar_inputs` | `with_projection_pushdown(false)` or filter |
| [`LEFT JOIN ... GROUP BY a.k` with `COUNT(b.c)`](#left-join-match-counts) | Logical `Aggregate(count)` below `Left Join` | `scandal_preaggregate_join_counts` | `register_rules_with_join_counts(..., false)` |
| [`UNNEST` of one or more lists](#list-unnesting) | `emit=unnest(...)`, `element_filter`, `post_filter` | `scandal_unnest_pushdown` | `with_projection_pushdown(false)` or filter |
| [Inner join on virtual row position](#joins-on-row-position) | `PositionGather` | `scandal_position_join` | Filter rule by name |

Every rule row in the table above requires `register_rules` or its aggregate and join-count variants unless marked as a hook.

## Column and scalar projections

DataFusion passes only referenced columns in `projection`, removing the demand to decode unused columns. Physical reads can still transfer their bytes through opening reads or gap bridging ([I/O scheduling](../internals/io.md)). Computed expressions move into `emit=project(...)` so they run on encoded values before Arrow export ([Staying encoded](../internals/encoded.md)), and `scandal_scalar_inputs` catches projections introduced later in physical optimization.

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
- Each fixed-width computed expression reads no input columns, reads at least one wider or variable-width input column, or frees at least two input columns that are neither direct outputs nor needed by residual expressions.

When only some expressions qualify, those move into `emit=project(...)` and a smaller `ProjectionExec` stays above `ScandalExec` for the rest.

When DataFusion casts a variable-length integer list to a list of doubles for `list_sum`, ScanDAL converts each element while adding it. It also recognizes sums of `list_transform` over the element's `IS NOT NULL` test or equality with an integer literal. Look for `scandal.list_reduce` in the scan expression. The sum skips nulls and returns null when there are no summands.

A filter that remains in DataFusion can reuse a computed output by name. The `scandal_reuse_filter_outputs` rule requires a deterministic expression that every branch of the filter evaluates. All filter inputs must be available in the output, and moving the projection must preserve any guards on expressions that can fail.

## Filters

DataFusion pushes `WHERE` predicates into `ScandalExec` so ScanDAL can prune files, row groups, and pages and skip decoding non-filter columns for rejected rows ([The evidence lattice](../internals/evidence.md)). An exact filter drops `FilterExec`. An inexact filter prunes inside ScanDAL while `FilterExec` rechecks every row and withholds `LIMIT` from the scan. On tables with a virtual `position` column, `pos = k` and `pos IN (...)` with non-negative 64-bit integer literals restrict the scan directly, drop `FilterExec`, and do not appear in `filters`.

```sql
-- Exact: both conditions push down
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

Logical pushability, physical transfer, and execution order are separate:

- **Logical eligibility at scan creation.** The adapter inspects [conditions](glossary.md#condition "One of the parts of a filter that are joined by AND.") in written order. An expression must be non-volatile, contain no runtime filter, and translate to a boolean Vortex predicate. Once an earlier condition is unpushed or inexact, any later expression that can fail at runtime is declined so it cannot error on rows the earlier condition would have dropped. For example, `md5(status) < '8' AND CAST(note AS INT) > 0` pushes neither condition, whereas `CAST(note AS INT) > 0 AND md5(status) < '8'` pushes the cast and leaves only `md5(status) < '8'` in `FilterExec`.
- **Physical filter transfer after scan creation.** `ScandalExec` accepts a physical parent filter only when all of these hold:
  - `scandal_restore_fetch` immediately precedes every `FilterPushdown` pass.
  - The condition is exact and infallible.
  - The scan emits plain columns without projecting `position`.
  - The scan has no `limit`, `skip`, `top_n`, or grouped input slice.
- **Execution order.** Once conditions are admitted, ScanDAL's scheduler can reorder freely reorderable pushed conditions while keeping fallible expressions behind their guards ([Cost model](../internals/cost.md)).

## Limits and offsets

DataFusion passes `LIMIT` and `OFFSET` into `ScandalExec` so the scan stops after enough rows arrive ([I/O scheduling](../internals/io.md)). Within a dense prefix, an unfiltered `OFFSET` becomes a direct `skip` on `ScandalExec`. Otherwise `ScandalTable` wraps `ScandalExec` in `CoalescePartitionsExec` and `GlobalLimitExec` to drop leading rows and raises the scan `limit` to `skip + limit` if a `LIMIT` is present.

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
- For direct `skip`, there are no `WHERE` or `position` filters and the offset lies inside the table's known dense prefix.
- For physical `LIMIT` pushdown (`with_fetch`), the scan must emit rows rather than aggregates and have no `top_n`, runtime filters, or inexact filters. It must also run on one partition or already carry a scan `limit` no larger than the new fetch.

## Existing sort order

`ScandalTable` reports per-partition ordering so DataFusion removes `SortExec` on one partition or replaces it with `SortPreservingMergeExec` across multiple partitions. Order comes from resident metadata loaded at open, a per-file `with_sort_order` or `WITH ORDER` declaration on a file listing, a virtual `position` column, or exact non-float, non-nested scalar equalities.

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

Advertising order from metadata or a declaration requires:

- For inferred order, every non-empty file's resident metadata agrees on column, direction, and null placement. When null placement is unspecified on a nullable column, metadata must prove zero nulls.
- For declared order, the table is a file listing rather than a table format and the column is scalar.
- On a multi-file listing, adjacent non-empty files have monotonic resident min/max bounds, with null counts required only on nullable columns.
- Dropping `SortPreservingMergeExec` as well as `SortExec` requires `target_partitions = 1`.

## Runtime filters

`ScandalExec` subscribes to live [runtime filters](glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") from `HashJoinExec` and `SortExec` above it to prune files, row groups, and pages ([Runtime filters](../internals/runtime-filters.md)). When a single-column integer hash join supplies a build-side key-range bitmap on a bare column of matching integer type, ScanDAL can also probe that bitmap to skip key gaps.

```sql
SELECT o.amount FROM small_customers c JOIN orders o ON c.customer_id = o.customer_id;
```

```text
HashJoinExec: mode=CollectLeft, join_type=Inner, ...
  ...
  ScandalExec: ..., projection=[customer_id, amount], ..., dynamic=[DynamicFilter [ empty ]]
```

`dynamic=[...]` shows only that `ScandalExec` subscribed, not that pruning occurred. Filters that cannot be used safely are ignored at execution time, and DataFusion always keeps the join or sort above `ScandalExec` to check exact matches. For multi-key Top-N dynamic filters, ScanDAL also extracts a relaxed bound on the leading key.

Subscribing requires:

- `scandal_restore_fetch` immediately precedes every `FilterPushdown` pass in the session.
- The scan has no `limit`, `skip`, `top_n`, grouped input slice, or `emit=aggregate(...)`.
- The filter maps back to table columns:
  - plain scans: any non-position column
  - `emit=project(...)`: an expression over table columns
  - `emit=group_by(...)`: a plain-column grouping key
  - `emit=unnest(...)`: a passed-through parent column

Control filter generation with `datafusion.optimizer.enable_join_dynamic_filter_pushdown`, `enable_topk_dynamic_filter_pushdown`, or `enable_dynamic_filter_pushdown`.

## Deferred join probes

DataFusion opens both children of a `HashJoinExec` before polling the build side. When the probe side contains a multi-partition `CoalescePartitionsExec` or `SortPreservingMergeExec`, opening it starts probe tasks before the build-side runtime filter arrives. `scandal_defer_probe` wraps that operator in `OnDemand` so the probe subtree opens on its first poll ([Runtime filters](../internals/runtime-filters.md)).

```text
HashJoinExec: mode=CollectLeft, join_type=Inner, ...
  ...
  OnDemand
    CoalescePartitionsExec
      ScandalExec: partitions=4, ..., dynamic=[DynamicFilter [ empty ]]
```

Inserting `OnDemand` requires a `CoalescePartitionsExec` or `SortPreservingMergeExec` on the probe side whose child has more than one partition, with a `ScandalExec` beneath it subscribing to a runtime filter from that join.

## Protecting limits from outer filters

Some DataFusion 56 operators carry a fused `fetch` from `LIMIT` while still forwarding parent filters into `ScandalExec`. `scandal_restore_fetch` runs before each `FilterPushdown` pass and wraps those operators in `LocalLimitExec` so outer filters cannot cross `LIMIT` and change which rows the subquery keeps.

```sql
SELECT * FROM (SELECT customer FROM orders LIMIT 10) t WHERE t.customer = 'alice';
```

```text
FilterExec: customer = alice
  LocalLimitExec: fetch=10
    CoalescePartitionsExec: fetch=10
      ScandalExec: ..., projection=[customer], ...
```

`scandal_restore_fetch` wraps any `FilterExec`, `CoalescePartitionsExec`, `CoalesceBatchesExec`, or `HashJoinExec` above `ScandalExec` that has `fetch` set and is not already directly under `LocalLimitExec`. `SortExec` with `fetch` stays unwrapped because it already blocks parent filters and needs its `fetch` for Top-K.

If a session omits `scandal_restore_fetch` or places another rule between it and a `FilterPushdown` pass, `ScandalExec` declines all physical and runtime filter pushdowns instead of risking wrong results.

## Top-N

`scandal_topn` attaches global `ORDER BY ... LIMIT k [OFFSET s]` to `ScandalExec` with a bound of `k + s` so ScanDAL visits files and row groups in min/max order and skips ranges outside the top `k + s` rows ([Top-N and the order of visiting](../internals/runtime-filters.md#top-n-and-the-order-of-visiting)). `SortExec` stays for final ordering and slicing, with `SortPreservingMergeExec` above it on parallel scans.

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

Attaching `top_n` requires:

- `SortExec` has `fetch` set on one partition, or sits beneath `SortPreservingMergeExec` with a `fetch` no larger than the sort's `fetch` and no computed projection or intermediate `fetch` between them.
- No `FilterExec`, intermediate `LIMIT`, or other row-changing operator sits between `SortExec` and `ScandalExec`.
- `ScandalExec` emits plain columns or `emit=project(...)` with no `position` column or filter, `limit`, `skip`, `top_n`, runtime filter, or inexact filter.
- At least the leading `ORDER BY` expression converts to an infallible, non-dynamic Vortex expression of a supported order type: primitive, boolean, UTF-8, binary, decimal, date, timestamp, or integer-backed extension.

When only a leading prefix converts, `complete=false` keeps boundary ties for `SortExec`. With a fallible `WHERE` filter, ScanDAL ranks surviving rows without publishing a pruning cutoff so errors are not hidden.

## Ungrouped aggregates

`scandal_aggregate_pushdown` moves ungrouped `COUNT`, `MIN`, `MAX`, `SUM`, and `AVG` into `ScandalExec`, answering from file and row-group [facts](glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") when exact and aggregating inside the scan otherwise ([Aggregates](../internals/aggregates.md)).

```sql
SELECT COUNT(*), MIN(amount), SUM(amount) FROM orders;
```

```text
ScandalExec: partitions=1, projection=[count(*), min(orders.amount), sum(orders.amount)], ..., estimated_rows=Exact(1), emit=aggregate(...)
```

Shared types and restrictions apply to both ungrouped and grouped aggregates:

| Clause or function | Supported input types |
| --- | --- |
| `COUNT`, `MIN`, `MAX`, `GROUP BY` keys | `Boolean`, integers, `Float32`/`Float64`, `Decimal32`/`64`/`128`, `Date32`/`Date64`, `Timestamp`, UTF-8, binary |
| `SUM`, `AVG` | Integers, `Float32`/`Float64`, `Decimal32`/`64`/`128` |

`COUNT(*)` is always supported. `SUM` widens signed integers to `Int64`, unsigned integers to `UInt64`, floats to `Float64`, and decimals within the same bit width. Unordered `Float32` and `Float64` `SUM` and `AVG`, plus integer `AVG` widened to `Float64`, bind with permission to regroup additions.

Both aggregate forms require:

- Built-in `COUNT`, `MIN`, `MAX`, `SUM`, or `AVG` over non-volatile inputs from the table above, with no `ORDER BY` and no `IGNORE NULLS`. Any `DISTINCT` counts, sums, or averages share one `FILTER` clause.
- No `fetch` on `AggregateExec` or a coalescer directly above partial states.
- Any `FilterExec` between `AggregateExec` and `ScandalExec` has no `fetch`, translates as exact, and is not combined with an input `LIMIT` or `OFFSET`.
- Input limits come from a `GlobalLimitExec` or a redundant `LocalLimitExec` under a tighter global bound, with any `OFFSET` inside the known dense prefix and any scan `skip` paired with a bound.
- `ScandalExec` emits plain columns or `emit=project(...)`, has no `top_n`, no `position` column or filter, and no hash `RepartitionExec` above it.

On one partition, `ScandalExec(..., emit=aggregate(...))` replaces ordinary `AggregateExec` completely. On multiple partitions, `AggregateExec(Final)` stays above `CoalescePartitionsExec`. Decimal `AVG` and ungrouped `DISTINCT` `COUNT`, `SUM`, and `AVG` always keep `AggregateExec(Final)` even on one partition, whereas `MIN(DISTINCT ...)` and `MAX(DISTINCT ...)` run as ordinary extrema.

For an ungrouped `COUNT(DISTINCT expr)` over an `Int64` expression, including a nested field, ScanDAL can pass lists of distinct non-null keys directly to DataFusion's final merge. Ordinary counts can travel alongside those lists. This requires a plan that delivers partial states to the final aggregate without an intervening operator that needs individual keys.

## Grouped aggregates

`scandal_aggregate_pushdown` replaces partial `GROUP BY` and `SELECT DISTINCT` operators with `ScandalExec(..., emit=group_by(...))` ([Aggregates](../internals/aggregates.md)). ScanDAL emits mergeable partial rows or keys and may pass through uncombined rows, including duplicate keys within one batch, when adaptive grouping turns off. DataFusion therefore always keeps `AggregateExec(Final...)` above `ScandalExec` to merge duplicate keys within and across batches. Partial `AVG` emits two state columns, a nullable `UInt64` count and a `Float64` or decimal sum, while other aggregates emit one state column.

```sql
SELECT status, COUNT(*), SUM(amount) FROM orders GROUP BY status;
```

```text
AggregateExec: mode=FinalPartitioned, gby=[status], aggr=[count(*), sum(orders.amount)]
  RepartitionExec: partitioning=Hash([status], ...)
    ScandalExec: ..., emit=group_by(...)
```

In addition to the shared checks in [Ungrouped aggregates](#ungrouped-aggregates), grouped pushdown requires:

- `AggregateExec` is in non-hash-partitioned `Partial` mode or `Single` mode, with no `output_ordering`.
- Plain `GROUP BY` or `SELECT DISTINCT`, with no `GROUPING SETS`, `ROLLUP`, or `CUBE`.
- Every grouping key converts to Vortex with non-volatile inputs of a supported type.

On single-partition `Single` mode, the rule wraps `ScandalExec` in `AggregateExec(Final)`. Runtime join filters on plain grouping keys stay attached when there is no input row limit.

## Grouped Top-N

`scandal_group_topn` attaches `top_n` to `emit=group_by(...)` under `ORDER BY ... LIMIT k [OFFSET s]`, setting `complete=false` even for one key so boundary ties reach DataFusion's final merge and sort ([Grouped Top-N](../internals/runtime-filters.md#grouped-top-n)).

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

Attaching `top_n` requires:

- `SortExec` with `fetch` on one partition, or under `SortPreservingMergeExec` with a `fetch` no larger than the sort's `fetch`.
- Exactly one `AggregateExec` in `Final` or `FinalPartitioned` mode between `SortExec` and `ScandalExec`, with a non-empty single `GROUP BY` whose keys keep their input column slots.
- No `HAVING` filter, intermediate `fetch`, or computed `ProjectionExec` between `SortExec` and `ScandalExec`.
- Every `ORDER BY` key at the merge is a plain column, with a leading grouping key of a supported order type. A trailing aggregate column is allowed, whereas a computed sort expression blocks the rule.
- `ScandalExec` emits `emit=group_by(...)` with no input row slice, `position`, `limit`, `skip`, `top_n`, or inexact filter.

Seeing `top_n` does not guarantee a pruning cutoff. Only the leading run of direct, non-float grouping fields drives pruning, and any fallible filter, key, or measure input disables the cutoff. Every grouped aggregate pushed by DataFusion permits reordered partials. Pushing grouped `top_n` clears any existing dynamic filter on `ScandalExec`.

## Computed aggregate inputs

When `AggregateExec` stays in DataFusion, such as with `BOOL_OR` or a UDAF, `scandal_scalar_inputs` moves qualifying computed grouping keys and aggregate arguments into `emit=project(...)` on `ScandalExec` ([Staying encoded](../internals/encoded.md)).

```sql
SELECT status, BOOL_OR(amount > 100) FROM orders GROUP BY status;
```

```text
AggregateExec: mode=Partial, ...
  ScandalExec: ..., projection=[arg0, arg1], ..., emit=project(...)
```

Extracting computed inputs requires:

- `with_projection_pushdown(true)` and an `AggregateExec` in `Partial`, `Single`, or `SinglePartitioned` mode directly over `ScandalExec`.
- No `GROUPING SETS`, `FILTER`, `ORDER BY`, fused limit, volatile inputs, or dynamic filters produced by the aggregate.
- At least one non-column, non-literal argument qualifying under [Column and scalar projections](#column-and-scalar-projections).
- Aggregate arguments that DataFusion can rebuild without changing the output schema.

## Left-join match counts

`scandal_preaggregate_join_counts` counts non-null values from a right-side `ScandalTable` by join key before a `LEFT JOIN`, then sums those counts with `COALESCE(..., 0)` after the join so `scandal_aggregate_pushdown` can run inside the right-side scan ([Aggregates](../internals/aggregates.md)).

With `customers.customer_id` and `orders.customer_id` of the same integer type:

```sql
SELECT a.customer_id, COUNT(b.amount)
FROM customers a LEFT JOIN orders b ON a.customer_id = b.customer_id
GROUP BY a.customer_id;
```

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

This rewrite requires:

- One grouping key `a.key` and one `COUNT(b.col)` with no `DISTINCT`, `FILTER`, `ORDER BY`, `IGNORE NULLS`, or `RESPECT NULLS`.
- A `LEFT JOIN ... ON a.key = b.key` directly below the aggregate, or with only a plain-column projection between them.
- No `USING`, `IS NOT DISTINCT FROM`, extra join keys, or join filter.
- Table-qualified `a.key`, `b.key`, and `b.col`, with `b.col` only on the right and `a.key` and `b.key` of the same integer type.
- A right side that reaches a `ScandalTable` without `LIMIT` or `OFFSET`, through only plain projections, filters, and aliases.

## List unnesting

`scandal_unnest_pushdown` replaces an `UnnestExec` over one or more lists and its surrounding filters and projections with `emit=unnest(...)` on `ScandalExec` ([Lists and UNNEST](../internals/lists.md)).

```sql
SELECT customer, tag
FROM (SELECT customer, UNNEST(tags) AS tag FROM orders)
WHERE tag = 'rush';
```

```text
ScandalExec: ..., projection=[customer, tag], ..., emit=unnest($tags), element_filter=Some(...), post_filter=None
```

Pushing `UNNEST` requires:

- `with_projection_pushdown(true)` and non-hash outer partitioning.
- A plain `ScandalExec` with no `limit`, `skip`, `position`, `top_n`, or inexact filters.
- Below `UnnestExec`, non-volatile projections and exact, non-dynamic Vortex filters.
- Depth-1 expansion of list columns or list fields in structs, keeping the column count unchanged and leaving any enclosing struct intact.
- Other input expressions disjoint from each expanded list's field path.
- No `fetch` on any `FilterExec` directly above or below `UnnestExec`.

When one expansion produces a list of structs for a second `UNNEST`, DataFusion performs the second expansion. If only named fields of its elements are used, ScanDAL can skip the other fields while reading the first list. Selecting the whole element keeps all fields.

For side-by-side lists, ScanDAL pads each shorter list with nulls before applying pushed predicates in `post_filter`. For one list, outer filters above `UnnestExec` land in three places:

- `element_filter`: infallible pure-element conditions when null lists are dropped, or when a pure-element filter such as `tag = 'rush'` rejects null elements.
- `post_filter`: mixed, fallible, or null-preserving conditions.
- Remaining `FilterExec`: volatile, dynamic, or unconvertible conditions.

## Joins on row position

`scandal_position_join` replaces an inner `HashJoinExec` on a `ScandalTable`'s virtual `position` column with `PositionGather`, fetching only matching rows in the order of the address input within each partition ([Random access](../internals/positions.md)).

```sql
SELECT o.customer, o.amount
FROM orders o JOIN hits h ON o.row_pos = h.addr;
```

```text
PositionGather
  ...
```

This rewrite requires:

- An `INNER JOIN` on one equality between two bare columns, with no join filter, runtime filter, `fetch`, or fused projection.
- One child that is a plain `ScandalExec` projecting its virtual `position` key, with no `WHERE`, runtime, or `position` filters and no `limit`, `skip`, or `top_n`.
- A bounded other child supplying `UInt64` addresses.

Saved row addresses remain valid only for the same revision checked with `ScandalTable::position_revision` and `ScandalTable::at_revision`.
