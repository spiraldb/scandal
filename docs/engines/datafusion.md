# ScanDAL in DataFusion

[`scandal-datafusion`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/lib.rs) is the DataFusion adapter for ScanDAL, a library that reads columnar files and tables. It plugs into Apache DataFusion 56 through [`ScandalTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/table.rs) (a `TableProvider`), SQL table functions, external table factories, and eight optimizer rules.

## Registration and first query

Install the rules on `SessionStateBuilder`, build `SessionContext`, register tables or SQL functions, and query:

```rust
use std::sync::Arc;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use scandal_datafusion::{ScandalTable, register_rules, register_table_functions};

let state = register_rules(SessionStateBuilder::new().with_default_features()).build();
let ctx = SessionContext::new_with_state(state);
let formats = scandal_formats::defaults();
register_table_functions(&ctx, formats.clone())?;

let orders = ScandalTable::open_in(&ctx.state(), ["orders/"], formats).await?;
ctx.register_table("orders", Arc::new(orders))?;

let df = ctx
    .sql("SELECT customer, amount FROM orders WHERE day = DATE '2026-03-14' AND status = 'refunded'")
    .await?;
```

`register_table_functions` installs `scandal_<name>(path [, options...])` and `CREATE EXTERNAL TABLE` factory `SCANDAL_<NAME>` for each format reader in the `Formats` registry. `scandal_formats::defaults()` registers Parquet, Vortex, Arrow IPC, DuckDB files, Delta Lake, Iceberg, Lance tables (`scandal_lance`), and Lance files (`scandal_lance_file`).

```sql
CREATE EXTERNAL TABLE orders STORED AS SCANDAL_PARQUET
PARTITIONED BY (day DATE)
LOCATION 'orders/'
OPTIONS ('filename' 'path', 'position' 'row_pos');
```

`'filename'` adds a file-path column, and `'position'` adds a virtual `UInt64` row-address column.

Without `register_rules`, DataFusion's standard hooks still push projections, `WHERE` filters (including `position = k` and `position IN (...)`), `LIMIT`, `OFFSET`, single-partition sort removal, runtime filters (DataFusion's dynamic filters from joins and Top-N), and already-loaded statistics. `register_rules` adds eight rules:

| Rule | What moves into the scan |
| --- | --- |
| [`PreaggregateJoinCounts`](#preaggregatejoincounts) | Counts right-side matches by key before a `LEFT JOIN`. |
| [`PositionJoin`](#positionjoin) | Replaces a row-position inner join with direct row lookups. |
| [`ScandalUnnestRule`](#scandalunnestrule) | Pushes `UNNEST` of one or more lists and element filters. |
| [`RestoreFetch`](#restorefetch) | Blocks outer filters from crossing `LIMIT`. |
| [`PushTopN`](#pushtopn) | Prioritizes files and row groups for `ORDER BY ... LIMIT k`. |
| [`AggregatePushdownRule`](#aggregatepushdownrule) | Pushes `COUNT`, `MIN`, `MAX`, `SUM`, `AVG`, `GROUP BY`, `DISTINCT`. |
| [`ScalarInputs`](#scalarinputs) | Pushes computed projection or aggregate arguments. |
| [`DeferProbe`](#deferprobe) | Defers opening a multi-partition probe side until its first poll. |

## Reading `EXPLAIN` output

Run `EXPLAIN` to check what reached ScanDAL's physical scan operator, `ScandalExec`. When every filter condition pushes down completely, `FilterExec` disappears and both conditions and `LIMIT` appear on `ScandalExec`:

```sql
EXPLAIN SELECT customer, amount FROM orders
WHERE status = 'refunded' AND amount > 100 LIMIT 3;
```

```text
ScandalExec: partitions=1, projection=[customer, amount], files=1, estimated_rows=Inexact(3), filters=[($.status = "refunded"), ($.amount > 100i64)], limit=3
```

When DataFusion keeps a filter condition, `FilterExec` stays above the scan, its columns stay in `projection`, and `limit` leaves `ScandalExec` so rejected rows do not count toward the limit:

```sql
EXPLAIN SELECT customer FROM orders
WHERE amount > 100 AND md5(status) < '8' LIMIT 3;
```

```text
LocalLimitExec: fetch=3
  FilterExec: md5(status@1) < 8, projection=[customer@0], fetch=3
    ScandalExec: partitions=1, projection=[customer, status], files=1, estimated_rows=Inexact(...), filters=[($.amount > 100i64)]
```

On `ScandalExec`, `projection` lists emitted columns, `filters` lists non-position `WHERE` conditions, and `emit` names any pushed rewrite (`project`, `aggregate`, `group_by` for `GROUP BY`/`DISTINCT`, or `unnest`). `top_n=K, keys=M, complete=true|false` marks Top-N (`complete=false` when only a leading key prefix pushed down). `dynamic=[...]` shows runtime filters from a join or Top-N above; `skip` and `limit` show pushed `OFFSET` and `LIMIT`.

Run `EXPLAIN ANALYZE` to inspect pruning and I/O. `ScandalExec` reports `files_opened`, `files_excluded`, `rows_considered`, `rows_delivered`, `reads`, `bytes_read`, `bytes_decoded`, `read_ns`, `decode_ns`, and cross-scan metadata cache hits (`store_hits`). When non-zero, it adds `pages_decoded` and counts of whole ranges of rows ruled out by stats, page indexes, dictionaries, Bloom filters, joins, and Top-N (`zones_stats`, `zones_index`, `zones_dict`, `zones_bloom`, `zones_join`, `zones_top`).

## Settings and options

ScanDAL reads concurrency, batch size, memory budget, and remote stores from DataFusion's session.

| DataFusion setting | Effect |
| --- | --- |
| `datafusion.execution.target_partitions` | Initial scan partition count, directory-open concurrency, metadata cache shard count. |
| `datafusion.execution.batch_size` | Target rows per batch for scans and position lookups (`ScandalTable::take`, `PositionGather`). |
| `RuntimeEnv` memory pool | Soft memory budget (1 GiB if unknown), reported under `"ScanDAL"`. |
| `SessionContext::register_object_store` | Object stores for remote URLs (`s3://`, `gs://`). |

Rule toggles and table options live on `SessionStateBuilder`, `ScandalTable`, and `CREATE EXTERNAL TABLE`.

| Option | Purpose |
| --- | --- |
| `register_rules_with_aggregates` / `register_rules_with_join_counts` | Toggle both aggregate rules or just `PreaggregateJoinCounts`. |
| `ScandalTable::open` / `open_in` / `open_table` | Open local paths, object-store URLs, or a named format with format options (`Options`). |
| `open_partitioned` / `PARTITIONED BY`, `OPTIONS ('filename' ...)` | Add Hive partition columns and optional path column. |
| `open*_with_store` / `open_table_with_session` | Share a metadata cache (`Store`), or pass a `VortexSession` (`new_scandal_session`) for custom encodings or converters. |
| `with_arrow_schema` | Pick compatible Arrow types (`Utf8`, `Dictionary`) before enabling a position column. |
| `with_projection_pushdown` | Toggle scalar projection and `UNNEST` pushdown (default `true`). |
| `with_sort_order` / `WITH ORDER (col ...)` | Declare a per-file leading sort column on a file listing. |
| `with_position` / `OPTIONS ('position' ...)` | Expose `UInt64` row addresses; pair with `position_revision`/`at_revision` (pin snapshot) and `take` (fetch rows by address). |

## Optimizer rules

`register_rules` installs one logical rule (`PreaggregateJoinCounts`) and seven physical rules. The plans below are abbreviated.

### `PreaggregateJoinCounts`

Matches grouped `COUNT(b.col)` over a `LEFT JOIN` on one integer equality `a.key = b.key`, grouped by `a.key`, where `b.col` comes from a right-side `ScandalTable` ([`join_counts.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/join_counts.rs)). Pushing the count below the join lets `AggregatePushdownRule` count inside the scan; `SUM` and `COALESCE(..., 0)` preserve repeated and unmatched left keys.

```sql
SELECT a.customer, COUNT(b.amount)
FROM customers a LEFT JOIN orders b ON a.customer = b.customer
GROUP BY a.customer;
```

```text
-- Before (logical)
Aggregate: groupBy=[[a.customer]], aggr=[[count(b.amount)]]
  Left Join: a.customer = b.customer
    SubqueryAlias: a
      TableScan: customers
    SubqueryAlias: b
      TableScan: orders

-- After (logical)
Projection: a.customer, coalesce(sum(__scandal_counts_1.n), Int64(0)) AS count(b.amount)
  Aggregate: groupBy=[[a.customer]], aggr=[[sum(__scandal_counts_1.n)]]
    Left Join: a.customer = __scandal_counts_1.key
      SubqueryAlias: a
        TableScan: customers
      SubqueryAlias: __scandal_counts_1
        Aggregate: groupBy=[[b.customer AS key]], aggr=[[count(b.amount) AS n]]
          SubqueryAlias: b
            TableScan: orders
```

Declines when:

- The join is not `LEFT JOIN ... ON a.key = b.key` (`INNER`, `USING`, `IS NOT DISTINCT FROM`, multiple keys, or join filters).
- The query uses `COUNT(*)`, `COUNT(DISTINCT ...)`, `FILTER`, ordered counts, multiple aggregates, or multiple group keys.
- Keys are not matching integer types, or the right side has `LIMIT`, `OFFSET`, aggregation, or a join.

### `PositionJoin`

Matches an inner join on one equality between a `ScandalTable`'s `UInt64` position column and a `UInt64` column from a bounded input ([`position.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/position.rs)). It replaces the hash join with `PositionGather`, which looks up rows by position and returns matches in probe order ([Row positions and Gather](../internals/positions.md)).

```sql
SELECT o.customer, o.amount
FROM orders o JOIN hits h ON o.row_pos = h.addr;
```

```text
-- Before
HashJoinExec: mode=Auto, join_type=Inner, on=[(row_pos@2, addr@0)]
  ScandalExec: partitions=4, projection=[customer, amount, row_pos], files=10
  DataSourceExec: partitions=1

-- After
PositionGather
  DataSourceExec: partitions=1
```

Declines when:

- The join is not inner, compares non-`UInt64` columns, or probes an unbounded stream.
- The join has extra conditions, a runtime filter, a fused projection, or a fetch limit.
- The positioned scan also has a `WHERE` filter, `LIMIT`, `OFFSET`, or `ORDER BY ... LIMIT`.

### `ScandalUnnestRule`

Matches a depth-1 `UNNEST` of one or more lists (`List`, `LargeList`, `ListView`, `LargeListView`, or `FixedSizeList`) over `ScandalExec`, with surrounding projections and filters ([`rules/unnest/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/unnest/mod.rs)). For a single list, when `UNNEST` drops null lists, ScanDAL can apply element filters that cannot fail before decoding columns needed only for output. For side-by-side lists, ScanDAL pads each shorter list with nulls before applying element filters. Unpushed conditions above `UNNEST`, including runtime filters, stay in `FilterExec`.

When one expansion produces a list of structs for a second `UNNEST`, DataFusion performs the second expansion. If only named fields of its elements are used, ScanDAL can skip the other fields while reading the first list. Selecting the whole element keeps all fields.

```sql
SELECT customer, tag
FROM (SELECT customer, UNNEST(tags) AS tag FROM orders)
WHERE tag = 'rush';
```

```text
-- Before
FilterExec: tag@1 = rush
  UnnestExec
    ScandalExec: partitions=4, projection=[customer, tags], files=1

-- After
ScandalExec: partitions=4, projection=[customer, tag], files=1, emit=unnest($tags), element_filter=Some(...), post_filter=None
```

Declines when:

- The query unnests a struct or nested lists deeper than one level.
- The scan has `LIMIT` or `OFFSET`, emits or filters on `position`, or projects another column overlapping the unnested list path.
- A filter below `UNNEST` cannot be pushed into the scan (such as a volatile expression).

### `RestoreFetch`

Matches a `LIMIT` folded as `fetch` into `FilterExec`, `CoalescePartitionsExec`, `CoalesceBatchesExec`, or `HashJoinExec` above `ScandalExec` ([`rules/fetch.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/fetch.rs)). Those four DataFusion 56 operators forward parent filters past `fetch`, so `RestoreFetch` wraps them in `LocalLimitExec` to stop outer filters from crossing `LIMIT`.

```sql
SELECT * FROM (SELECT customer FROM orders LIMIT 10) t WHERE t.customer = 42;
```

```text
-- Before
CoalescePartitionsExec: fetch=10
  ScandalExec: partitions=4, projection=[customer], files=3

-- After
LocalLimitExec: fetch=10
  CoalescePartitionsExec: fetch=10
    ScandalExec: partitions=4, projection=[customer], files=3
```

Declines when:

- The folded `fetch` is on `SortExec`, which already blocks parent filters and needs `fetch` for Top-K.
- No `ScandalExec` sits below it, or `LocalLimitExec` already wraps it.

### `PushTopN`

For a pushed grouped aggregate, the rule follows column projections through one final merge with unchanged grouping slots. A remaining `HAVING`, a computed projection, or a slice below the aggregate prevents this rewrite. The [grouped cutoff](../internals/runtime-filters.md#grouped-top-n) keeps boundary ties for the final merge, sort and slice.

Matches a global `ORDER BY ... LIMIT k` (including `OFFSET`, folded into `fetch`) above `ScandalExec` through optional projections or coalescers ([`topk.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/topk.rs)). The scan uses min/max statistics to prioritize files and row groups. When the filter cannot fail, it skips files, row groups, and pages that cannot reach the top `k` plus the offset. DataFusion keeps `SortExec` for final order.

```sql
SELECT customer, amount FROM orders ORDER BY amount DESC LIMIT 10;
```

```text
-- Before
SortPreservingMergeExec: [amount@1 DESC], fetch=10
  SortExec: TopK(fetch=10), expr=[amount@1 DESC], preserve_partitioning=[true]
    ScandalExec: partitions=4, projection=[customer, amount], files=3

-- After
SortPreservingMergeExec: [amount@1 DESC], fetch=10
  SortExec: TopK(fetch=10), expr=[amount@1 DESC], preserve_partitioning=[true]
    ScandalExec: partitions=4, projection=[customer, amount], files=3, top_n=10, keys=1, complete=true
```

Declines when:

- `ORDER BY` has no `LIMIT`, or `LIMIT`/`OFFSET` already sits below the sort.
- A `WHERE` filter stays above the scan, or the scan has a runtime filter from a join, a `position` output, or a `position` filter.
- The leading `ORDER BY` expression cannot be pushed down, can fail, or has an unsupported type.

### `AggregatePushdownRule`

Matches ungrouped and grouped `COUNT`, `MIN`, `MAX`, `SUM`, and `AVG` (with `FILTER` and `DISTINCT`), plus `SELECT DISTINCT`, over `ScandalExec` through optional projections, fully pushed filters, and unfiltered limits ([`rules/aggregate/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/aggregate/mod.rs)). Where file or row-group metadata suffices, the scan answers without reading data pages. With a single dictionary key, it can group by code before export. DataFusion keeps a final merge for grouped results, multi-partition partials, `Decimal` `AVG`, and `DISTINCT` ([Aggregates and UNNEST](../internals/aggregates.md)).

For an ungrouped `COUNT(DISTINCT expr)` over an `Int64` expression, including a nested field, ScanDAL can pass lists of distinct non-null keys directly to DataFusion's final merge. Ordinary counts can travel alongside those lists. This requires a plan that delivers partial states to the final aggregate without an intervening operator that needs individual keys.

```sql
SELECT status, COUNT(*), SUM(amount) FROM orders GROUP BY status;
```

```text
-- Before
AggregateExec: mode=FinalPartitioned, gby=[status@0 as status], aggr=[count(*), sum(amount)]
  RepartitionExec: partitioning=Hash([status@0], 4)
    AggregateExec: mode=Partial, gby=[status@0 as status], aggr=[count(*), sum(amount)]
      ScandalExec: partitions=4, projection=[status, amount], files=3

-- After
AggregateExec: mode=FinalPartitioned, gby=[status@0 as status], aggr=[count(*), sum(amount)]
  RepartitionExec: partitioning=Hash([status@0], 4)
    ScandalExec: partitions=4, projection=[status, ...], files=3, emit=group_by(...)
```

Declines when:

- The query uses aggregates outside `COUNT`, `MIN`, `MAX`, `SUM`, and `AVG`, or unsupported types.
- The query uses `GROUPING SETS`, `ROLLUP`, `CUBE`, ordered aggregates, `IGNORE NULLS`, or different `FILTER`s on `DISTINCT` counts, sums, or averages.
- A `WHERE` condition stays above the scan, the scan uses `position`, it mixes a filter with `LIMIT`/`OFFSET`, or `OFFSET` goes beyond the initial range of rows known to have no gaps or deletes.

### `ScalarInputs`

Matches a projection or a partial/single aggregate directly above `ScandalExec` with computed keys or arguments ([`rules/projection.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/projection.rs)). When `AggregatePushdownRule` declines a query such as a custom UDAF, `ScalarInputs` can still move computed arguments into `emit=project(...)`.

A filter that remains in DataFusion can reuse a computed output by name. The rewrite requires a deterministic expression that every branch of the filter evaluates. All filter inputs must be available in the output, and moving the projection must preserve any guards on expressions that can fail.

When DataFusion casts a variable-length integer list to a list of doubles for `list_sum`, ScanDAL converts each element while adding it. It also recognizes sums of `list_transform` over the element's `IS NOT NULL` test or equality with an integer literal. Look for `scandal.list_reduce` in the scan expression. The sum skips nulls and returns null when there are no summands.

```sql
SELECT status, custom_udaf(amount > 100) FROM orders GROUP BY 1;
```

```text
-- Before
AggregateExec: mode=Partial, gby=[status@0 as status], aggr=[custom_udaf(...)]
  ScandalExec: partitions=4, projection=[status, amount], files=3

-- After
AggregateExec: mode=Partial, gby=[arg0@0 as status], aggr=[custom_udaf(...)]
  ScandalExec: partitions=4, projection=[arg0, arg1], files=3, emit=project(...)
```

Declines when:

- All keys and arguments are plain columns or literals.
- The aggregate uses `GROUPING SETS`, `FILTER`, `ORDER BY`, volatile expressions, or a fused limit.
- No computed expression qualifies. A fixed-width expression over fixed-width columns must narrow an input or replace at least two columns.

### `DeferProbe`

Matches a `HashJoinExec` with a runtime filter whose probe side has a multi-partition `CoalescePartitionsExec` or `SortPreservingMergeExec` above a `ScandalExec` listening for that filter ([`probe.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/probe.rs)). DataFusion opens both join children before polling the build side, so `DeferProbe` wraps that fan-in in `OnDemand` until the first probe poll.

```sql
SELECT o.amount FROM small_customers c JOIN orders o ON c.customer = o.customer;
```

```text
-- Before
HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(customer@0, customer@0)]
  ...
  CoalescePartitionsExec
    ScandalExec: partitions=4, projection=[customer, amount], files=3, dynamic=[DynamicFilter [ empty ]]

-- After
HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(customer@0, customer@0)]
  ...
  OnDemand
    CoalescePartitionsExec
      ScandalExec: partitions=4, projection=[customer, amount], files=3, dynamic=[DynamicFilter [ empty ]]
```

Runtime filters prune plain scans, pushed projections and `GROUP BY` on plain key columns. For `UNNEST`, they apply to columns copied directly from the parent row. ScanDAL uses them only to skip non-matching rows; DataFusion always rechecks the join. On single-column integer hash joins, ScanDAL uses a build-key bitmap when available to skip row groups and pages in key gaps. For each filter update, it stops row-level hash lookups if over 50% of rows pass after at least 1,048,576 rows tested ([Runtime filters](../internals/runtime-filters.md)).

Declines when:

- The join emits no runtime filter, or the scan cannot accept one (`LIMIT`, `OFFSET`, `top_n`, or ungrouped aggregate).
- The probe side has no multi-input coalescer or merge above the listening scan.

## Threads, I/O, memory, and ordering

All partitions of a `ScandalExec` share one scan, and ScanDAL spawns no worker threads. Each partition advances the scan on the Tokio thread polling its stream, yielding periodically so ready batches do not starve sibling tasks.

Local paths read straight from disk: on Linux `ext4` and `XFS`, the polling thread can serve pages already in the OS page cache from a shared file handle, while other local reads use Tokio's blocking pool. Remote URLs run on Tokio tasks through the session's `object_store`. Before scanning and at completion, ScanDAL checks local files whose versions it has recorded. Remote reads check the object version or ETag when available. Footers and manifests live in a shared metadata cache (`Store`), reusable with `open*_with_store` ([I/O scheduling](../internals/io.md), [Workers](../internals/workers.md)).

Scans, `ScandalTable::take` streams, and metadata reads through the same `MemoryPool` share one soft memory budget under one non-spillable `"ScanDAL"` reservation. A scan may briefly exceed it to finish its oldest active work rather than deadlock, and exported Arrow buffers leave ScanDAL's counter ([Memory and caching](../internals/memory.md)).

ScanDAL advertises per-partition sort order from metadata already loaded when the table opens and from `with_sort_order` or `WITH ORDER`, provided adjacent file bounds are known and agree. For a matching `ORDER BY`, DataFusion drops the sort and merges multiple ordered partitions with `SortPreservingMergeExec`.

Dropping one partition stream leaves the rest running. When the last active stream drops, ScanDAL aborts pending read tasks (running blocking reads can finish), and once every partition drops, the scan cancels.

## Limits

- You cannot enforce a hard memory limit or spill buffers through `MemoryPool` (DataFusion 56's `MemoryPool` has no value-buffer allocator hook, so ScanDAL mirrors tracked usage in a non-spillable `MemoryReservation`); leave headroom in `RuntimeEnv` for active batches and downstream operators.
- You cannot negotiate Arrow encodings per batch (Arrow `RecordBatchStream` exposes one schema per stream, with no per-batch encoding negotiation, constant/sequence array type, or batch sequence field); call `with_arrow_schema` up front for `Utf8` over `Utf8View` or dictionary columns.
- You cannot call `scandal_<name>(...)` on a single-threaded Tokio runtime, nor pass Hive partitions, `filename`, or `position`; use a multi-threaded runtime and `CREATE EXTERNAL TABLE` or the `ScandalTable` methods above.
- You cannot pass `WITH ORDER` or `with_sort_order` to table formats (Iceberg, Delta, Lance), nor scan in reverse; let snapshots supply order and DataFusion sort when the requested order differs.
- With multiple scan partitions, a global order still needs a merge and a per-partition `LIMIT` cannot tighten the global scan limit (`ExecutionPlan::with_fetch` applies per partition rather than globally across a shared scan). Set `target_partitions = 1` or let DataFusion keep the merge or cap.
- SQL `PositionJoin` fetches one batch of positions at a time and cannot push `LIMIT` into its probe side because missing or deleted positions drop rows; call `ScandalTable::take` when you know upcoming batches in advance so the scan can reuse decoded pages.
- You cannot push a `GROUP BY` runtime join filter onto a computed key, nor skip directly past filtered rows, row-address gaps, or deleted rows; group on a plain column for join pruning and let DataFusion apply filtered offsets.
