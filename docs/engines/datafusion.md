# ScanDAL in DataFusion

[`scandal-datafusion`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/lib.rs) connects ScanDAL to Apache DataFusion 56 via [`ScandalTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/table.rs) (`TableProvider`), [`ScandalExec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) (`ExecutionPlan`), SQL table functions, external table factories, and eight optimizer rules.

## Registration

Install the rules on `SessionStateBuilder`, build `SessionContext`, then register functions or tables:

```rust
use std::sync::Arc;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use scandal_datafusion::{ScandalTable, register_rules, register_table_functions};

let state = register_rules(SessionStateBuilder::new().with_default_features()).build();
let ctx = SessionContext::new_with_state(state);
let formats = scandal_formats::defaults();
register_table_functions(&ctx, formats.clone())?;

let orders = ScandalTable::open_in(&ctx.state(), ["s3://bucket/orders/"], formats).await?;
ctx.register_table("orders", Arc::new(orders))?;
```

`register_table_functions` installs `scandal_<name>(path [, options...])` and factory `SCANDAL_<NAME>` for each reader in `Formats`. `scandal_formats::defaults()` registers Parquet, Vortex, Arrow IPC, Lance files, DuckDB files, Delta Lake, Iceberg, and Lance tables.

```sql
CREATE EXTERNAL TABLE orders STORED AS SCANDAL_PARQUET
PARTITIONED BY (day DATE) LOCATION 's3://bucket/orders/'
OPTIONS ('filename' 'path', 'position' 'row_pos');
```

| Entry point | Purpose |
| --- | --- |
| [`register_rules`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/lib.rs) | Installs all logical and physical rules. |
| [`register_rules_with_aggregates`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/lib.rs) / `register_rules_with_join_counts` | Toggles aggregate pushdown or `PreaggregateJoinCounts`. |
| [`register_table_functions`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/sources.rs) | Registers `scandal_<name>` UDTFs and `SCANDAL_<NAME>` factories. |
| `ScandalTable::open` / `open_in` | Opens local paths or `object_store` URLs (files, globs, directories). |
| `open_partitioned` / `open_table` | Opens Hive listings (with optional filename) or named readers with `Options`. |
| `open*_with_store` / `open_table_with_session` | Shares a metadata `Store` or `VortexSession` (`new_scandal_session`). |
| `with_arrow_schema` / `with_projection_pushdown` / `with_sort_order` | Picks Arrow types, toggles `ScanEmit::Project`, or sets per-file order. |
| `with_position` / `position_revision` / `at_revision` / `take` | Exposes `UInt64` row addresses, checks revisions, and opens [`Take`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs). |

Without `register_rules`, standard hooks still push projections (`try_swapping_with_projection`), static filters (including `position = k` and `position IN (...)`), `LIMIT`, `OFFSET`, single-partition sort removal, dynamic filters, and resident statistics.

## Execution on Tokio

All partitions of a `ScandalExec` share one [`Host`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs) and `Scan`. Each partition holds a `Worker` seat and steps the scan on the polling thread; ScanDAL spawns no worker threads.

`Host` wakes idle partitions with `Notify::notify_waiters` because DataFusion may keep a stream open without polling or dropping it. Each poll takes at most `STEPS` (8) steps before `tokio::task::yield_now().await`, so ready batches never starve a runtime thread.

Reads are pulled after steps and completions up to `Scan::more_reads()` and run in a `JoinSet` on the caller's runtime:

- On Linux `ext4` and `XFS`, local reads first attempt `preadv2(..., RWF_NOWAIT)` on the polling thread; short reads move with their initialized prefix to `spawn_blocking_on`. Blocking workers loop while reads remain wanted, keep one checked descriptor per file, and release it when idle or done.
- Remote reads run `object_store` futures on `spawn_on` with version or ETag checks.
- Revisions are validated before the first step and after the last via a shared future so any partition can finish validation.

Dropping the last active stream aborts in-flight reads without cancelling unstarted partitions; dropping the last remaining partition cancels the `Scan`. Scans, `Take` streams, footers, and manifests share a soft `Memory` bank keyed by DataFusion's `MemoryPool` pointer and mirrored into one non-spillable `MemoryReservation` (`"ScanDAL"`). See [I/O scheduling](../internals/io.md), [Workers](../internals/workers.md), and [Memory and caching](../internals/memory.md).

## Optimizer rules

`register_rules` installs one logical rule (`PreaggregateJoinCounts`) and seven physical rules: [`PositionJoin`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/position.rs) at index 0; [`ScandalUnnestRule`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/unnest/mod.rs) before `PushdownSort` or `FilterPushdown(Post)`; [`RestoreFetch`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/fetch.rs) before `FilterPushdown` and `FilterPushdown(Post)`; [`PushTopN`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/topk.rs) between that second `RestoreFetch` and `FilterPushdown(Post)`; then [`AggregatePushdownRule`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/aggregate/mod.rs), [`ScalarInputs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/rules/projection.rs), and [`DeferProbe`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/probe.rs).

### `PreaggregateJoinCounts`

Logical rule (`scandal_preaggregate_join_counts`, bottom-up). Matches grouped `COUNT(b.col)` over a `LEFT JOIN` on one integer equality `a.key = b.key`, grouped by `a.key`, where `b.col` is from the right input and that input reaches a `ScandalTable` scan (no `fetch` or `skip`) through plain projections, filters, and aliases.

```text
-- Before (logical)
Aggregate: groupBy=[[a.customer]], aggr=[[count(b.amount)]]
  Left Join: a.customer = b.customer
    TableScan: customers AS a
    TableScan: orders AS b

-- After (logical)
Projection: a.customer, coalesce(sum(__scandal_counts_1.n), Int64(0)) AS count(b.amount)
  Aggregate: groupBy=[[a.customer]], aggr=[[sum(__scandal_counts_1.n)]]
    Left Join: a.customer = __scandal_counts_1.key
      TableScan: customers AS a
      SubqueryAlias: __scandal_counts_1
        Aggregate: groupBy=[[b.customer AS key]], aggr=[[count(b.amount) AS n]]
          TableScan: orders AS b
```

`AggregatePushdownRule` then counts inside the scan before the join; `SUM` and `COALESCE(..., 0)` preserve repeated and unmatched left keys.

Declines non-`LEFT`, `USING`, or null-aware joins, join filters, non-integer or mismatched keys, `DISTINCT`/filtered/ordered counts, and other right operators.

### `PositionJoin`

Physical rule (`scandal_position_join`). Matches an inner `HashJoinExec` (one equality key, no filter, projection, fetch, or dynamic filters) joining `ScandalExec`'s `UInt64` position column to a bounded input's `UInt64` column.

```text
-- Before
HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(row_pos@0, addr@0)]
  ScandalExec: partitions=4, projection=[row_pos, amount], files=10
  MemoryExec: partitions=1

-- After
PositionGather
  MemoryExec: partitions=1
```

[`PositionGather`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/position.rs) uses [`Take`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs) ([Gather](../internals/positions.md)) to read only pages holding requested addresses in probe order.

Declines non-inner joins, extra predicates or projections, and `ScandalExec` with filters, limit, skip, Top-N, address restriction, or non-`Columns` emit.

### `ScandalUnnestRule`

Physical rule (`scandal_unnest_pushdown`). Matches a depth-1 single-list `UnnestExec` (`List`, `LargeList`, `ListView`, `LargeListView`, `FixedSizeList`) over `ScandalExec` with optional surrounding `ProjectionExec`, `FilterExec`, and buffer or round-robin `RepartitionExec`.

```text
-- Before
FilterExec: x@1 > 1 AND x@1 > id@0
  UnnestExec
    ScandalExec: partitions=4, projection=[id, xs], files=1

-- After
ScandalExec: partitions=4, projection=[id, x], files=1, emit=unnest($.xs), element_filter=Some(...), post_filter=Some(...)
```

`ScanEmit::Unnest` runs element filters before parent materialization, upgrades null-preserving modes to `Drop` when an outer filter rejects nulls, and keeps untranslatable, volatile, or dynamic conjuncts in a residual `FilterExec`.

Declines struct, multi-column, or depth > 1 unnests, overlapping sibling projections, fetched filters, dynamic/untranslatable inner filters, and scans with limit, skip, residual filter, positions, or non-`Columns` emit.

### `RestoreFetch`

Physical rule (`scandal_restore_fetch`). Matches `FilterExec`, `CoalescePartitionsExec`, `CoalesceBatchesExec`, or `HashJoinExec` with a fused `fetch` above `ScandalExec`, unless directly under `LocalLimitExec`.

```text
-- Before
CoalescePartitionsExec: fetch=10
  ScandalExec: partitions=4, projection=[customer], files=3

-- After
LocalLimitExec: fetch=10
  CoalescePartitionsExec: fetch=10
    ScandalExec: partitions=4, projection=[customer], files=3
```

Those four operators forward parent predicates past fused fetches; `LocalLimitExec` stops parent filters from crossing `LIMIT` while keeping early flushing.

Declines `SortExec` (already blocks parent filters and needs `fetch` for Top-K), subtrees without `ScandalExec`, and guarded nodes.

### `PushTopN`

Physical rule (`scandal_topn`). Matches `SortPreservingMergeExec(fetch)` over `SortExec(fetch)`, or single-partition `SortExec(fetch)`, above `ScandalExec` through optional `ProjectionExec`, `CoalescePartitionsExec`, `RepartitionExec`, `CooperativeExec`, or `BufferExec`.

```text
-- Before
SortPreservingMergeExec: [amount@1 DESC], fetch=10
  SortExec: TopK(fetch=10), expr=[amount@1 DESC]
    ScandalExec: partitions=4, projection=[customer, amount], files=3

-- After
SortPreservingMergeExec: [amount@1 DESC], fetch=10
  SortExec: TopK(fetch=10), expr=[amount@1 DESC]
    ScandalExec: partitions=4, projection=[customer, amount], files=3, top_n=10, keys=1, complete=true
```

`Wanted::TopN` visits highest-ranked blocks first and tightens its cutoff before reading payload columns; DataFusion keeps the sort for final order. Running before `FilterPushdown(Post)` avoids a duplicate Top-K dynamic filter.

Declines multi-partition `SortExec` without a global merge fetch (or where merge fetch > sort fetch), intermediate `FilterExec`/`fetch`, scans with limit, skip, dynamic/residual filters, positions, or non-`Columns`/`Project` emit, and unlowerable leading keys. Partial prefixes set `complete=false`.

### `AggregatePushdownRule`

Physical rule (`scandal_aggregate_pushdown`). Matches ungrouped `AggregateExec` (`Single`, `SinglePartitioned`, `Partial`, or single-partition `Final -> CoalescePartitionsExec -> Partial`) and grouped or `DISTINCT` `AggregateExec` (`Partial`/`Single`) over `ScandalExec`, through optional projections, exact filters, coalescers, non-hash repartitions, and exact limits.

```text
-- Before
AggregateExec: mode=FinalPartitioned, gby=[status@0], aggr=[count(*), sum(amount)]
  RepartitionExec: partitioning=Hash([status@0], 4)
    AggregateExec: mode=Partial, gby=[status@0], aggr=[count(*), sum(amount)]
      ScandalExec: partitions=4, projection=[status, amount], files=3

-- After
AggregateExec: mode=FinalPartitioned, gby=[status@0], aggr=[count(*), sum(amount)]
  RepartitionExec: partitioning=Hash([status@0], 4)
    ScandalExec: partitions=4, projection=[status, count(*), sum(amount)], files=3, emit=group_by(...)
```

`ScanEmit::Aggregate` and `ScanEmit::GroupBy` answer `COUNT`, `MIN`, `MAX`, `SUM`, and `AVG` (with `FILTER` and `DISTINCT`) from metadata when zone facts suffice and fold dictionary codes before export. Single-partition `Decimal` `AVG` and streamed `DISTINCT` keep a `Final` `AggregateExec`. See [Aggregates and UNNEST](../internals/aggregates.md).

Declines `fetch`, grouping sets, `ORDER BY`, `IGNORE NULLS`, hash-partitioned partials, unsupported types, `DISTINCT` measures with differing `FILTER`s, coalescer fetches over partials, and scans with positions, residual filters, or filtered/sparse slices.

### `ScalarInputs`

Physical rule (`scandal_scalar_inputs`). Matches any `ProjectionExec` directly over `ScandalExec`, or a `Partial`/`Single`/`SinglePartitioned` `AggregateExec` directly over `ScandalExec` (optional `CooperativeExec`) with non-literal computed arguments.

```text
-- Before
AggregateExec: mode=Partial, gby=[extract(year, day@0)], aggr=[custom_udaf(amount@1 * 2)]
  ScandalExec: partitions=4, projection=[day, amount], files=3

-- After
AggregateExec: mode=Partial, gby=[arg0@0], aggr=[custom_udaf(arg1@1)]
  ScandalExec: partitions=4, projection=[arg0, arg1], files=3, emit=project(...)
```

When `AggregatePushdownRule` declines an aggregate, `ScalarInputs` pushes computed arguments into `ScanEmit::Project` via `try_swapping_with_projection` while aggregation stays in DataFusion.

Declines grouping sets, measure `FILTER`/`ORDER BY`, limit options, produced dynamic filters, volatile expressions, plain-column inputs, and rejected projections.

### `DeferProbe`

Physical rule (`scandal_defer_probe`). Matches `HashJoinExec` producing dynamic filters whose probe subtree has a multi-input `CoalescePartitionsExec` or `SortPreservingMergeExec` above a `ScandalExec` subscribed to one of those filter IDs.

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

`HashJoinExec` opens both children before polling builds, starting multi-input fan-ins before build bounds exist. [`OnDemand`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/probe.rs) delays `child.execute` until the probe is polled.

Declines single-input fan-ins, wrapped subtrees, joins without dynamic filters, and branches not consuming that filter ID. Wrapping only the fan-in prevents deadlocks on nested partitioned joins when an outer build partition is empty.

## Dynamic filters

[`handle_child_pushdown_result`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/filter.rs) handles two phases. `Pre` absorbs exact infallible static filters on `ScanEmit::Columns` (without positions) with `PushedDown::Yes`. `Post` attaches non-volatile `DynamicFilterPhysicalExpr` conjuncts as advisory `Wanted::Candidates` (`Advice`) with `PushedDown::No`, leaving final verification in DataFusion.

Dynamic filters attach to `Columns`, `Project` (substituted to table columns), `GroupBy` (direct grouping columns), and `Unnest` (direct parent columns). They are declined on `Aggregate` and whenever `limit`, `skip`, `aggregate_rows`, or `top_n` is set.

Each dynamic filter splits into two [`DynamicExpressionSource`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/expr/dynamic.rs) streams:

- `NativeBounds` translates comparisons, `BETWEEN`, and membership tests natively. For multi-key Top-K `(a > k) OR (a = k AND b < m)`, it also emits `a >= k` so `a` prunes zones without reading `b`.
- `OpaqueLookup` wraps `HashTableLookupExpr` and literal tuple `IN` lists in [`DataFusionExprFn`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/expr/opaque.rs). On single-column integer `HashTableLookupExpr`, [`bitmap`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/expr/hash_lookup.rs) queries `KeyRangeBitmap` to prune zones in gaps between build keys. Probing uses a per-generation [`SelectivityGate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/expr/opaque.rs): if over 50% of 1,048,576 (`1 << 20`) rows pass, probing stops for that generation.

See [Runtime filters](../internals/runtime-filters.md).

## What DataFusion cannot express yet

These limits come from DataFusion 56's execution traits:

- `MemoryPool` has no value-buffer allocator. ScanDAL mirrors its soft `Memory` bank into one non-spillable `MemoryReservation`; scans may overdraw for earliest delivery, and downstream buffers leave the bank.
- Streams fix one Arrow schema. `with_arrow_schema` picks dictionary or run-end types up front, without per-batch encoding negotiation, constant/sequence arrays, or batch sequence numbers.
- `with_fetch` is per-partition while `ScandalExec`'s `limit` is global. With multiple partitions, `with_fetch` accepts only bounds `>= limit`, leaving tighter local caps in DataFusion.
- `try_pushdown_sort` removes a global sort only on one partition. Otherwise `EquivalenceProperties` advertises per-partition order for `SortPreservingMergeExec`; reverse traversal is unsupported.
- `HashJoinExec` opens probes before polling builds, and `FilterExec`, `CoalescePartitionsExec`, `CoalesceBatchesExec`, and `HashJoinExec` forward parent filters past fused fetches (`DeferProbe` and `RestoreFetch` work around both).
- `TableFunctionImpl::call_with_args` is synchronous, so `scandal_<name>` needs a multi-thread Tokio runtime and omits Hive, `filename`, and `position` options (use `CREATE EXTERNAL TABLE` or `open_partitioned`).
- `PositionGather` announces one probe slice per partition at a time (unlike `Take::announce` lookahead), and an outer `fetch` cannot cap the probe since missing addresses drop rows.
- `GroupBy` dynamic filters prune direct grouping columns only, `DISTINCT` measures with differing `FILTER`s stay in DataFusion, and filtered or sparse `OFFSET` applies a global skip above the scan.
