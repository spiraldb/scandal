# ScanDAL in DataFusion

Add `datafusion = "56"`, `tokio` with `macros` and `rt-multi-thread` features, `scandal-datafusion`, and `scandal-parquet` to `Cargo.toml`. See [Quickstart](../quickstart.md) for the git dependencies, Rust toolchain, and the `orders.parquet` fixture used below.

`scandal_<name>(...)` table functions require a multi-threaded Tokio runtime. On `current_thread`, the adapter fails with `table functions need a multi-thread Tokio runtime`.

```rust
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use scandal_datafusion::{Formats, register_rules, register_table_functions};
use scandal_parquet::Parquet;

#[tokio::main]
async fn main() -> datafusion::common::Result<()> {
    let state = register_rules(SessionStateBuilder::new().with_default_features()).build();
    let ctx = SessionContext::new_with_state(state);
    register_table_functions(&ctx, Formats::new().file(Parquet))?;

    ctx.sql(
        "SELECT customer, amount
         FROM scandal_parquet('orders.parquet')
         WHERE day = DATE '2026-03-14' AND status = 'refunded'
         ORDER BY customer",
    )
    .await?
    .show()
    .await?;
    Ok(())
}
```

To enable every bundled format, add `scandal-formats`, which requires `protoc`, and replace the [`register_table_functions`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/sources.rs) call with:

```rust
register_table_functions(&ctx, scandal_formats::defaults())?;
```

[`scandal_formats::defaults()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-formats/src/lib.rs) bundles Parquet, Vortex, Arrow IPC, DuckDB files, Delta Lake, Iceberg, Lance tables, and Lance files. `register_table_functions` installs both `scandal_<name>` SQL functions and `SCANDAL_<NAME>` external table factories.

DataFusion pushes physical filters and runtime filters into eligible scans by default. Call [`register_rules`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/lib.rs) to enable additional rewrites.

| Registration | What it enables |
| --- | --- |
| Built-in DataFusion hooks | Column pruning, `WHERE` and runtime filters, `LIMIT`, `OFFSET`, scalar `SELECT`, sort order |
| `register_rules` | Aggregates, Top-N, `UNNEST`, position joins, join counts, computed inputs, and deferred join probes |
| `register_rules_with_aggregates` | Disable aggregate pushdown, grouped Top-N, and left-join counts together when `false` |
| `register_rules_with_join_counts` | Disable only the logical left-join counts rule while keeping physical reductions |

See [DataFusion pushdown reference](../reference/datafusion-pushdown.md) for the exact rule names, eligibility checks, and off switches.

## Reading the plan

Run `EXPLAIN` on `orders.parquet` to inspect [`ScandalExec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs). When every condition is exact, `FilterExec` disappears and both `filters` and `limit` sit on `ScandalExec`:

```sql
EXPLAIN SELECT customer, amount
FROM scandal_parquet('orders.parquet')
WHERE status = 'refunded' AND amount > 20
LIMIT 3;
```

Plan excerpt with `target_partitions = 1`:

```text
ScandalExec: partitions=1, projection=[customer, amount], files=1, estimated_rows=..., filters=[($.status = "refunded"), ($.amount > 20i64)], limit=3
```

When DataFusion keeps an unsupported or inexact condition, `FilterExec` stays above `ScandalExec` and pulls `limit` off the scan. An inexact condition can still appear in `filters` for pruning while `FilterExec` rechecks it:

```sql
EXPLAIN SELECT customer
FROM scandal_parquet('orders.parquet')
WHERE amount > 20 AND md5(status) < '8'
LIMIT 3;
```

```text
FilterExec: md5(status@1) < 8, projection=[customer@0], fetch=3
  ScandalExec: partitions=1, projection=[customer, status], files=1, estimated_rows=..., filters=[($.amount > 20i64)]
```

| `ScandalExec` field | Meaning |
| --- | --- |
| `partitions` | Output streams sharing one scan |
| `projection` | Emitted columns |
| `files` | Planned object locations, including sidecars and after manifest pruning |
| `estimated_rows` | Row estimate, marked `Exact` or `Inexact` |
| `emit` | Pushed `project`, `aggregate`, `group_by`, or `unnest` |
| `filters` | Pushed `WHERE` conditions |
| `having` | Grouped count comparison supplied to ScanDAL for pruning |
| `top_n`, `keys`, `complete` | Top-N limit, key count, full order flag |
| `dynamic` | [Runtime filters](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") from above |
| `skip`, `limit` | Pushed `OFFSET` and `LIMIT` |

`LIMIT` caps `estimated_rows` rather than forcing it to equal the limit. On row Top-N, `complete=false` means only a leading prefix of `ORDER BY` keys was pushed. On grouped Top-N, `complete` is always `false`, even when every key matches. Whenever `complete=false`, ScanDAL keeps boundary ties for DataFusion to sort. Runtime join filters do not push onto computed `GROUP BY` keys.

For `HAVING count(*) > 1500`, DataFusion still merges partial counts and applies the final filter. ScanDAL can prune groups when one scan supplies every contribution, even across files and output partitions. The adapter accepts a single direct integer grouping column, `count(*)` as the only aggregate, and one comparison with a nonnegative integer literal. Coalescing and hash redistribution on columns can sit between the scan and the final aggregate. A union, an intervening limit, a residual or fallible input filter, or a runtime filter prevents this pushdown.

For `OFFSET`, an unfiltered scan within a known dense prefix prints `skip=s, limit=n` directly on `ScandalExec`. With exact filters or outside a dense prefix, `GlobalLimitExec` stays above the scan to discard leading rows and raises the scan `limit` by the offset ([Limits and offsets](../reference/datafusion-pushdown.md#limits-and-offsets)).

In `EXPLAIN ANALYZE`, look first at `files_opened`, `files_excluded`, `rows_considered`, `rows_delivered`, `reads`, `bytes_read`, `read_ns`, `pages_decoded`, `bytes_decoded`, `decode_ns`, `store_hits`, and the `zones_*` pruning counters. `pages_decoded` and `zones_*` disappear when zero, and detailed work counters appear only when `scandal-datafusion` is built with `--features counts`. See [Counters](../reference/host-api.md#counters) for exact definitions, including issued-read accounting for `bytes_read`, first-proof `zones_*` credit, and why `read_ns` and `decode_ns` sum overlapping work rather than wall time.

## When a query gets slower

Register the same input under another table name to compare join order and operators against DataFusion's built-in Parquet reader:

```rust
use datafusion::prelude::ParquetReadOptions;

ctx.register_parquet(
    "orders_builtin",
    "orders.parquet",
    ParquetReadOptions::default(),
)
.await?;
```

DataFusion's built-in reader does not expose ScanDAL's metric set, so compare ScanDAL's own counters across two ScanDAL runs after changing one setting or rule.

1. **Compare join order and operators in `EXPLAIN`.** If join order or build side differs, compare `estimated_rows` on `ScandalExec` ([Estimates](../internals/estimates.md)). On a hash join probe, `OnDemand` postpones opening a multi-partition probe until its first poll so the build side can publish its runtime filter ([Deferred join probes](../reference/datafusion-pushdown.md#deferred-join-probes)).
2. **Check which filters and rewrites reached `ScandalExec`.** A remaining `FilterExec` keeps its columns in `projection`, pulls `limit` off the scan, and blocks aggregate and Top-N pushdown. Check `emit`, `top_n`, and `dynamic` against [DataFusion pushdown reference](../reference/datafusion-pushdown.md).
3. **Compare `reads`, `bytes_read`, `pages_decoded`, and `rows_delivered` across two ScanDAL runs in `EXPLAIN ANALYZE`.** More `reads` or `bytes_read` points to lost pruning or extra I/O, so check `files_excluded`, `store_hits`, and `zones_*`, and inspect `dynamic=[...]` in `EXPLAIN` rather than relying on `zones_join`. Similar `bytes_read` with more `pages_decoded` or `decode_ns` points to work after reads, such as extra columns in `projection` or an unpushed `GROUP BY` or `UNNEST`.
4. **Disable rules to isolate a change.** Use `register_rules_with_join_counts(builder, false)` to omit only left-join counts while keeping physical reductions. Passing `false` to `register_rules_with_aggregates` omits aggregate pushdown, grouped Top-N, and left-join counts together, and `table.with_projection_pushdown(false)` omits computed projections, computed aggregate inputs, and `UNNEST` together. To isolate one physical rule such as `scandal_topn`, filter `physical_optimizers()`, build a new context, register the source again, and verify in `EXPLAIN`:

```rust
let base = register_rules(SessionStateBuilder::new().with_default_features()).build();
let rules = base
    .physical_optimizers()
    .iter()
    .filter(|rule| rule.name() != "scandal_topn")
    .cloned()
    .collect();
let state = SessionStateBuilder::new_from_existing(base)
    .with_physical_optimizer_rules(rules)
    .build();
let ctx = SessionContext::new_with_state(state);
register_table_functions(&ctx, Formats::new().file(Parquet))?;
```

## Registering tables and partitions

Open a [`ScandalTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/table.rs) with `open_in` to register a file, directory, glob, or object-store URL under a SQL name from Rust. Use `ScandalTable::open` for local paths without a session:

```rust
use std::sync::Arc;
use scandal_datafusion::ScandalTable;

let orders = ScandalTable::open_in(
    &ctx.state(),
    ["orders.parquet"],
    Formats::new().file(Parquet),
)
.await?;
ctx.register_table("orders", Arc::new(orders))?;
```

Use `CREATE EXTERNAL TABLE` when you need Hive partition columns, a file-path column via `'filename'`, or a `UInt64` row-address column via `'position'`. SQL table functions reject these options. For Hive partitioning, store files under `key=value` directories and omit the partition column from the Parquet files themselves:

```sql
CREATE EXTERNAL TABLE orders_by_day STORED AS SCANDAL_PARQUET
PARTITIONED BY (day DATE)
LOCATION 'orders_by_day/'
OPTIONS ('filename' 'path', 'position' 'row_pos');
```

Every file under `LOCATION` must contain a `day=` path segment. Hive partition columns and `'filename'` require a file listing and are rejected on table formats such as Iceberg, Delta Lake, and Lance.

Unversioned row addresses from `'position'` or `with_position` are valid only for the current open table. If you persist addresses in an external index, save `table.position_revision().await?` with them and check `table.at_revision(&rev).await?` before reusing them. SQL joins on the position column (`PositionGather`) fetch one address batch at a time and cannot push `LIMIT` into the probe side because missing or deleted rows shrink the output. Call `ScandalTable::take` when you know upcoming address batches ahead of time so the scan can reuse decoded [pages](../reference/glossary.md#page "A run of values in a column that is decoded together. The word is Parquet's, and we use it for every format.") ([Random access](../internals/positions.md)).

## Tables on object storage

Local paths and `file://` URLs open directly on disk. For any other URL, ScanDAL looks up the `object_store` registered on `SessionContext` for that URL's scheme and bucket or host, and fails if none is registered. See [What is supported](../support.md#table-formats) for metadata discovery and supported Iceberg, Delta Lake, and Lance features.

To query an Iceberg table on S3, add `object_store = { version = "0.14", features = ["aws"] }` and `scandal-iceberg` to `Cargo.toml`. Export `AWS_DEFAULT_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_ENDPOINT_URL_S3` for a custom endpoint, then register the store on `ctx`:

```rust
use datafusion::datasource::listing::ListingTableUrl;
use object_store::aws::AmazonS3Builder;
use scandal_iceberg::Iceberg;

let store = AmazonS3Builder::from_env()
    .with_bucket_name("warehouse")
    .build()?;
ctx.register_object_store(
    ListingTableUrl::parse("s3://warehouse/")?.get_url(),
    Arc::new(store),
);
register_table_functions(&ctx, Formats::new().file(Parquet).table(Iceberg))?;

ctx.sql(
    "SELECT customer, amount
     FROM scandal_iceberg('s3://warehouse/orders', 'snapshot_id', 42)
     WHERE status = 'refunded'
     LIMIT 5",
)
.await?
.show()
.await?;
```

Omit the selector to read the current snapshot. `CREATE EXTERNAL TABLE` takes the same selector names as string `OPTIONS`, such as `OPTIONS ('snapshot_id' '42')`. Pass at most one snapshot option.

| Format | Location | Required reader | Snapshot option |
| --- | --- | --- | --- |
| Iceberg | `s3://bucket/orders` or `.../metadata/*.metadata.json[.gz]` | Data and delete readers, such as `Parquet` | `'snapshot_id', <int>`, `'ref', '<name>'`, `'timestamp', <ms>` |
| Delta Lake | `s3://bucket/orders` | `Parquet` | `'version', <uint>`, `'timestamp', <ms>` |
| Lance | `s3://bucket/orders.lance` | `scandal_lance_file::Lance` | `'version', <uint>` |

## Settings

| DataFusion setting | Effect in ScanDAL |
| --- | --- |
| `datafusion.execution.target_partitions` | Partitions, directory-open concurrency, cache shards |
| `datafusion.execution.batch_size` | Target rows for scans, `take`, `PositionGather` |
| `RuntimeEnv` memory pool | Soft `"ScanDAL"` memory budget |
| `SessionContext::register_object_store` | Object stores for non-file URLs |

| ScanDAL option | Effect |
| --- | --- |
| `register_rules_with_aggregates` / `register_rules_with_join_counts` | Toggle aggregates, grouped Top-N, and left-join counts together, or join counts alone |
| `ScandalTable::open` / `open_in` / `open_table` | Open local, session, or named tables |
| `open_partitioned` / `PARTITIONED BY`, `'filename'` | Hive partitions and file-path column |
| `open*_with_store` / `open_table_with_session` | Share `Store` or custom `VortexSession` |
| `with_arrow_schema` | Set compatible output Arrow schema |
| `with_projection_pushdown` | Toggle scalar projection and `UNNEST` |
| `with_sort_order` / `WITH ORDER` | Assert per-file leading sort column |
| `with_position` / `'position'` | Add `UInt64` row-address column |

Arrow's `RecordBatchStream` exposes one schema per stream, with no per-batch encoding negotiation ([Staying encoded](../internals/encoded.md)). Call `with_arrow_schema` before `with_position` to request `Utf8` instead of `Utf8View` or dictionary columns. The schema must match the table's physical column names, types, and nullability.

**Threads and I/O.** All partitions of a `ScandalExec` share one scan. ScanDAL spawns no worker threads. Each partition steps the scan on the Tokio thread that polls it and yields periodically. Local files read from disk, and remote URLs read on Tokio tasks through `object_store`. Footers and manifests live in a shared `Store` cache ([Workers](../internals/workers.md), [I/O scheduling](../internals/io.md)). Dropping the last active stream aborts pending reads, and dropping every partition cancels the scan.

**Memory.** Scans, `ScandalTable::take`, and metadata reads on the same `MemoryPool` share one soft non-spillable `"ScanDAL"` reservation ([Memory](../internals/memory.md)). `MemoryLimit::Unknown` defaults to 1 GiB, while `MemoryLimit::Infinite` sets no finite cap. Taking a scan batch releases its queue reservation, while zero-copy views of paid reads and exported `take` backing keep their charge until dropped. An Arrow conversion that copies data releases its backing sooner. DataFusion 56's `MemoryPool` has no value-buffer allocator hook, so ScanDAL mirrors tracked usage in that reservation. Leave headroom in `RuntimeEnv` for active batches and downstream operators.

**Ordering.** `WITH ORDER` and `with_sort_order` apply to file listings only and assert the order within each file without checking it, so verify per-file order before setting them. On a multi-file listing, ScanDAL advertises order only when adjacent non-empty files have monotonic resident min/max bounds, such as `part-0` ending at `amount = 40` and `part-1` starting at `amount = 41`. ScanDAL never scans in reverse. See [Existing sort order](../reference/datafusion-pushdown.md#existing-sort-order) for when DataFusion drops `SortExec` and `SortPreservingMergeExec`.
