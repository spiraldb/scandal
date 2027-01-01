# ScanDAL in DataFusion

Add `datafusion = "56"`, `tokio` with `macros` and `rt-multi-thread` features, `scandal-datafusion`, and `scandal-parquet` to `Cargo.toml`. See [Quickstart](../quickstart.md) for the git dependencies and Rust toolchain.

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
        "COPY (
            SELECT DATE '2026-03-14' AS day, 'refunded' AS status, 'alice' AS customer, 42 AS amount
            UNION ALL SELECT DATE '2026-03-14', 'paid', 'bob', 80
            UNION ALL SELECT DATE '2026-03-14', 'refunded', 'carol', 19
        ) TO 'orders.parquet'",
    )
    .await?
    .collect()
    .await?;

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

This prints:

```text
+----------+--------+
| customer | amount |
+----------+--------+
| alice    | 42     |
| carol    | 19     |
+----------+--------+
```

To enable every bundled format, add `scandal-formats` to `Cargo.toml` and replace the [`register_table_functions`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/sources.rs) call:

```rust
register_table_functions(&ctx, scandal_formats::defaults())?;
```

Adding `scandal-formats` also requires `protoc`. [`scandal_formats::defaults()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-formats/src/lib.rs) builds a `Formats` bundle for Parquet, Vortex, Arrow IPC, DuckDB files, Delta Lake, Iceberg, Lance tables, and Lance files. `register_table_functions` installs both the `scandal_<name>` SQL functions and the matching `SCANDAL_<NAME>` external table factories.

## Reading the plan

Run `EXPLAIN` on the same table to inspect [`ScandalExec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs). When every condition is exact, `FilterExec` disappears and both `filters` and `limit` sit on `ScandalExec`:

```sql
EXPLAIN SELECT customer, amount
FROM scandal_parquet('orders.parquet')
WHERE status = 'refunded' AND amount > 20
LIMIT 3;
```

Plan excerpt for `orders.parquet` with `target_partitions = 1`:

```text
ScandalExec: partitions=1, projection=[customer, amount], files=1, estimated_rows=..., filters=[($.status = "refunded"), ($.amount > 20i64)], limit=3
```

When DataFusion keeps an unsupported or inexact condition, `FilterExec` stays above `ScandalExec` and pulls `limit` off the scan. An inexact condition can still appear in `filters` for pruning while `FilterExec` rechecks it.

```sql
EXPLAIN SELECT customer
FROM scandal_parquet('orders.parquet')
WHERE amount > 20 AND md5(status) < '8'
LIMIT 3;
```

Plan excerpt for `orders.parquet` with `target_partitions = 1`:

```text
LocalLimitExec: fetch=3
  FilterExec: md5(status@1) < 8, projection=[customer@0], fetch=3
    ScandalExec: partitions=1, projection=[customer, status], files=1, estimated_rows=..., filters=[($.amount > 20i64)]
```

Column projection, `WHERE` filters, `LIMIT`, `OFFSET`, scalar `SELECT`, and runtime filter subscription work without [`register_rules`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/lib.rs). Aggregates, `GROUP BY`, Top-N, `UNNEST`, position joins, left-join counts, and deferred multi-partition probes require `register_rules`. See [DataFusion pushdown reference](../reference/datafusion-pushdown.md) for the exact rewrite conditions.

| `ScandalExec` field | Meaning |
| --- | --- |
| `partitions` | Output streams sharing one scan |
| `projection` | Emitted columns |
| `files` | Files in listing or snapshot |
| `estimated_rows` | Row estimate (`Exact` or `Inexact`) |
| `emit` | Pushed `project`, `aggregate`, `group_by`, or `unnest` |
| `filters` | Pushed `WHERE` conditions |
| `top_n`, `keys`, `complete` | Top-N limit, key count, full order flag |
| `dynamic` | [Runtime filters](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") from above |
| `skip`, `limit` | Pushed `OFFSET` and `LIMIT` |

`LIMIT` caps `estimated_rows` rather than forcing it to equal the limit.

On row Top-N, `complete=false` means only a leading prefix of the `ORDER BY` keys was pushed. On grouped Top-N, `complete` is always `false`, even when every key matches. Whenever `complete=false`, ScanDAL keeps boundary ties for DataFusion to sort.

Runtime join filters do not push onto computed `GROUP BY` keys.

Direct `skip` inside the scan requires no filters, no row-address restriction, and a prefix known to have no gaps or deletes. With exact filters, ScanDAL counts surviving rows in `GlobalLimitExec` above the scan and raises the scan `limit` by the offset. With `target_partitions > 1`, DataFusion's `ExecutionPlan::with_fetch` applies per partition, so a local `LIMIT` cannot tighten the scan's global `limit`.

Run `EXPLAIN ANALYZE` and check these `ScandalExec` counters first:

| Counter | Measures |
| --- | --- |
| `files_opened`, `files_excluded` | Files admitted vs ruled out |
| `rows_considered`, `rows_delivered` | Root rows admitted vs rows returned |
| `reads`, `bytes_read`, `read_ns` | Read calls, bytes fetched, summed read time (ns) |
| `pages_decoded`, `bytes_decoded`, `decode_ns` | [Pages](../reference/glossary.md#page "A run of values in a column that is decoded together. The word is Parquet's, and we use it for every format.") decoded, decoded bytes, summed decode time (ns) |
| `store_hits` | Shared metadata cache hits |
| `zones_stats`, `zones_index`, `zones_dict`, `zones_bloom`, `zones_join`, `zones_top` | Ranges pruned by each proof |

`files_opened` counts files admitted to planning, including footers already in cache. A higher count alone does not prove extra I/O. `files_excluded` counts files ruled out before planning or by resident footer statistics.

`rows_considered` counts root rows in admitted files before filter tests, excluding directory padding. `rows_delivered` includes partial aggregate rows.

`read_ns` sums elapsed time across concurrent reads. `decode_ns` sums decoder time across workers.

`pages_decoded` and the `zones_*` counters disappear when zero. When several proofs reject the same zone, only the first proof gets credit. A missing `zones_join` counter therefore does not prove that the join filter failed to reach the scan.

## When a query gets slower

Compare join order and operators against DataFusion's built-in Parquet reader by registering the same input under another table name:

```rust
use datafusion::prelude::ParquetReadOptions;

ctx.register_parquet(
    "orders_builtin",
    "orders.parquet",
    ParquetReadOptions::default(),
)
.await?;
```

Compare ScanDAL's own counters across two ScanDAL runs on the same input after changing one setting or rule. DataFusion's built-in reader does not expose ScanDAL's metric set.

1. **Compare join order and operators against the built-in reader in `EXPLAIN`.** If join order or build side differs, compare `estimated_rows` on `ScandalExec` ([Estimates](../internals/estimates.md)). Look for `OnDemand` only on a hash join probe that has a multi-partition `CoalescePartitionsExec` or `SortPreservingMergeExec` above a `ScandalExec` subscribed to that same join. Its absence on other plans diagnoses nothing.
2. **Check which filters and rewrites reached `ScandalExec`.** A remaining `FilterExec` keeps its columns in `projection`, pulls `limit` off the scan, and blocks aggregate and Top-N pushdown. Check `emit`, `top_n`, and `dynamic` against [DataFusion pushdown reference](../reference/datafusion-pushdown.md).
3. **Compare `reads`, `bytes_read`, `pages_decoded`, and `rows_delivered` across two ScanDAL runs in `EXPLAIN ANALYZE`.**
   - More `reads` or `bytes_read` points to lost pruning or extra I/O. Check `files_excluded`, `store_hits`, and `zones_*`. On a hash join, check `dynamic=[...]` in `EXPLAIN` instead of relying on `zones_join`.
   - Similar `bytes_read` with more `pages_decoded` or `decode_ns` points to work after reads, such as extra columns in `projection` or an unpushed `GROUP BY` or `UNNEST`.
4. **Disable one rule to test a suspicion.** Use `register_rules_with_aggregates(builder, false)`, `register_rules_with_join_counts(builder, false)`, or `table.with_projection_pushdown(false)`. To disable a single physical rule such as `scandal_topn`, filter `physical_optimizers()`, build a new context, and register the source again. Run `EXPLAIN` on the new context to verify that `top_n` disappeared:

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

ctx.sql(
    "EXPLAIN SELECT customer, amount
     FROM scandal_parquet('orders.parquet')
     ORDER BY amount DESC
     LIMIT 2",
)
.await?
.show()
.await?;
```

## Registering tables and partitions

To register a file, directory, glob, or object-store URL under a SQL name from Rust, open a [`ScandalTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/table.rs) with `open_in`. Use `ScandalTable::open` for local paths without a session:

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
ctx.sql("SELECT customer, amount FROM orders WHERE status = 'refunded'")
    .await?
    .show()
    .await?;
```

As an alternative, use `CREATE EXTERNAL TABLE` when you need Hive partition columns, a file-path column via `'filename'`, or a `UInt64` row-address column via `'position'`. SQL table functions reject these options.

For Hive partitioning, store files under `key=value` directories and omit the partition column from the Parquet files themselves, such as `orders_by_day/day=2026-03-14/part.parquet`:

```sql
CREATE EXTERNAL TABLE orders_by_day STORED AS SCANDAL_PARQUET
PARTITIONED BY (day DATE)
LOCATION 'orders_by_day/'
OPTIONS ('filename' 'path', 'position' 'row_pos');
```

Every file under `LOCATION` must contain a `day=` path segment. Hive partition columns and `'filename'` require a file listing and are rejected on table formats such as Iceberg, Delta Lake, and Lance.

Unversioned row addresses from `'position'` or `with_position` are valid only for the current open table. If you persist addresses in an external index, save `table.position_revision().await?` with them and check `table.at_revision(&rev).await?` before reusing them.

SQL joins on the position column (`PositionGather`) fetch one address batch at a time. They cannot push `LIMIT` into the probe side because missing or deleted rows shrink the output. Call `ScandalTable::take` when you know upcoming address batches in advance so the scan can reuse decoded pages ([Random access](../internals/positions.md)).

## Tables on object storage

Local paths and `file://` URLs open directly on disk. For any other URL, ScanDAL looks up the `object_store` registered on `SessionContext` for that URL's scheme and bucket or host, and fails if none is registered.

See [What is supported](../support.md) for the Iceberg, Delta Lake, and Lance features ScanDAL reads.

To query an existing Iceberg table on S3:

- Add `object_store = { version = "0.14", features = ["aws"] }` and `scandal-iceberg` to `Cargo.toml`.
- Export `AWS_DEFAULT_REGION`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY`. Export `AWS_ENDPOINT_URL_S3` as well for a custom endpoint.
- Replace `"warehouse"`, `"s3://warehouse/orders"`, and snapshot `42` with your bucket, table path, and snapshot ID.

```rust
use std::sync::Arc;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use object_store::aws::AmazonS3Builder;
use scandal_datafusion::{Formats, register_rules, register_table_functions};
use scandal_iceberg::Iceberg;
use scandal_parquet::Parquet;

#[tokio::main]
async fn main() -> datafusion::common::Result<()> {
    let state = register_rules(SessionStateBuilder::new().with_default_features()).build();
    let ctx = SessionContext::new_with_state(state);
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
    Ok(())
}
```

Omit the selector to read the current snapshot. Pass `'ref', 'main'` or `'timestamp', 1741910400000` (ms) for another selector. `CREATE EXTERNAL TABLE` takes the same selector names as string `OPTIONS` (for example `OPTIONS ('snapshot_id' '42')`).

Table formats accept local paths or registered object-store URLs:

| Format | Location | Required reader | Snapshot option |
| --- | --- | --- | --- |
| Iceberg | `s3://bucket/orders/metadata/00005-<uuid>.metadata.json[.gz]` | Data and delete readers (e.g. `Parquet`) | `'snapshot_id', <int>`, `'ref', '<name>'`, `'timestamp', <ms>` |
| Iceberg | `s3://bucket/orders` | Same | Same |
| Delta Lake | `s3://bucket/orders` | `Parquet` | `'version', <uint>`, `'timestamp', <ms>` |
| Lance | `s3://bucket/orders.lance` | `scandal_lance_file::Lance` | `'version', <uint>` |

Pass at most one snapshot option. Without one, Lance selects the highest parsed manifest version rather than the largest filename.

## Settings

| DataFusion setting | Effect in ScanDAL |
| --- | --- |
| `datafusion.execution.target_partitions` | Partitions, directory-open concurrency, cache shards |
| `datafusion.execution.batch_size` | Target rows for scans, `take`, `PositionGather` |
| `RuntimeEnv` memory pool | Soft `"ScanDAL"` memory budget |
| `SessionContext::register_object_store` | Object stores for non-file URLs |

| ScanDAL option | Effect |
| --- | --- |
| `register_rules_with_aggregates` / `register_rules_with_join_counts` | Toggle aggregate or left-join count rules |
| `ScandalTable::open` / `open_in` / `open_table` | Open local, session, or named tables |
| `open_partitioned` / `PARTITIONED BY`, `'filename'` | Hive partitions and file-path column |
| `open*_with_store` / `open_table_with_session` | Share `Store` or custom `VortexSession` |
| `with_arrow_schema` | Set compatible output Arrow schema |
| `with_projection_pushdown` | Toggle scalar projection and `UNNEST` |
| `with_sort_order` / `WITH ORDER` | Assert per-file leading sort column |
| `with_position` / `'position'` | Add `UInt64` row-address column |

Arrow's `RecordBatchStream` exposes one schema per stream, with no per-batch encoding negotiation ([Staying encoded](../internals/encoded.md)). Call `with_arrow_schema` before `with_position` to request `Utf8` instead of `Utf8View` or dictionary columns. The schema must match the table's physical column names, types, and nullability.

**Threads and I/O.** All partitions of a `ScandalExec` share one scan. ScanDAL spawns no worker threads. Each partition steps the scan on the Tokio thread that polls it and yields periodically. Local files read from disk, and remote URLs read on Tokio tasks through `object_store`. Footers and manifests live in a shared `Store` cache ([Workers](../internals/workers.md), [I/O scheduling](../internals/io.md)). Dropping the last active stream aborts pending reads. Dropping every partition cancels the scan.

**Memory.** Scans, `ScandalTable::take`, and metadata reads on the same `MemoryPool` share one soft non-spillable `"ScanDAL"` reservation ([Memory](../internals/memory.md)). `MemoryLimit::Unknown` defaults to 1 GiB, while `MemoryLimit::Infinite` sets no finite cap. A scan can briefly exceed its budget to finish its oldest active work. Exported Arrow buffers leave the counter. DataFusion 56's `MemoryPool` has no value-buffer allocator hook, so ScanDAL mirrors tracked usage in that reservation. Leave headroom in `RuntimeEnv` for active batches and downstream operators.

**Ordering.** ScanDAL advertises per-partition order from loaded metadata, `with_sort_order`, or `WITH ORDER` when adjacent file bounds are known and agree. A matching order removes `SortExec` across any number of partitions, leaving `SortPreservingMergeExec` when `target_partitions > 1`. With a single partition, DataFusion removes the merge as well. `WITH ORDER` and `with_sort_order` apply to file listings only. They assert the order within each file without checking it, so verify file order before setting them. ScanDAL does not scan in reverse.
