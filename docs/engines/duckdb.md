# ScanDAL in DuckDB

`scandal-duckdb` is a Rust `rlib` crate that embeds a prebuilt DuckDB v2.0 library by default. There is no loadable extension to `INSTALL` in the DuckDB CLI. See [Quickstart](../quickstart.md) for the minimal build command and [Contributing](../reference/contributing.md) for full workspace prerequisites.

Call [`initialize`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/src/lib.rs) on a `Database` to register the bundled `scandal_*` table functions, optimizer rules, and merge aggregates. The program below writes a four-file `orders/*.parquet` directory with one day per file so later examples can demonstrate file pruning and multi-file lookups:

```rust
use std::error::Error;
use std::fs;
use scandal_duckdb::Database;

fn main() -> Result<(), Box<dyn Error>> {
    fs::create_dir_all("orders")?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;

    for (file, day, amount) in [
        ("d1", "2026-03-11", 30),
        ("d2", "2026-03-12", 55),
        ("d3", "2026-03-13", 12),
        ("d4", "2026-03-14", 42),
    ] {
        conn.query(&format!(
            "COPY (
                SELECT DATE '{day}' AS day, 'refunded' AS status, 'alice' AS customer, {amount} AS amount
                UNION ALL SELECT DATE '{day}', 'paid', 'bob', 80
                UNION ALL SELECT DATE '{day}', 'refunded', 'carol', 19
            ) TO 'orders/{file}.parquet' (FORMAT parquet)"
        ))?;
    }
    Ok(())
}
```

Use `scandal_vortex('events.vortex')` for Vortex files. Pass a glob such as `'orders/*.parquet'` or a `VARCHAR[]` path list to scan multiple files.

## Reading the plan

`conn.query` returns a `QueryResult` whose chunks you iterate to read `EXPLAIN` output. Print the second column of the `physical_plan` row:

```rust
use scandal_duckdb::ExtractedValue;

let result = conn.query(
    "EXPLAIN
     SELECT count(*), max(amount)
     FROM scandal_parquet('orders/*.parquet')
     WHERE day = DATE '2026-03-14' AND status = 'refunded'",
)?;
for chunk in result {
    let len = chunk.len();
    for row in 0..len {
        let key = chunk.get_vector(0).get_value(row, len).map(|v| v.extract());
        let val = chunk.get_vector(1).get_value(row, len).map(|v| v.extract());
        if let (Some(ExtractedValue::Varchar(k)), Some(ExtractedValue::Varchar(plan))) = (key, val)
            && k.as_str() == "physical_plan"
        {
            println!("{}", plan.as_str());
        }
    }
}
```

For `EXPLAIN ANALYZE`, print the second column of the first returned row.

When both the filter and an ungrouped aggregate push down on `orders/*.parquet`, `FILTER` and `UNGROUPED_AGGREGATE` disappear:

```text
SCANDAL_PARQUET
  Filters:      ($.day = 2026-03-14)
                ($.status = "refunded")
  Aggregations: count(*)
                max(amount)
  Function:     scandal_parquet
  files:        4
```

A volatile filter such as `random() < 0.1` stays in `FILTER`, which also keeps `LIMIT` above the scan. DuckDB can print `STREAMING_LIMIT` instead of `LIMIT`:

```sql
EXPLAIN
SELECT customer, amount
FROM scandal_parquet('orders/*.parquet')
WHERE status = 'refunded' AND random() < 0.1
LIMIT 100;
```

```text
LIMIT
  100
  FILTER
    (random() < 0.1)
    SCANDAL_PARQUET
      Projections: customer, amount
      Filters:     ($.status = "refunded")
      Function:    scandal_parquet
      files:       4
```

A scan preserves insertion order when DuckDB requires it, such as under `LIMIT` without `ORDER BY`. It drops order under aggregates or Top-N.

| Plan label | Meaning |
| --- | --- |
| `Filters` | Pushed filter conditions ([Filters](../reference/duckdb-pushdown.md#filters), [Runtime filters](../reference/duckdb-pushdown.md#runtime-filters)) |
| `Aggregations` | Pushed ungrouped aggregates ([Ungrouped aggregates](../reference/duckdb-pushdown.md#ungrouped-aggregates)) |
| `Grouped Keys`, `Grouped Measures` | Partial groups and measures ([Grouped aggregates](../reference/duckdb-pushdown.md#grouped-aggregates), [Distinct](../reference/duckdb-pushdown.md#distinct)) |
| `Unnest`, `Unnest Element Filters`, `Unnest Post Filters` | List expansion and filters ([UNNEST](../reference/duckdb-pushdown.md#unnest)) |
| `Top N` | `limit + offset, N keys` ([Top-N](../reference/duckdb-pushdown.md#top-n)) |
| `Scan Limit` | Proposed row cap ([Limits](../reference/duckdb-pushdown.md#limits)) |
| `SELECT projections` | Pushed `SELECT` expressions ([Projections](../reference/duckdb-pushdown.md#projections)) |
| `files` | Bound path count |
| `SCANDAL_TAKE` | Looks up rows by position ([Joins on row position](../reference/duckdb-pushdown.md#joins-on-row-position)) |

`files` counts paths bound by the table function, so a table root such as `scandal_iceberg` prints `1` even when its snapshot references many data files. `SELECT DISTINCT` prints `Grouped Keys` without `Grouped Measures`. See [DuckDB pushdown reference](../reference/duckdb-pushdown.md) for rewrite eligibility, scalar fallbacks, and spatial pushdown.

`EXPLAIN ANALYZE` attaches ScanDAL counters to `SCANDAL_*` nodes. They are omitted when file metadata answers the query without scanning, such as an unfiltered `count(*)`. On the four-file `orders/*.parquet` aggregate query above, the operator box includes counters like these:

```text
SCANDAL_PARQUET
  files_opened: 4    # all four files inspected, with d1 and d4 cached from bind
  files_excluded: 3  # d1-d3 ruled out by day statistics
  zones_stats: 3     # three row-group zones pruned by stats
  rows_delivered: 1  # one merged aggregate result row
```

Look first at `files_opened`, `files_excluded`, `bytes_read`, `pages_decoded`, `rows_delivered`, and the `zones_*` pruning counters. See [Counters](../reference/host-api.md#counters) for exact definitions, including issued-read accounting for `bytes_read`, first-proof `zones_*` credit, and why `read_ns` and `decode_ns` sum overlapping work rather than wall time.

## When a query gets slower

ScanDAL reports its own row and distinct-key estimates ([Estimates](../internals/estimates.md)), omitting min/max bounds for `HUGEINT` columns and for floats that may contain `NaN`. ScanDAL prunes files at execution rather than optimizer time and cannot advertise sorted output, so DuckDB still plans a sort.

Because DuckDB receives different estimates, it can pick another join order. A different join order alone does not prove a slowdown. Measure both plans and keep the faster one.

1. Compare total time, join order, and outer operators between `read_parquet` and `scandal_parquet` with `EXPLAIN ANALYZE` on the slow query. For a join-order check, run both readers in the same join:

```sql
CREATE TEMP TABLE customers AS
SELECT 'alice' AS customer, 'EU' AS region
UNION ALL SELECT 'carol', 'US';

EXPLAIN ANALYZE
SELECT c.region, sum(o.amount)
FROM read_parquet('orders/*.parquet') o
JOIN customers c ON o.customer = c.customer
GROUP BY c.region;

EXPLAIN ANALYZE
SELECT c.region, sum(o.amount)
FROM scandal_parquet('orders/*.parquet') o
JOIN customers c ON o.customer = c.customer
GROUP BY c.region;
```

Only `SCANDAL_*` operators publish ScanDAL counters.

2. If the outer plans agree, check `Filters` on `SCANDAL_PARQUET`. Any condition left in `FILTER` above the scan also blocks `Scan Limit` and `Top N`. A condition labeled `scandal.duckdb.scalar` still runs inside the scan via DuckDB's expression executor rather than staying in `FILTER` ([Scalar functions](../reference/duckdb-pushdown.md#scalar-functions)).
3. To test whether aggregate, `DISTINCT`, or grouped Top-N pushdown hurts a high-cardinality query, switch it off, re-run `EXPLAIN ANALYZE` on `scandal_parquet`, and restore `true`:

```sql
SET scandal_aggregate_pushdown = false;
EXPLAIN ANALYZE
SELECT status, count(*), sum(amount)
FROM scandal_parquet('orders/*.parquet')
GROUP BY status;
SET scandal_aggregate_pushdown = true;
```

Compare ScanDAL counters across runs:

- Higher `bytes_read` or `files_opened` with low `zones_*` points to lost pruning, missing Parquet page indexes, or early reads before filtering ([Cost and scheduling](../internals/cost.md)).
- Similar `bytes_read` with higher `pages_decoded`, `bytes_decoded`, or `decode_ns` points to post-I/O CPU work, such as decoding non-filter columns early or high-cardinality grouping.
- A high `rows_delivered` count relative to final rows is still normal under grouped pushdown, because ScanDAL emits partial states per batch and can bypass local aggregation on high-cardinality groups ([Aggregates](../internals/aggregates.md)). Check `Grouped Keys` and `Grouped Measures` in `EXPLAIN` first.

## Settings

`scandal_aggregate_pushdown` is the only ScanDAL SQL toggle.

| Setting | Default | Effect |
| --- | --- | --- |
| `SET scandal_aggregate_pushdown = true\|false` | `true` | Push aggregates, `DISTINCT`, and grouped Top-N |
| `SET threads = N` | DuckDB default | Pipeline worker threads |
| `SET async_threads = N` | DuckDB default | Remote reader threads (`0` uses pipeline threads) |
| `SET memory_limit = '...'` | DuckDB default | Soft scan cap and metadata store size |
| `VORTEX_DUCKDB_ALLOCATOR` (env) | Unset | `0` at startup disables DuckDB allocator and idle pool |

When `async_threads` is positive, waiting remote tasks yield to DuckDB's scheduler instead of blocking pipeline threads ([Workers](../internals/workers.md)).

**Reads.** ScanDAL reads through DuckDB's filesystem, honoring `httpfs`, secrets, and virtual filesystems. Uncompressed local files share handles across workers and fail validation if modified after open. Remote reads use DuckDB's external file cache and pass ScanDAL's merged byte ranges unless DuckDB overrides sizing ([I/O](../internals/io.md)). Interrupting a query cancels the scan and drains queued reads.

**Memory and caches.** ScanDAL treats `memory_limit` as a soft cap that throttles speculative reads without blocking active work ([Memory](../internals/memory.md)). Working memory, the idle buffer pool, and the conversion cache appear under `EXTENSION` in `duckdb_memory()`.

| Budget | Size | Scope |
| --- | --- | --- |
| Idle buffer pool | 32 MiB | Per database |
| Conversion cache | 64 MiB | Per scan |
| Metadata store | From `memory_limit` | Per connection |

The connection metadata store caches parsed footers, page indexes, and dictionaries for unchanged files with stable version tags, sized from `memory_limit` on first use ([Caching](../internals/caching.md)).

## Sources and position lookups

| Function | Input | Named parameters |
| --- | --- | --- |
| `scandal_parquet(path)` | path, glob, `VARCHAR[]` | multi-file, `position`, `revision` |
| `scandal_vortex(path)` | path, glob, `VARCHAR[]` | multi-file, `position`, `revision` |
| `scandal_arrow(path)` | path, glob, `VARCHAR[]` | multi-file, `position`, `revision` |
| `scandal_lance_file(path)` | path, glob, `VARCHAR[]` | multi-file, `position`, `revision` |
| `scandal_duckdb(path, table)` | path, glob, `VARCHAR[]`, table | multi-file, `position`, `revision` |
| `scandal_iceberg(path)` | single path | `position`, `revision`, and at most one of `snapshot_id`, `ref`, `timestamp` (epoch ms) |
| `scandal_delta(path)` | single path | `position`, `revision`, and at most one of `version`, `timestamp` (epoch ms) |
| `scandal_lance(path)` | single path | `position`, `revision`, and optional `version` |
| `scandal_revision_<name>` | same as `scandal_<name>` | format options only |
| `scandal_take_<name>` | source, relation | `position`, `revision`, format options |

Omitting a table snapshot selector reads the current or latest snapshot, as does `ref = 'main'` on an Iceberg table with a current snapshot. Table functions reject globs, path lists, and multi-file options.

`scandal_duckdb` rejects `.duckdb` files with non-empty `.wal`, `.wal.checkpoint`, or `.wal.recovery` sidecars. Run `CHECKPOINT` before scanning them. To register custom formats in Rust, depend on `scandal-duckdb-adapter` and call [`DatabaseRef::register_formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/registration.rs) ([Add a file format](../extend/file-format.md), [Add a table format](../extend/table-format.md)). The adapter installs the optimizer rules and merge aggregates once per database, including for custom formats.

File readers accept these multi-file options:

| Option | Effect |
| --- | --- |
| `filename` | Add path column (`true` or name) |
| `hive_partitioning` | Parse `key=value` path segments |
| `allow_empty` | Allow an empty glob |
| `union_by_name` | Align columns by name across every file opened at bind |

With `allow_empty = true`, an empty glob returns zero rows with one `BOOLEAN` column named `empty`, so a query naming other columns still fails at bind.

`position = 'col'` adds a virtual `UBIGINT` row-address column ([Random access](../internals/positions.md)). Requesting `position` pins the complete unpruned listing and can inspect every file before lookup. `revision` verifies at bind that the snapshot matches a token from `scandal_revision_<name>`, which returns one `VARCHAR` column named `revision` and accepts neither `position` nor `revision`. A scan rejects `revision` unless `position` is also set.

`scandal_take_<name>` requires `position` naming a `UBIGINT` column in its input relation. Local files mint a revision token only on Unix once both modification and status-change times are at least one second old ([Metadata cache](../internals/caching.md#file-versions-and-validity)). Running `scandal_revision_parquet` immediately after writing the setup files, or on other platforms, fails with `no stable position revision`. Preserve the same source file order when reusing addresses or a `revision` token:

```sql
SELECT revision
FROM scandal_revision_parquet(['orders/d1.parquet', 'orders/d2.parquet']);

SELECT customer, amount
FROM scandal_take_parquet(
    ['orders/d1.parquet', 'orders/d2.parquet'],
    (SELECT 0::UBIGINT AS pos),
    position = 'pos',
    revision = '<token>'
);
```

`scandal_take_*` overlaps remote reads when `async_threads > 0`, but waiting workers block instead of yielding. Keep key streams small, or use a filtered scan when most rows match.

## Tables on object storage

Pass a storage location directly to `scandal_iceberg`, `scandal_delta`, or `scandal_lance`. ScanDAL has no catalog client. See [What is supported](../support.md) for accepted table locations, metadata discovery, versions, deletes, and encryption.

Remote files must expose a stable version tag such as an ETag, or opening fails. Load `httpfs` and create a secret before querying remote storage:

```sql
INSTALL httpfs;
LOAD httpfs;

CREATE SECRET (
    TYPE s3,
    KEY_ID 'AKIA...',
    SECRET '...',
    REGION 'us-east-1'
);

SELECT customer, amount
FROM scandal_iceberg('s3://bucket/warehouse/orders', ref = 'main')
WHERE day = DATE '2026-03-14' AND status = 'refunded';
```
