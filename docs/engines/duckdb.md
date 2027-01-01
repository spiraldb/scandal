# ScanDAL in DuckDB

`scandal-duckdb` is a Rust `rlib` crate that embeds DuckDB v2.0, downloaded prebuilt by default. There is no loadable extension to `INSTALL` in the DuckDB CLI. Building requires Rust 1.95+, a C++20 compiler, `libclang`, and `protoc`. See [Quickstart](../quickstart.md) for the build command and manifest path.

Call [`initialize`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/src/lib.rs) on a `Database` to register the bundled `scandal_*` table functions, optimizer rules, and merge aggregates. The program below queries `orders.parquet` from [Quickstart](../quickstart.md):

```rust
use std::error::Error;
use scandal_duckdb::Database;

fn main() -> Result<(), Box<dyn Error>> {
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;

    conn.query(
        "COPY (
            SELECT customer, amount
            FROM scandal_parquet('orders.parquet')
            WHERE status = 'refunded'
            ORDER BY customer
        ) TO '/dev/stdout' (FORMAT csv, HEADER)",
    )?;
    Ok(())
}
```

Output:

```text
customer,amount
alice,42
carol,19
```

To query multiple files, pass a glob such as `'orders/*.parquet'` or a `VARCHAR[]` list of paths.

## Reading the plan

`conn.query` returns a `QueryResult` whose chunks you iterate to read `EXPLAIN` output. Print the second column of the `physical_plan` row:

```rust
use scandal_duckdb::ExtractedValue;

let result = conn.query(
    "EXPLAIN
     SELECT count(*), max(amount)
     FROM scandal_parquet('orders.parquet')
     WHERE status = 'refunded'",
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

The abbreviated plans below use a four-file `orders/*.parquet` dataset with multiple dates. When both the filter and an ungrouped aggregate push down, `FILTER` and `UNGROUPED_AGGREGATE` disappear:

```sql
EXPLAIN
SELECT count(*), max(amount)
FROM scandal_parquet('orders/*.parquet')
WHERE day = DATE '2026-03-14' AND status = 'refunded';
```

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
| `Scan Limit` | Requested row cap ([Limits](../reference/duckdb-pushdown.md#limits)) |
| `SELECT projections` | Pushed `SELECT` expressions ([Projections](../reference/duckdb-pushdown.md#projections)) |
| `files` | Bound path count |
| `SCANDAL_TAKE` | Looks up rows by position ([Joins on row position](../reference/duckdb-pushdown.md#joins-on-row-position)) |

`files` counts the paths bound by the table function. A table root such as `scandal_iceberg` counts as `1` even when its snapshot references many data files. `SELECT DISTINCT` prints `Grouped Keys` without `Grouped Measures`. See [DuckDB pushdown reference](../reference/duckdb-pushdown.md) for full rewrite conditions, scalar fallbacks, and spatial pushdown.

`EXPLAIN ANALYZE` attaches scan counters to `SCANDAL_*` nodes. They are omitted when file metadata answers the query without scanning, such as an unfiltered `count(*)`:

- `files_opened`: data files admitted to planning, including files whose footers were already cached. This differs from `files` in plain `EXPLAIN`.
- `files_excluded`: files ruled out before planning or by cached footer statistics.
- `rows_considered`: rows in admitted files before filter tests.
- `rows_delivered`: rows handed to DuckDB, including partial aggregate rows.
- `reads`, `bytes_read`, `read_ns`: I/O count, bytes fetched, and read time.
- `pages_decoded`, `bytes_decoded`, `values_tested`, `decode_ns`: [page](../reference/glossary.md#page "A run of values in a column that is decoded together. The word is Parquet's, and we use it for every format.") decoding and filter evaluation.
- `store_hits`: connection metadata cache hits.

`read_ns` and `decode_ns` sum elapsed intervals across concurrent reads or workers. Do not read them as query wall time. `pages_decoded`, `values_tested`, and `zones_*` are omitted when zero.

Ranges rejected by [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") or cutoffs appear under `zones_*` ([The evidence lattice](../internals/evidence.md)). When several conditions reject the same range, only the first proof gets credit.

| Counter | Pruned by |
| --- | --- |
| `zones_stats` | File or row-group statistics |
| `zones_index` | Page indexes |
| `zones_bloom` | Bloom filters |
| `zones_dict` | Dictionaries |
| `zones_join` | Join [runtime filters](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") |
| `zones_top` | Top-N cutoffs |

## When a query gets slower

ScanDAL reports its own row and distinct-key estimates ([Estimates](../internals/estimates.md)). It omits min/max bounds for `HUGEINT` columns and for floats that may contain `NaN`. ScanDAL prunes files at execution rather than optimizer time. It cannot advertise sorted output, so DuckDB still plans a sort.

Because DuckDB receives different estimates, it can pick another join order. A different join order alone does not prove a slowdown. Measure both plans and keep the faster one. Adding `LIMIT` to an `ORDER BY` lets Top-N skip files early, though it changes the query result.

Run `EXPLAIN ANALYZE` on the same query with `read_parquet` and `scandal_parquet`:

```sql
EXPLAIN ANALYZE
SELECT status, count(*), sum(amount)
FROM read_parquet('orders/*.parquet')
GROUP BY status;

EXPLAIN ANALYZE
SELECT status, count(*), sum(amount)
FROM scandal_parquet('orders/*.parquet')
GROUP BY status;
```

1. Compare total time, join order, and operators above the scan between `read_parquet` and `scandal_parquet`. Only `SCANDAL_*` operators publish `files_opened`, `bytes_read`, `pages_decoded`, and `rows_delivered`.
2. If the outer plans agree, check `Filters` on `SCANDAL_PARQUET`. Any condition left in `FILTER` above the scan also blocks `Scan Limit` and `Top N`. A condition shown as `scandal.duckdb.scalar` runs through DuckDB's executor inside the scan. It cannot use min/max statistics. Only a strict expression lets ScanDAL skip all-null ranges. A function that supplies a default for `NULL` does not skip them.
3. To test whether aggregate, `DISTINCT`, or grouped Top-N pushdown hurts a high-cardinality query, switch it off, re-run `EXPLAIN ANALYZE` on `scandal_parquet`, and restore `true` afterwards:

```sql
SET scandal_aggregate_pushdown = false;
EXPLAIN ANALYZE
SELECT status, count(*), sum(amount)
FROM scandal_parquet('orders/*.parquet')
GROUP BY status;
SET scandal_aggregate_pushdown = true;
```

Compare the ScanDAL counters across the two runs:

- Higher `bytes_read` or `files_opened` with low `zones_*` points to lost pruning, missing Parquet page indexes, or columns read before filtering ([Cost and scheduling](../internals/cost.md)).
- Similar `bytes_read` with higher `pages_decoded`, `bytes_decoded`, or `decode_ns` points to CPU work after I/O, such as decoding non-filter columns early or pre-aggregating high-cardinality groups.
- A high `rows_delivered` count relative to final rows can still happen when grouped pushdown works, because ScanDAL emits partial aggregates per batch. Check `Grouped Keys` and `Grouped Measures` in `EXPLAIN` first. If they are absent, an aggregate, `DISTINCT`, or `LIMIT` stayed in DuckDB.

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

**Reads.** ScanDAL reads through DuckDB's filesystem, honoring `httpfs`, secrets, and virtual filesystems. Uncompressed local files share handles across workers. They fail validation if modified after open. DuckDB controls external file cache opt-out and request sizing. Remote reads use DuckDB's external file cache and pass ScanDAL's merged byte ranges unless DuckDB overrides sizing ([I/O](../internals/io.md)). Interrupting a query cancels the scan and drains queued reads.

**Memory and caches.** ScanDAL treats `memory_limit` as a soft cap that throttles speculative reads without blocking active work ([Memory](../internals/memory.md)). Working memory, the idle buffer pool, and the conversion cache appear under `EXTENSION` in `duckdb_memory()`.

| Budget | Size | Scope |
| --- | --- | --- |
| Idle buffer pool | 32 MiB | Per database |
| Conversion cache | 64 MiB | Per scan |
| Metadata store | From `memory_limit` | Per connection |

The connection metadata store caches parsed footers, page indexes, and dictionaries for unchanged files with stable version tags ([Caching](../internals/caching.md)). It takes its size from `memory_limit` on first use.

## Sources and position lookups

| Function | Input | Named parameters |
| --- | --- | --- |
| `scandal_parquet(path)` | path, glob, `VARCHAR[]` | multi-file, `position`, `revision` |
| `scandal_vortex(path)` | path, glob, `VARCHAR[]` | multi-file, `position`, `revision` |
| `scandal_arrow(path)` | path, glob, `VARCHAR[]` | multi-file, `position`, `revision` |
| `scandal_lance_file(path)` | path, glob, `VARCHAR[]` | multi-file, `position`, `revision` |
| `scandal_duckdb(path, table)` | path, glob, `VARCHAR[]`, table | multi-file, `position`, `revision` |
| `scandal_iceberg(path)` | single path | `snapshot_id`, `ref`, `timestamp`, `position`, `revision` |
| `scandal_delta(path)` | single path | `version`, `timestamp`, `position`, `revision` |
| `scandal_lance(path)` | single path | `version`, `position`, `revision` |
| `scandal_revision_<name>` | same as `scandal_<name>` | format options only |
| `scandal_take_<name>` | source, relation | `position`, `revision`, format options |

`scandal_duckdb` rejects `.duckdb` files with non-empty `.wal`, `.wal.checkpoint`, or `.wal.recovery` sidecars. Run `CHECKPOINT` before scanning them. To register custom formats in Rust, depend on `scandal-duckdb-adapter` and call [`DatabaseRef::register_formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/registration.rs) ([Add a file format](../extend/file-format.md), [Add a table format](../extend/table-format.md)).

File readers accept these multi-file options:

| Option | Effect |
| --- | --- |
| `filename` | Add path column (`true` or name) |
| `hive_partitioning` | Parse `key=value` path segments |
| `allow_empty` | Allow an empty glob |
| `union_by_name` | Align columns by name |

With `allow_empty = true`, an empty glob returns zero rows with one `BOOLEAN` column named `empty`. A query such as `SELECT customer` still fails at bind.

`position = 'col'` adds a virtual `UBIGINT` row-address column ([Random access](../internals/positions.md)). Requesting `position` pins the complete unpruned listing and can inspect every file before lookup.

`revision` checks at bind that the snapshot has not changed since a token from `scandal_revision_<name>`. A scan rejects `revision` unless `position` is also set. `scandal_revision_<name>` returns one `VARCHAR` column named `revision`. It accepts neither `position` nor `revision`.

`scandal_take_<name>` requires `position` naming a `UBIGINT` column in its input relation. Preserve the same source file order when reusing addresses or a `revision` token:

```sql
SELECT revision
FROM scandal_revision_parquet(['orders/a.parquet', 'orders/b.parquet']);

SELECT customer, amount
FROM scandal_take_parquet(
    ['orders/a.parquet', 'orders/b.parquet'],
    (SELECT 0::UBIGINT AS pos),
    position = 'pos',
    revision = '<token>'
);
```

`scandal_take_*` overlaps remote reads when `async_threads > 0`, but waiting workers block instead of yielding. Keep key streams small, or use a filtered scan when most rows match.

## Tables on object storage

Pass a storage location directly to `scandal_iceberg`, `scandal_delta`, or `scandal_lance`. ScanDAL has no catalog client. See [Supported formats, tables and engines](../support.md) for table version, delete, and encryption support.

Remote files must expose a stable version tag such as an ETag, or opening fails. Load `httpfs`, create a secret, and pass zero or one snapshot selector. Omitting the selector reads the current snapshot, as does `ref = 'main'` when the table has a current snapshot:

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

`scandal_iceberg` accepts at most one of `snapshot_id`, `ref`, or `timestamp` (epoch ms). `scandal_delta` accepts at most one of `version` or `timestamp` (epoch ms). `scandal_lance` accepts an optional `version`.

| Table format | Accepted location | Example |
| --- | --- | --- |
| Iceberg | Table root with `metadata/` | `s3://bucket/warehouse/orders` |
| Iceberg | Direct `.json` or `.json.gz` metadata file | `s3://bucket/warehouse/orders/metadata/v2.metadata.json` |
| Delta Lake | Table root with `_delta_log/` | `s3://bucket/warehouse/orders` |
| Lance | Table root with `_versions/` | `s3://bucket/warehouse/orders.lance` |

Table functions take one location and reject globs, path lists, and multi-file options. For an Iceberg root, ScanDAL reads `version-hint.text` or the highest numbered `*.metadata.json[.gz]` file. If two metadata files share the highest number without `version-hint.text`, root lookup fails. Pass the direct metadata file path instead.
