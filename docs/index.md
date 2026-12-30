# ScanDAL

A table scan settles much of an analytical query's runtime before a row reaches a join or an aggregate. It chooses which metadata to fetch, which filter runs first, when to split a row group into pages, which byte ranges to merge, and whether to fetch output columns ahead of a filter. On object storage, where a round trip costs tens of milliseconds, those choices dominate wall time. Almost none belong to one format, yet engines rebuild them per format.

ScanDAL is a sans-I/O columnar scan engine that moves those decisions into one shared core. Formats describe layout and decoders declaratively, hosts supply threads, memory, and storage reads, and ScanDAL makes every pruning and scheduling decision once across every engine and format.

The name stands for the scanning data access layer. ScanDAL grew out of [Vortex](https://github.com/vortex-data/vortex), widely known as a file format yet built as a framework for late-materialized compute over compressed columns, opening that core to other formats and engines.

## Why sharing decoders isn't enough

Sharing parsers and page decoders leaves the harder half of a scan unsolved, because scan decisions interact. Take a worked example: a table `orders` in daily Parquet files, with 1,000,000-row groups, 20,000-row pages, and columns `day`, `status` (dictionary-encoded), `customer`, `amount`, and a wide `note`:

```sql
SELECT customer, amount
FROM orders
WHERE day = DATE '2026-03-14' AND status = 'refunded'
```

The `note` column is never read. On each surviving 20,000-row page, the scan decides whether to wait for `status` before fetching `customer` and `amount`, or fetch them together in one round trip.

What statistics already settled narrows the question first. With daily files, footer min/max bounds on `day` drop every file except `2026-03-14`. Inside that file, `day` has min and max both equal to `2026-03-14` with no nulls, proving that predicate true so `day`'s pages are never read. Checking `status`'s dictionary page first then either drops the row group or maps `'refunded'` to one integer code.

Next, the link changes the answer. On an object store at 30 ms per request and 1 GB/s, one round trip equals 30 MB of transfer. If `customer` and `amount` are a few hundred kilobytes per page, letting them ride with `status` risks under a millisecond on an empty page to save a 30 ms wait on every hit; decoding still waits for `status`, so empty pages pay no CPU. On local NVMe at 0.1 ms and 3 GB/s, the answer flips: another request is nearly free, so waiting beats speculative transfer.

What else is waiting to be read shifts it again. Project the multi-megabyte `note` column instead, and risking its transfer on empty pages costs more than a second round trip even on object storage. If reads for other row groups already fill the link, their transfers cover the startup wait, leaving less latency to hide. When `status`, `customer`, and `amount` are all needed near each other, adjacent ranges merge whenever bridging the gap beats another round trip.

A decoder library sees one column chunk at a time, knowing nothing about the link or pending output columns. A query engine treating its reader as a black box sees the query, yet cannot see dictionaries or page offsets. One component has to see layout, link, and pending reads together.

## Formats describe, hosts run, ScanDAL decides

```mermaid
flowchart LR
    F["Formats"] -->|"layout, metadata, decoders"| E["ScanDAL"]
    H["Hosts"] -->|"worker steps, completed reads"| E
    E -->|"byte ranges, output batches"| H
```

Formats describe storage without touching I/O or scheduling. A file reader implements [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) to lower a file into a plan tree of byte dependencies, metadata, split points, and synchronous decoders. Table formats describe snapshots and delete masks, opening data files through the same registry so Iceberg or Lance tables can mix Parquet, Vortex, and Arrow IPC files.

Hosts supply resources and query semantics. A host runs workers on its own thread pool or async runtime, executes the byte-range reads ScanDAL requests, supplies a memory budget, and stamps completions with a monotonic clock. It pushes filters, projections, aggregates, and limits into the scan without pricing them.

ScanDAL makes every scheduling decision between them. With no I/O or threads of its own, one core embeds into DataFusion, DuckDB, and Python Polars without fighting any host scheduler. Workers step the scan forward; hosts pull reads only when ready to start them. See [How a scan runs](internals/overview.md).

## Evidence and time

First, every pruning source feeds one evidence lattice. Evidence means one thing: for every row and condition, a verdict of in, out, or maybe. Statistics and Bloom filters are facts about the data; judging a condition against them yields verdicts in any order. Sort order is also a fact about row arrangement, useful for finding boundaries and guiding Top-N, rather than evidence itself. Runtime bounds from joins or Top-N cutoffs feed the same lattice, and evaluating the filter settles remaining maybes. Out drops rows and cancels pending reads; in skips the filter and can answer aggregates from statistics. See [The evidence lattice](internals/evidence.md).

Second, every optional step is priced in time. ScanDAL begins with a rough guess of the link, then replaces it online in [`Link`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/link.rs) from host read timestamps. That live link orders filters, weighs a Bloom filter or page index against reading a coarse chunk, and gates speculative fetches under the memory budget. Because hosts pull reads only when ready, cancelled needs vanish before hitting storage and adjacent ranges coalesce at the last moment. See [One price for every decision](internals/cost.md) and [I/O scheduling](internals/io.md).

## In use

Here is the `orders` query across all three hosts; build and installation steps are in [Quickstart](quickstart.md).

=== "DuckDB"

    ```sql
    SELECT customer, amount
    FROM scandal_parquet('data/orders/*.parquet')
    WHERE day = DATE '2026-03-14' AND status = 'refunded';
    ```

    Initialize the extension once on the database:

    ```rust
    let db = scandal_duckdb::Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;
    ```

=== "DataFusion"

    ```sql
    SELECT customer, amount
    FROM scandal_parquet('data/orders/*.parquet')
    WHERE day = DATE '2026-03-14' AND status = 'refunded'
    ```

    Register optimizer rules and table functions on a multi-thread Tokio session:

    ```rust
    let state = scandal_datafusion::register_rules(
        SessionStateBuilder::new().with_default_features(),
    )
    .build();
    let ctx = SessionContext::new_with_state(state);
    scandal_datafusion::register_table_functions(&ctx, scandal_formats::defaults())?;
    ```

=== "Python Polars"

    ```python
    from datetime import date
    import polars as pl
    import scandal

    refunds = (
        scandal.scan_parquet("data/orders/*.parquet")
        .filter((pl.col("day") == date(2026, 3, 14)) & (pl.col("status") == "refunded"))
        .select("customer", "amount")
        .collect()
    )
    ```

## Supported engines and formats

| Layer | Supported | Notes |
| --- | --- | --- |
| Query engines | DataFusion 56, DuckDB 2.0, Polars 2.2 | Filters, projections, aggregates, Top-N, `UNNEST`, position joins |
| File formats | Parquet, Vortex, Lance (2.1/2.2), `.duckdb`, Arrow IPC | Registered in [`Formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) |
| Table formats | Iceberg (v2/v3), Delta Lake, Lance tables | Reuse registered file readers |

See [Supported engines and formats](support.md) for per-engine pushdown boundaries and format limits.

## Measured results

Geometric mean elapsed speedup over each engine's reader on local NVMe, 8 workers, multi-file tables (`-` is unmeasured):

| Suite and host | Parquet | Vortex | Lance |
| --- | ---: | ---: | ---: |
| TPC-H SF10 · DataFusion (22q) | 1.29× | 1.37× | 3.44× |
| TPC-H SF10 · DuckDB (22q; Lance 21q) | 1.09× | 1.48× | 1.65× |
| TPC-H SF10 · Polars (22q) | 0.76× | - | - |
| ClickBench 100M · DataFusion (43q) | 1.45× | 1.71× | - |
| ClickBench 100M · DuckDB (43q) | 1.31× | 1.41× | - |
| TPC-DS SF10 · DataFusion (99q) | 1.69× | 1.40× | - |
| TPC-DS SF10 · DuckDB (99q) | 1.17× | 1.51× | - |

- Delta Lake (vs `delta-rs` in DataFusion, TPC-H SF10): 2.92× local, 4.62× simulated object storage.
- Iceberg (vs Apache Iceberg Rust in DataFusion, ClickBench and TPC-H SF10): 6.73× to 10.31× local, 3.53× to 4.35× simulated object storage.

Every object-storage figure uses a local simulator (30 ms latency, 100 MiB/s per request); we have not yet measured a real cloud store. ScanDAL loses on local disk in Polars' streaming engine at 0.76× on TPC-H SF10, reaching parity (0.98× at 4 workers) on simulated object storage. On DuckDB TPC-DS, Q72 regresses to 0.41× on Parquet and Vortex, Q17, Q25, and Q29 slow down on Parquet from DuckDB's join orders, and Q88 drops to 0.46× on Vortex; full timings are in [Benchmarks](reference/benchmarks.md).

## Scope

ScanDAL only reads; writes, compaction, and joins stay in the host.

The project is early and internal APIs are unstable. Encrypted Parquet files, Iceberg equality deletes, reverse scans, and hard memory limits are not built yet.
