<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/scandal-wordmark-dark.svg">
    <img alt="ScanDAL" src="docs/assets/scandal-wordmark-light.svg" height="48">
  </picture>
</h1>

ScanDAL, the **scan**ning **d**ata **a**ccess **l**ayer, is [Vortex](https://github.com/vortex-data/vortex)’s sans-I/O columnar scan engine.

Many people know Vortex as a file format. Really, Vortex has always been a framework for late-materialized compute over compressed columnar data; the file format exists to use all of its features.

Query engines put a lot of effort into joins and optimizers, yet table scanning — the interplay between I/O and CPU work — has a large impact on query performance. And very little of what makes a columnar scan fast is specific to one file format: zone-map and Bloom pruning, predicate reordering, dictionary and list pushdown, late materialization, range coalescing, dynamic filter feedback, and read-ahead bounded by memory.

Normally those tricks get rebuilt for every engine and format pair (N × M), and secondary readers in each engine end up missing most of them. ScanDAL puts one sans-I/O scan core in the middle (N + M):

- **Formats** describe physical layout, dependencies, known facts about the values, legal split points, and pure synchronous decoding.
- **Hosts** supply workers or async tasks, run the requested reads through their own storage layer, share a memory budget, lower expressions, and push down every operator they can.
- **Table formats compose over file formats.** Delta Lake, Iceberg and Lance tables open data files through the same `Formats` registry — which means you can read Vortex files inside an Iceberg table (or mix formats in one table) through the same engine.

The engine lives in `crates/scandal` and `crates/scandal-core`, with format readers and host adapters alongside them in `crates/` and `python/scandal`.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
  <img alt="A host gives ScanDAL a query, threads, memory and bytes and receives read requests and batches. Formats give it plans, statistics and decoders." src="docs/assets/architecture-light.svg">
</picture>

## Results

Speedup of whole queries over the reader that each engine already has, as the geometric mean over a suite. Files are in the local page cache, with 8 workers, and all reported answers were compared. Iceberg Rust, Lance and delta-rs run on the DataFusion versions they support, which are older than ours.

<!-- BEGIN:BENCHMARKS -->
| Existing reader | TPC-H SF10 | TPC-DS SF10 | ClickBench |
| --- | ---: | ---: | ---: |
| Parquet, DataFusion | 1.31× | 1.76× | 1.67× |
| Vortex, DataFusion | 1.39× | 1.42× | 1.79× |
| Lance, DataFusion | 3.59× | – | – |
| Parquet, DuckDB | 1.11× | 1.18× | 1.62× |
| Vortex, DuckDB | 1.52× | 1.57× | 1.48× |
| Lance, DuckDB | 1.96× | – | – |
| Parquet, Polars | 0.90× | – | – |
| Iceberg, DataFusion (Apache Iceberg Rust) | 11.03× | – | 6.85× |
| Delta, DataFusion (delta-rs) | 2.90× | – | – |
<!-- END:BENCHMARKS -->

Polars' own Parquet reader is still faster than ours on local files, and a few queries on DuckDB are slower with ScanDAL because DuckDB picks another join order. We have measured remote storage only in simulation. [Benchmarks](docs/reference/benchmarks.md) has every reported query, including the slow ones, and the method.

## Try it

ScanDAL reads Parquet, Vortex, Lance, DuckDB and Arrow IPC files, and Iceberg, Delta Lake and Lance tables, from DuckDB, DataFusion and Polars. In DataFusion, on a multi-threaded Tokio runtime:

```rust
let state = register_rules(SessionStateBuilder::new().with_default_features()).build();
let ctx = SessionContext::new_with_state(state);
register_table_functions(&ctx, scandal_formats::defaults())?;

ctx.sql("SELECT status, count(*) FROM scandal_parquet('orders/*.parquet') GROUP BY status")
    .await?
    .show()
    .await?;
```

DuckDB gets the same functions from `scandal_duckdb::initialize(&db)`, and Polars gets `scandal.scan_parquet` and its siblings. The [Quickstart](docs/quickstart.md) has a complete program for each, with everything needed to build it.

ScanDAL is young. It is built from source, its interfaces still change, and it doesn't write data. [What is supported](docs/support.md) lists the features of each format and engine, and what is missing.

## Read on

- **[How a scan runs](docs/internals/overview.md)** follows a query from the first footer to the last batch. From there, read about [the evidence lattice](docs/internals/evidence.md), [the cost model](docs/internals/cost.md), [I/O scheduling](docs/internals/io.md) or [computing on encoded data](docs/internals/encoded.md).
- **[Add a file format](docs/extend/file-format.md)** builds a reader in five steps, and the last one queries it from SQL. An [example reader](crates/scandal-tablet) with dictionaries, lists, deletes and page indexes is about 550 lines.
- **[Embed ScanDAL in an engine](docs/extend/engine.md)** starts from a loop on one thread.
- **[Contributing](docs/reference/contributing.md)** covers the layout of the repository, the tests and the benchmarks.

## A note on AI

I have long dreamt of this system. Vortex is an effort to build towards this system. But without AI a system that spans so many technical subjects, assembles them in interesting ways, and integrates with numerous query engines and file formats was simply going to take a very long time.

Working in a system like Vortex means making and merging incremental progress when I wasn’t even entirely sure of the end direction. The advances in AI this year have made it feasible to explore the space and build greenfield experiments at frankly absurd speed, allowing me to explore all sorts of competing architectural ideas that would previously have either taken me months, or I would have to opt for a direction without sufficient experimentation of the consequences.

So yes, the repo is AI authored. But without AI I don’t think it would be able to exist. I will try to keep the docs as close to my ideas as possible, and ask you please to excuse the sloppy code while I continue to experiment and iterate toward the system I believe scandal can be.

* Nicholas Gates

## License

Licensed under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0).
