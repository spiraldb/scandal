<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/scandal-wordmark-dark.svg">
    <img alt="ScanDAL" src="docs/assets/scandal-wordmark-light.svg" height="48">
  </picture>
</h1>

ScanDAL, the **scan**ning **d**ata **a**ccess **l**ayer, is [Vortex](https://github.com/vortex-data/vortex)’s sans-I/O columnar scan engine. Vortex is a framework for computing on compressed columns.

Deciding which pages to skip and which reads to combine is the same across file formats. With N engines and M formats, each pair normally rebuilds that work, creating N × M readers. ScanDAL puts one core in the middle, reducing that to N + M integrations:

- **File formats** describe layout, dependencies and [facts](https://spiraldb.github.io/scandal/reference/glossary/#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") about values, and supply synchronous decoders. [`crates/scandal-tablet`](crates/scandal-tablet) is a 550-line example reader with lists and deletes.
- **Hosts** supply threads or async tasks, share a memory budget and push down operators. Because ScanDAL is sans-I/O, the host performs the reads ScanDAL requests.
- **Table formats** use the registered file readers. An Iceberg table can therefore hold Vortex files or mix formats.

The core lives in `crates/scandal` and `crates/scandal-core`, with readers and adapters in `crates/` and `python/scandal`.

ScanDAL is built from source, and its interfaces still change. The [Quickstart](https://spiraldb.github.io/scandal/quickstart/) has a buildable program for DuckDB, DataFusion and Polars. See [Contributing](https://spiraldb.github.io/scandal/reference/contributing/#clone-build-and-test) for build prerequisites.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
  <img alt="ScanDAL architecture turning N by M bespoke readers into N + M adapters over one sans-I/O scan core" src="docs/assets/architecture-light.svg">
</picture>

## Try it

ScanDAL runs in DuckDB, DataFusion and Polars. It reads Parquet, Vortex, Lance, DuckDB and Arrow IPC files, plus Iceberg, Delta Lake and Lance tables. It does not write data. [What is supported](https://spiraldb.github.io/scandal/support/) lists what each format and engine supports.

- **[DuckDB](https://spiraldb.github.io/scandal/engines/duckdb/):** call `scandal_duckdb::initialize(&db)` to register the table functions and optimizer rules.
- **[Polars](https://spiraldb.github.io/scandal/engines/polars/):** call `scandal.scan_parquet` or a sibling `scan_*` function and collect with `engine="streaming"`.
- **[DataFusion](https://spiraldb.github.io/scandal/engines/datafusion/):** call `register_rules` and `register_table_functions` on a multi-threaded Tokio runtime.

With `orders.parquet` from the Quickstart, a DataFusion query looks like this:

```rust
let state = register_rules(SessionStateBuilder::new().with_default_features()).build();
let ctx = SessionContext::new_with_state(state);
register_table_functions(&ctx, Formats::new().file(Parquet))?;

ctx.sql("SELECT status, count(*) FROM scandal_parquet('orders.parquet') GROUP BY status")
    .await?
    .show()
    .await?;
```

## Results

Each cell is the geometric mean of whole-query wall-time speedups over the engine's existing reader, with 8 workers on cached local files.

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

Polars' own Parquet reader is faster on the local TPC-H SF10 suite mean. Several DuckDB Parquet queries on TPC-DS slow down when DuckDB picks a worse join order from our estimates.

The DataFusion baselines for Iceberg Rust, Lance and `delta-rs` run on older DataFusion versions, while DuckDB Lance uses its own extension. Remote storage has been measured only in simulation. [Benchmarks](https://spiraldb.github.io/scandal/reference/benchmarks/) has every query and the method.

## Read on

- **[How a scan runs](https://spiraldb.github.io/scandal/internals/overview/)** explains how ScanDAL schedules tasks and reads from a format's plan.
- **[Add a file format](https://spiraldb.github.io/scandal/extend/file-format/)** builds a reader for a small format with a footer, statistics, a dictionary and pages, queried from SQL.
- **[Embed ScanDAL in an engine](https://spiraldb.github.io/scandal/extend/engine/)** builds a host that drives a scan and exports batches.
- **[Contributing](https://spiraldb.github.io/scandal/reference/contributing/)** covers build prerequisites, tests and benchmarks.

## A note on AI

I have long dreamt of this system. Vortex is an effort to build towards this system. But without AI a system that spans so many technical subjects, assembles them in interesting ways, and integrates with numerous query engines and file formats was simply going to take a very long time.

Working in a system like Vortex means making and merging incremental progress when I wasn’t even entirely sure of the end direction. The advances in AI this year have made it feasible to explore the space and build greenfield experiments at frankly absurd speed, allowing me to explore all sorts of competing architectural ideas that would previously have either taken me months, or I would have to opt for a direction without sufficient experimentation of the consequences.

So yes, the repo is AI authored. But without AI I don’t think it would be able to exist. I will try to keep the docs as close to my ideas as possible, and ask you please to excuse the sloppy code while I continue to experiment and iterate toward the system I believe scandal can be.

* Nicholas Gates

## License

Licensed under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0).
