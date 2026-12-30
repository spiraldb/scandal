# ScanDAL

Most of the logic in a file format's reader isn't specific to the format. Decoding is: only Parquet needs to know how a Parquet page is laid out. But deciding which pages to decode, in which order to evaluate the filters, which reads to merge, how far to read ahead and how to divide the work between threads is the same problem for Parquet, Vortex, Lance and whatever comes next. Engines nevertheless solve it again for each format they support.

ScanDAL, the scanning data access layer, is that shared logic as a library. A format supplies a short description of its files and the code to decode them. An engine integrates ScanDAL once, as a table source on its own threads, memory and I/O, and reads Parquet, Vortex, Lance, DuckDB and Arrow files, along with Iceberg, Delta and Lance tables. It can sit beside the readers an engine already has, and serve only the formats they don't cover.

It also turns out to be faster than most of the readers written for a single format, including several maintained by the authors of the format.

## What is specific to a format

Consider what a good Parquet reader does for a query that selects two columns and filters on a third.

| Step | Depends on the format |
| --- | :---: |
| Parse the footer and locate each column's pages | yes |
| Decompress and decode a page | yes |
| Skip row groups and pages using statistics, Bloom filters and dictionaries | |
| Decide whether that metadata is worth reading | |
| Order the filters by cost and selectivity | |
| Read the other columns only where rows survive | |
| Merge nearby reads, read ahead, stay within a memory budget | |
| Divide files and row groups between threads | |
| Apply bounds from a join or a Top-N that is still running | |
| Answer `count`, `min` and `max` from metadata | |
| Apply deletes and map an evolving schema | |

*Table 1. The work of a reader.*

The two format-specific steps are where a format's design lives. The others are where most of the work of a good reader goes, and they need the same few facts about any file: which bytes hold a column, where it can be divided, and what its metadata says about the values. An engine will make that investment for the one or two formats that matter most to it. The rest are given a reader that decodes correctly and does little else, and a new format starts with none at all.

## A format as a description

In ScanDAL a format states those facts as a tree, called a plan, and leaves the remaining steps to the engine. This is the core of a reader for a file with a dictionary-encoded `status`, a plain `amount` and minimum and maximum values for each row group:

```rust
let status = ColumnPlan::dict(codes, entries)?;
let amount = ColumnPlan::array(rows, f64, span, |bytes| decode_f64(bytes));

let group = Plan::group(rows, schema, fields([status, amount]))?;
let file = Plan::concat(schema, groups)?.with_zones(min_max);
```

It names byte ranges and functions that decode them. There is no I/O in it, no filter, no thread and no cache. Table formats are plans as well: an Iceberg snapshot is a plan whose children are data files, so it can hold Parquet, Vortex or Lance without code for the combination.

About 40,000 lines of scan engine are shared. What remains for each format is small.

| Format | Lines of Rust | Compared with | Speedup |
| --- | ---: | --- | ---: |
| Example format, with dictionaries, lists and page indexes | 550 | | |
| Vortex | 1,450 | Vortex's DataFusion and DuckDB readers | 1.4–1.7× |
| Delta Lake | 2,100 | `delta-rs` | 2.9× |
| Lance files | 2,850 | Lance's DataFusion reader | 3.4× |
| | | Lance's DuckDB extension | 1.7× |
| Iceberg | 2,900 | Iceberg Rust | 6.7–10.3× |
| Parquet | 13,800 | DataFusion's reader | 1.3–1.7× |
| | | DuckDB's reader | 1.1–1.3× |
| | | Polars' reader | 0.76× |

*Table 2. Size of each format's reader, and its speed in the same engine as the reader it replaces. Ranges are over TPC-H and TPC-DS at scale factor 10 and ClickBench with 100 million rows, where measured, as geometric means of elapsed time on local NVMe.*

Two thirds of the Parquet reader decodes pages, which is as it should be. The Vortex and Lance readers call the decoders published by those projects, so their speedups come from the steps that aren't specific to the format. The gains are largest where the existing reader has had the least attention, and smallest against DuckDB, whose Parquet reader is excellent. Polars' is faster than ours.

## Adding it to an engine

ScanDAL starts no threads and performs no I/O. The engine calls `step` to advance the scan, and asks for the next read when it is able to start one:

```rust
loop {
    match worker.step(&clock)? {
        Progress::Output(batch) => emit(batch),
        Progress::Continue => {}
        Progress::Idle => while let Some(read) = scan.next_read(clock()) {
            storage.fetch(read);
        },
        Progress::Done => break,
    }
}
```

The same two calls serve DuckDB's morsel-driven pipelines, DataFusion's streams on Tokio and Polars' streaming engine. Batches can be exchanged as Arrow, and a C API makes the scan available to engines that aren't written in Rust.

An integration can begin with a projection and a filter, and push down more as it becomes worthwhile: aggregates, Top-N, join filters, `UNNEST`. ScanDAL works with whatever it is given. [Embed it in an engine](extend/engine.md) goes through a complete host.

The host needn't be a database. A training loop that reads shuffled rows has no query, but it has the same reads to merge and the same pages to avoid decoding twice, and it knows in advance which rows the next batches need. ScanDAL accepts such batches of row positions through the same interface.

## Why share it

Shared logic can be better logic. A technique that would be hard to justify for one format in one engine pays when every format in every engine receives it.

- All sources of pruning, from Bloom filters to the bounds of a running join, are combined in one [lattice of evidence](internals/evidence.md) about which rows can match.
- Optional work is chosen by its [expected cost in time](internals/cost.md), using selectivities and storage speed measured during the scan. The same code reads eagerly from an object store and lazily from a local disk.
- [Reads are formed](internals/io.md) only when the engine can start one, after filters have had their say.

It also changes what it takes to introduce a format. A format whose author has written a decoder and a description can be queried from DuckDB, DataFusion and Polars, stored in an Iceberg table, and compared with Parquet on the merits of its encoding. We hope that leads to more of them.

## Status

ScanDAL is young, and its interfaces still change. It reads and doesn't write. The measurements above come from one machine with files in the page cache, and we haven't yet measured a cloud object store. A few queries are slower than before, the worst being TPC-DS Q72 on DuckDB at 0.41×. [Benchmarks](reference/benchmarks.md) lists every query, and [Supported engines and formats](support.md) the gaps.

The [Quickstart](quickstart.md) covers DuckDB, DataFusion and Polars. [Add a file format](extend/file-format.md) builds the 550-line example from the beginning.
