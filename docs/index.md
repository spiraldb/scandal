# ScanDAL

Most of the logic in a file format's reader isn't specific to the format. Only Parquet needs to know how to decode a Parquet page. Whether that page is worth reading, which filter to evaluate first and what else to fetch while waiting are shared questions that ScanDAL answers once.

ScanDAL, the scanning data access layer, is a read-only, sans-I/O library for that shared part of a reader: the host performs the reads ScanDAL requests. One table source reads Parquet, Vortex, Lance, DuckDB and Arrow files, as well as Iceberg, Delta and Lance tables. The host registers each new reader once instead of building a separate engine integration. Start with the [Quickstart](quickstart.md) to run a query, or see [Supported engines and formats](support.md) for current coverage.

We wrote an example format, [Tablet](https://github.com/spiraldb/scandal/tree/develop/crates/scandal-tablet), with dictionaries, lists, deletes and page indexes. Its reader is about 550 lines of Rust, decoders included. Once registered, it can be queried from both DuckDB and DataFusion.

The shared reader beats the existing integration in 18 of our 19 local suite averages, summarized in [Measurements](#measurements).

![ScanDAL architecture: hosts send queries and bytes to one scan core shared by file and table readers, receive read requests and batches, and feed timing and selectivity back to the cost model](assets/architecture-light.svg#only-light)
![ScanDAL architecture: hosts send queries and bytes to one scan core shared by file and table readers, receive read requests and batches, and feed timing and selectivity back to the cost model](assets/architecture-dark.svg#only-dark)

*Figure 1. Formats supply a [plan](reference/glossary.md#plan "The tree with which a format describes a file or a table.") and decoders, the [host](reference/glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") supplies the query, threads, memory and bytes, and ScanDAL returns read requests and batches.*

## What belongs to the format

Suppose a query returns `amount` for the rows where `status = 'refunded'`.

| Operation | The format supplies | ScanDAL decides |
| --- | --- | --- |
| [Decode values](internals/decoding.md) | the decoder | which rows to decode where supported, and when |
| [Skip rows](internals/evidence.md) | statistics, dictionaries, membership tests | what they prove together |
| [Read optional metadata](internals/cost.md) | location and what it proves | whether reading it saves time |
| [Evaluate filters](internals/cost.md) | independently decodable units | filter order from cost and selectivity |
| [Fetch other columns](internals/io.md) | byte ranges per run of rows | whether to fetch `amount` before `status` finishes |
| [Issue reads](internals/io.md) | offsets | merging, read-ahead and dropping cancelled ranges |
| [Use threads](internals/workers.md) | where a column can split | how to divide the work |
| [Apply deletes](internals/plans.md) | deleted rows | effect on counts and pruning |

*Table 1. The parts of a reader.*

A Parquet dictionary rules out a row group only if every data page uses it, and only the Parquet reader can know that.

A Parquet column chunk can be read whole, or its offset index can be read first to find the needed pages. Lance offers the same choice between a page and the blocks inside it. Each reader describes both layouts, and shared code picks the finer layout when the index and selected pieces should arrive sooner than the whole.

Expectations depend on storage latency, so the same description produces different reads. In Tablet's [`link_prices`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/tests/tablet.rs) test, a single-worker query for `city = 'nowhere'` on a three-group file reads the file trailer, which already contains the third group's dictionary. At zero latency, ScanDAL issues two 36-byte reads for the other two dictionaries, proving that no row matches. At a 30 ms round trip, it fetches the `city` column alongside those dictionaries because a second round trip would cost more than the extra bytes.

## A format as a description

A reader describes a file as a tree, called a plan. This fragment builds two columns for one row group with a dictionary-encoded `status` and a plain `amount`:

```rust
let status = ColumnPlan::dict(Arc::new(codes), Arc::new(entries))?;
let amount = ColumnPlan::array(rows, f64_type, span, decode_f64);

let columns = Children::resident(vec![Arc::new(status), Arc::new(amount)]);
groups.push(Arc::new(Plan::group(rows, schema.clone(), columns)?));
```

Here `span` is a byte range and `decode_f64` decodes those bytes into an array. `ColumnPlan::array` builds the entire leaf before slicing, whereas a selective decoder decodes only the requested rows. When opening a file, the reader performs no I/O, starts no threads and never sees the query. Statistics, indexes and finer layouts attach to the same tree. [Add a file format](extend/file-format.md) walks through a runnable plan, and [Tablet](https://github.com/spiraldb/scandal/tree/develop/crates/scandal-tablet) is a complete reader built this way.

The decoded array is a [Vortex](https://github.com/vortex-data/vortex) array. It can hold a dictionary, runs of equal values or packed integers much as the file stored them, regardless of the file format. Filters, functions and aggregates [run on that encoded form](internals/encoded.md). For example, a string predicate compares once per dictionary entry instead of once per row. Values are expanded only when an operation needs them, so a dictionary column can stay dictionary encoded through execution.

Table formats are plans too. An Iceberg snapshot is a plan whose children are data files, and a table format can receive a bound filter when building it. A snapshot that lists both Parquet and Vortex files supports filters, renamed fields and position deletes without code for that pair.

| Reader | Lines of Rust | Built on |
| --- | ---: | --- |
| Tablet | 550 | |
| Arrow IPC | 700 | `arrow-ipc` |
| Vortex | 1,450 | Vortex's array decoder |
| Lance files | 2,850 | Lance metadata and decompressors |
| DuckDB files | 7,250 | `zstd` |
| Parquet | 13,800 | `parquet`, for some encodings |
| Lance tables | 650 | registered file reader |
| Delta Lake | 2,100 | registered file reader |
| Iceberg | 2,900 | registered file reader |
| *Shared by all of them* | *40,000* | |

*Table 2. Approximate Rust code size per `crates/scandal-*` crate, without tests, comments and blank lines.*

We decode most Parquet encodings ourselves, so more than half of the Parquet reader's lines read and decode pages.

## Adding it to an engine

ScanDAL leaves threads, memory and I/O to the host. For a plain projection on one thread with blocking reads, the smallest host is a loop:

```rust
loop {
    match worker.step(&clock)? {
        Progress::Output(batch) => emit(batch),
        Progress::Continue => {}
        Progress::Idle => while let Some(read) = scan.next_read(clock()) {
            let sent = clock();
            let bytes = storage.fetch(read.span());
            read.complete_timed(sent, &clock, bytes);
        },
        Progress::Done => break,
    }
}
```

An engine with more threads gives each thread a worker. DataFusion, DuckDB and Polars all run the same scan this way. [Embed it in an engine](extend/engine.md) covers worker scheduling and wakeup callbacks for threads and reads.

Each batch carries a Vortex array and an output sequence number. Projected batches also carry root row positions, which `UNNEST` may repeat, while aggregate batches hold mergeable partial states with no positions. That array exports to Arrow. An experimental [C API](reference/host-api.md#the-c-api) in [`scandal-c-bundle`](https://github.com/spiraldb/scandal/tree/develop/crates/scandal-c-bundle) exposes the same scans, filters, aggregates and table formats to other languages, as shown in [`scan.c`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c-bundle/examples/scan.c).

A query can start with a list of columns. Any filter the host can't translate stays in the host. Aggregates, Top-N, join filters and `UNNEST` can be handed over one at a time, so a first integration can run beside existing readers until it replaces them.

The host needn't speak SQL. A training loop reads shuffled rows and knows its next batches in advance. ScanDAL accepts several batches of [row positions](internals/positions.md) at once and returns rows in the requested order. Within its memory budget, batches processed together share page reads and decodes.

## Measurements

Table 3 compares whole queries in the same host, with the existing integration and with ScanDAL. Values above 1 favour ScanDAL.

| Existing integration | TPC-H SF10 | TPC-DS SF10 | ClickBench 100M |
| --- | ---: | ---: | ---: |
| Iceberg Rust, DataFusion, unpartitioned | 11.0 | – | 6.8 |
| Iceberg Rust, DataFusion, partitioned by month | 8.9 | – | – |
| Lance, DataFusion | 3.6 | – | – |
| `delta-rs`, DataFusion | 2.9 | – | – |
| Lance, DuckDB | 2.0 | – | – |
| Vortex, DuckDB | 1.5 | 1.6 | 1.5 |
| Vortex, DataFusion | 1.4 | 1.4 | 1.8 |
| Parquet, DataFusion | 1.3 | 1.8 | 1.7 |
| Parquet, DuckDB | 1.1 | 1.2 | 1.6 |
| Parquet, Polars | 0.9 | – | – |

*Table 3. Speedup in elapsed time, as the geometric mean over queries, with 8 workers and files in the local page cache. Against ScanDAL on DataFusion 56.0, Iceberg Rust 0.11 runs on DataFusion 54.2, and Lance 15.0 and `delta-rs` run on DataFusion 55.3.*

Those times include work that ScanDAL takes over from the engine, such as aggregates. Across the 824 local query comparisons behind Table 3, 756 favour ScanDAL by more than 3% and 45 favour the existing reader. Polars' own Parquet reader won 18 of its 22 queries by more than 3%. TPC-DS Q72 on DuckDB takes about 2.4 times as long with ScanDAL as without. [Benchmarks](reference/benchmarks.md) has every query, the simulated remote runs and the method.

## What is shared

Exact statistics can answer some [aggregates](internals/aggregates.md) without reading rows. For Top-N, ScanDAL uses file bounds to visit likely winners first, and as results arrive a tighter cutoff can rule out more files. A join can also narrow a running scan with a [runtime filter](internals/runtime-filters.md) as it learns which keys can match. Filters on [list](internals/lists.md) elements run in element space with their own late materialization, and misaligned columns share retained page decodes across overlapping stretches.

ScanDAL is young, and its interfaces still change. Its memory limit is a target rather than a hard cap. Remote storage has been measured only in simulation. [Supported engines and formats](support.md) lists current gaps.

To add a format, build a [file reader](extend/file-format.md) or a [table format](extend/table-format.md) over existing file readers. To bring ScanDAL into an engine, start with [Embed it in an engine](extend/engine.md).
