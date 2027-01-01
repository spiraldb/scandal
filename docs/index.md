# ScanDAL

Most of the logic in a file format's reader isn't specific to the format. Only Parquet needs to know how to decode a Parquet page. Whether that page is worth reading, which filter to evaluate first and what else to fetch while waiting are shared questions that ScanDAL answers once.

ScanDAL, the scanning data access layer, is a read-only library for that shared part of a reader. One table source reads Parquet, Vortex, Lance, DuckDB and Arrow files, as well as Iceberg, Delta and Lance tables. The host registers each new reader once instead of building a separate engine integration. Start with the [Quickstart](quickstart.md) to run a query, or see [Supported engines and formats](support.md) for current coverage.

We wrote an example format, [Tablet](https://github.com/spiraldb/scandal/tree/develop/crates/scandal-tablet), with dictionaries, lists, deletes and page indexes. Its reader is about 550 lines of Rust, decoders included. Once registered, it can be queried from both DuckDB and DataFusion.

The shared reader beats the existing integration in 18 of our 19 local suite averages, summarized in [Measurements](#measurements).

![ScanDAL between an engine and its files](assets/architecture-light.svg#only-light)
![ScanDAL between an engine and its files](assets/architecture-dark.svg#only-dark)

*Figure 1. Formats supply a [plan](reference/glossary.md#plan "The tree with which a format describes a file or a table.") and decoders, the [host](reference/glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") supplies the query, threads, memory and bytes, and ScanDAL returns read requests and batches.*

## What belongs to the format

Suppose a query returns `amount` for the rows where `status = 'refunded'`. Table 1 separates what the reader has to know about the file from what ScanDAL decides once it knows.

| Operation | The format supplies | ScanDAL decides |
| --- | --- | --- |
| Decode values | the decoder | which rows to decode where supported, and when |
| Skip rows | statistics, dictionaries, membership tests | what they prove together |
| Read optional metadata | location and what it proves | whether reading it saves time |
| Evaluate filters | independently decodable units | filter order from cost and selectivity |
| Fetch other columns | byte ranges per run of rows | whether to wait for the filter |
| Issue reads | offsets | merging and read-ahead |
| Use threads | where a column can split | how to divide the work |
| Apply deletes | deleted rows | effect on counts and pruning |

*Table 1. The parts of a reader.*

A Parquet dictionary rules out a row group only if every data page uses it, and only the Parquet reader can know that.

A Parquet column chunk can be read whole, or its offset index can be read first to find the needed pages. Lance offers the same choice between a page and the blocks inside it. Each reader describes both layouts, and shared code picks the finer layout when the index and selected pieces should arrive sooner than the whole.

Expectations depend on storage latency, so the same description produces different reads. Searching our three-group Tablet file for a `city` that isn't present reads the file trailer, which already contains the third group's dictionary. At zero latency, ScanDAL then issues two separate 36-byte reads for the other two dictionaries, proving that no row matches. At a 30 ms round trip, it fetches the `city` column alongside those dictionaries because a second round trip would cost more than the extra bytes.

## A format as a description

A reader describes a file as a tree, called a plan. This fragment builds two columns for one row group with a dictionary-encoded `status` and a plain `amount`:

```rust
let status = ColumnPlan::dict(Arc::new(codes), Arc::new(entries))?;
let amount = ColumnPlan::array(rows, f64_type, span, decode_f64);

let columns = Children::resident(vec![Arc::new(status), Arc::new(amount)]);
groups.push(Arc::new(Plan::group(rows, schema.clone(), columns)?));
```

Here `span` is a byte range and `decode_f64` decodes those bytes into an array. `ColumnPlan::array` builds the entire leaf before slicing, whereas a selective decoder decodes only the requested rows. When opening a file, the reader performs no I/O, starts no threads and never sees the query. Statistics, indexes and finer layouts attach to the same tree. [Tablet](https://github.com/spiraldb/scandal/tree/develop/crates/scandal-tablet) is a complete reader built this way.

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

*Table 2. Size of each reader, without tests, comments and blank lines.*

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

Each batch carries a Vortex array along with row positions and output order. That array exports to Arrow. For an aggregate scan, the array holds partial states that the host merges. An experimental [C API](https://github.com/spiraldb/scandal/tree/develop/crates/scandal-c) exposes the same scans, filters, aggregates and table formats to engines written in other languages.

A query can start with a list of columns. Any filter the host can't translate stays in the host. Aggregates, Top-N, join filters and `UNNEST` can be handed over one at a time, so a first integration can run beside existing readers until it replaces them.

The host needn't speak SQL. A training loop reads shuffled rows and knows its next batches in advance. ScanDAL accepts several batches of [row positions](internals/positions.md) at once and returns rows in the requested order. Within its memory budget, batches processed together share page reads and decodes.

## Measurements

Table 3 compares whole queries in the same host, with the existing integration and with ScanDAL. Values above 1 favour ScanDAL.

| Existing integration | TPC-H SF10 | TPC-DS SF10 | ClickBench 100M |
| --- | ---: | ---: | ---: |
| Iceberg Rust, DataFusion | 11.0 | – | 6.8 |
| Lance, DataFusion | 3.6 | – | – |
| `delta-rs`, DataFusion | 2.9 | – | – |
| Lance, DuckDB | 2.0 | – | – |
| Vortex, DuckDB | 1.5 | 1.6 | 1.5 |
| Vortex, DataFusion | 1.4 | 1.4 | 1.8 |
| Parquet, DataFusion | 1.3 | 1.8 | 1.7 |
| Parquet, DuckDB | 1.1 | 1.2 | 1.6 |
| Parquet, Polars | 0.9 | – | – |

*Table 3. Speedup in elapsed time, as the geometric mean over queries, with 8 workers and files in the local page cache. Iceberg, Lance and `delta-rs` run on the DataFusion versions they support, which are older than ours.*

Those times include work that ScanDAL takes over from the engine, such as aggregates. Across the 824 local query comparisons behind Table 3 and one further Iceberg layout, 756 favour ScanDAL by more than 3% and 45 favour the existing reader. Polars' own Parquet reader won 18 of its 22 queries by more than 3%. TPC-DS Q72 on DuckDB takes about 2.4 times as long with ScanDAL as without. [Benchmarks](reference/benchmarks.md) has every query, the simulated remote runs and the method.

## What is shared

- ScanDAL tracks [which rows pass, fail or still need testing](internals/evidence.md) by combining statistics, dictionaries, Bloom filters and join bounds.
- [Aggregates](internals/aggregates.md) use those same verdicts. `count` and `max` come from metadata wherever that settles them, so only the rest of the table is read.
- Optional work is chosen by its [expected cost in time](internals/cost.md), from selectivities and storage speed measured during the scan.
- [Reads are formed](internals/io.md) only when the engine can start one, so pending reads for already-eliminated rows can be dropped before issue.
- Joins and Top-N [feed a running scan](internals/runtime-filters.md). A Top-N visits the most promising files first and can then drop other files from their footers alone.
- Columns whose pages don't line up are still [decoded](internals/decoding.md) only once, for the union of the rows that any part of the scan needs.
- A filter on the elements of a [list](internals/lists.md) runs inside the list, where late materialization happens a second time.

ScanDAL is young, and its interfaces still change. Its memory limit is a target rather than a hard cap. Remote storage has been measured only in simulation. [Supported engines and formats](support.md) lists current gaps.

To run a query in DuckDB, DataFusion or Polars, start with the [Quickstart](quickstart.md). To add a format, build a [file reader](extend/file-format.md) or a [table format](extend/table-format.md) over existing file readers. To bring ScanDAL into an engine, [Embed it in an engine](extend/engine.md) starts from the host loop and adds filters, threads and object-store reads.
