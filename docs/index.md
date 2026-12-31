# ScanDAL

Most of the logic in a file format's reader isn't specific to the format. Only Parquet needs to know how to decode a Parquet page. Whether that page is worth reading, which filter to evaluate first, and what else to fetch while we wait are questions that every format raises, and that can be answered once.

ScanDAL, the scanning data access layer, is a library for that shared part of a reader. It is meant to be the only one an engine needs. A single table source reads Parquet, Vortex, Lance, DuckDB and Arrow files, as well as Iceberg, Delta and Lance tables, and each format added to ScanDAL later arrives in the engine without another integration.

Adding a format is a small job, because so little of it is left. We wrote an example format with dictionaries, lists, deletes and page indexes. Its reader is about 550 lines of Rust, decoders included, and once registered it can be queried from both DuckDB and DataFusion.

The shared reader also happens to be fast. It beats the existing integration in 18 of the 19 comparisons we have run, including those written by the authors of the format.

## What belongs to the format

Suppose a query returns `amount` for the rows where `status = 'refunded'`. Table 1 separates what the reader has to know about the file from what can be decided once it is known.

| Operation | The format supplies | ScanDAL decides |
| --- | --- | --- |
| Decode values | the decoder | which rows to decode, and when |
| Skip rows | statistics, dictionaries, membership tests | what they prove together about the filter |
| Read optional metadata | where it is and what it can establish | whether reading it saves time |
| Evaluate filters | units that can be decoded independently | the order, from cost and selectivity |
| Fetch other columns | byte ranges for each run of rows | whether to wait for the filter |
| Issue reads | offsets | what to merge and how far to read ahead |
| Use threads | where a column can be divided | how to divide the work |
| Apply deletes | the rows deleted | how they affect counts and pruning |

*Table 1. The parts of a reader.*

The second column is knowledge about a format, and often it is subtle. A Parquet dictionary rules out a row group only if every data page uses it, and only the Parquet reader can know that. The third column holds the decisions, and none of them mentions a format.

One of those decisions shows how far this goes. A Parquet column chunk can be read whole, or its offset index can be read first to find the pages that are needed. Lance offers the same choice one level down, between a page and the small blocks inside it. Each reader describes both layouts. The code that chooses between them is shared, and takes the finer layout when the index and the selected pieces are expected to arrive sooner than the whole.

Expectations depend on the storage, so the same description leads to different reads. When we search our example file for a city that it doesn't contain, and reads cost no latency, ScanDAL fetches the end of the file and two dictionaries of 36 bytes, which are enough to show that no row matches. With a round trip of 30 ms it requests the city column along with the dictionaries, since a second trip would cost more than the bytes. The reader is identical in both cases and contains nothing about latency.

## A format as a description

A reader describes a file as a tree, called a plan. For each row group of a file with a dictionary-encoded `status` and a plain `amount`, it builds two columns:

```rust
let status = ColumnPlan::dict(Arc::new(codes), Arc::new(entries))?;
let amount = ColumnPlan::array(rows, f64_type, span, decode_f64);

let columns = Children::resident(vec![Arc::new(status), Arc::new(amount)]);
groups.push(Arc::new(Plan::group(rows, schema.clone(), columns)?));
```

`span` is a range of bytes and `decode_f64` a function from those bytes to an array. The reader performs no I/O, starts no threads and never sees the query. Statistics, indexes and finer layouts are attached to the same tree.

The array needn't be decoded all the way. It is a [Vortex](https://github.com/vortex-data/vortex) array, which can hold a dictionary, runs of equal values or packed integers much as they were in the file, whatever the format of the file. Filters, functions and aggregates [work on that form](internals/encoded.md): a string is compared once for each dictionary entry, and a run of integers is summed with one multiplication. Values are decoded only when an operation needs them. DuckDB has dictionary vectors too, so there a dictionary column may never be decoded at all.

Table formats are plans too. An Iceberg snapshot is a plan whose children are data files, so a Parquet file in it can be replaced with a Vortex file, and filters, renamed fields and position deletes continue to work without code for that pair.

| Reader | Lines of Rust | Built on |
| --- | ---: | --- |
| Example format | 550 | |
| Arrow IPC | 700 | `arrow-ipc` |
| Vortex | 1,450 | Vortex's array decoder |
| Lance files | 2,850 | Lance's metadata parser and decompressors |
| DuckDB files | 7,250 | `zstd` |
| Parquet | 13,800 | the `parquet` crate, for some encodings |
| Lance tables | 650 | a registered file reader |
| Delta Lake | 2,100 | a registered file reader |
| Iceberg | 2,900 | a registered file reader |
| *Shared by all of them* | *40,000* | |

*Table 2. Size of each reader, without tests, comments and blank lines.*

Parquet is the largest because it has the most encodings, and we decode most of them ourselves. More than half of its lines are in the modules that read and decode pages.

## Adding it to an engine

ScanDAL leaves threads, memory and I/O to the program it runs inside, which we call the host. The smallest host is a loop:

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

This is enough for one thread with blocking reads. An engine with more threads gives each of them a worker, and wakes them as reads complete. DuckDB's morsel-driven pipelines, DataFusion's streams on Tokio and Polars' streaming engine all run the same scan in this way. Batches are Vortex arrays, which export to Arrow. The [C API](https://github.com/spiraldb/scandal/tree/develop/crates/scandal-c) offers the same scans, filters, aggregates and table formats to engines written in other languages, and is still experimental.

The query can be as simple as a list of columns. Filters that an engine can't translate stay in the engine, and aggregates, Top-N, join filters and `UNNEST` can be handed over one at a time. Our integrations with DataFusion and DuckDB hand over nearly everything, and are 10,000 and 20,000 lines as a result. A first version needs very little of that, and can run beside the readers an engine already has until it replaces them. [Embed it in an engine](extend/engine.md) starts from the loop above.

The engine needn't speak SQL. A training loop reads shuffled rows, and knows the next few batches in advance. ScanDAL accepts several batches of row positions at once, decodes a page only once for all the batches that need it, and returns the rows in the order requested.

## Measurements

Table 3 compares whole queries in the same host, with the existing integration and with ScanDAL. Values above 1 favour ScanDAL.

| Existing integration | TPC-H SF10 | TPC-DS SF10 | ClickBench 100M |
| --- | ---: | ---: | ---: |
| Iceberg Rust, DataFusion | 11.0 | – | 6.7 |
| Lance, DataFusion | 3.5 | – | – |
| `delta-rs`, DataFusion | 3.0 | – | – |
| Lance, DuckDB | 1.9 | – | – |
| Vortex, DuckDB | 1.5 | 1.5 | 1.4 |
| Vortex, DataFusion | 1.4 | 1.4 | 1.8 |
| Parquet, DataFusion | 1.3 | 1.7 | 1.6 |
| Parquet, DuckDB | 1.1 | 1.2 | 1.5 |
| Parquet, Polars | 0.9 | – | – |

*Table 3. Speedup in elapsed time, as the geometric mean over queries, with 8 workers and files in the local page cache. Iceberg, Lance and `delta-rs` run on the DataFusion versions they support, which are older than ours.*

These are times for queries, and include the work that ScanDAL takes over from the engine, such as aggregates. Of the 824 individual comparisons behind these and one further Iceberg layout, 739 favour ScanDAL by more than 3% and 50 the existing reader. Polars' own Parquet reader won 17 of its 22 queries. TPC-DS Q72 on DuckDB takes up to 2.7 times as long with ScanDAL as without. [Benchmarks](reference/benchmarks.md) has every query and the method.

## What is shared

Because this work is done once, we can afford to take it further than one would for a single format.

- Statistics, dictionaries, Bloom filters and the bounds of a running join are judged together in one [lattice of evidence](internals/evidence.md), which records for each row whether it is in, out or undecided. Aggregates use the same verdicts: `count` and `max` come from metadata wherever that settles them, and only the remainder of the table is read.
- Optional work is chosen by its [expected cost in time](internals/cost.md), from selectivities and storage speed measured during the scan. A filter that may fail, such as a division, stays behind the condition that guards it however cheap it appears.
- [Reads are formed](internals/io.md) only when the engine can start one, so that rows already eliminated are never requested.
- Joins and Top-N [feed a scan that is already running](internals/runtime-filters.md). The keys of a join exclude pages that fall in a gap between them, as well as those outside their range. A Top-N visits the most promising files first, and can then often drop the others from their footers alone.
- Columns whose pages don't line up are still [decoded](internals/decoding.md) only once, for the union of the rows that any part of the scan needs, and where the types allow it straight into memory that the engine allocated.
- A filter on the elements of a list is applied inside the list, where late materialization happens a second time.

An improvement to any of these reaches every format in every engine. That is the main reason to share them.

ScanDAL is young, and its interfaces still change. It reads and doesn't write, its memory limit is a target, and we have measured remote storage only in simulation. [Supported engines and formats](support.md) lists what is missing. The [Quickstart](quickstart.md) covers DuckDB, DataFusion and Polars, and [Add a file format](extend/file-format.md) builds the 550-line example.
