# How a scan runs

Most file readers run a fixed sequence. They read the footer, then prune, filter, and fetch the remaining columns for one row group after another. On object storage, each stage can wait for a round trip. Putting those stages in series stalls reads and decoding that could already run.

In ScanDAL, we drop that sequence and keep only the order the work depends on. A footer must be read before the pages it describes. A filter must finish before we know which rows to return, though other columns can be fetched earlier. Files can be opened and decoded at the same time, and a `LIMIT` or an ordered result ties them together at the end. We decide the rest when a thread or a read slot is free, from what the scan has measured so far.

## Separating description from execution

We split a scan across the format, the host, and ScanDAL to keep read order and work division open. A reader that performs its own I/O has already fixed the order of reads. One that starts its own threads has already fixed how work is divided.

A file format describes a file as a [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table."). A plan is a tree that says how rows are divided, which bytes hold each column, what is known about their values, and which function decodes them. An optional index is described by its byte location, and the format leaves open whether to read it. The reader of a file performs no I/O and never sees the query.

The [host](../reference/glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") is the program ScanDAL runs inside, such as DuckDB or a training loop. It supplies threads, memory, and a way to read bytes. A host thread working for a scan is a *worker*.

ScanDAL sits between them with the query, the plan, and what the scan has measured. It decides what to read, what to test first, and when to decode. It starts no threads and performs no reads.

## Stretches and pages

A *page* is a run of values in one column that is decoded together. Most formats choose page boundaries independently per column, so pages of different columns need not begin at the same row.

A [stretch](../reference/glossary.md#stretch "A range of rows in a file that is filtered together.") is a range of rows that we filter together. Stretches begin as the pages of the filter column with the fewest pages. We may divide them further to occupy more workers. Pages of other columns often cross stretch boundaries.

If each stretch decoded every page it touched, a crossing page would be decoded several times. If instead stretches had to align with every column, often only the row group would remain as a unit. Nothing could then be returned until the whole row group had been filtered.

Rows are filtered by stretch. Columns that are only returned are decoded by page, after the last stretch touching the page has finished. Those stretches share one decoded result for the rows any of them kept, and a page with no surviving rows is skipped.

A stretch that finishes early may have to wait for its neighbour before the pages they share are decoded. Only then can we assemble its rows into a *batch*, a run of result rows handed to the host at once.

![Pages of three columns over 40,000 rows, with the rows that pass the filter](../assets/misaligned-pages-light.svg#only-light)
![Pages of three columns over 40,000 rows, with the rows that pass the filter](../assets/misaligned-pages-dark.svg#only-dark)

*Figure 1. Two stretches follow the pages of `status`, while `customer` and `amount` are only returned. A `customer` page and an `amount` page cross both stretches. Each is decoded once, after both stretches are filtered. Pages without surviving rows aren't decoded.*

## Tasks

Parsing a footer, testing a stretch, decoding a page, and assembling a batch are each a [task](../reference/glossary.md#task "One step of work, such as decoding a page or testing a condition on a stretch."). A task depends only on its inputs: byte ranges, decoded pages, and filter results. Tasks of different files can run at the same time.

Only correctness dependencies belong in the graph. A read whose byte range is known need not wait for a filter. Fetching early can waste a read if no rows survive, but it is never wrong; whether it pays is a question of [cost](cost.md). Statistics and Bloom filters can settle a stretch without a test, and they may arrive early, late, or never ([The evidence lattice](evidence.md)).

```mermaid
flowchart LR
    rf["Read footer"] --> pf["Parse footer"]
    pf --> rc["Read filter column"]
    pf --> rp["Read other columns"]
    rc --> ts["Test stretch"]
    ev["Statistics or Bloom filter"] -.-> ts
    ts --> dp["Decode page"]
    rp --> dp
    ts --> ab["Assemble batch"]
    dp --> ab
```

*Figure 2. Task dependencies within a file. Solid arrows are required inputs; the dashed arrow is optional evidence that can settle a stretch without a test.*

Tasks whose inputs have arrived wait in one queue for all open files. A worker calls `step`, which runs one task or hands over a finished batch, and returns. A task never holds its thread while waiting for bytes. It leaves a note at the missing input, and the last arrival puts it back in the queue. When several tasks need the same input, such as a dictionary, it is produced once.

## Forming reads late

We keep wanted byte ranges in a list and form a read only when the host asks. Between a task asking for bytes and storage having room for a request, the scan may learn it no longer needs them. Ranges nobody needs any more are skipped, so there is nothing to cancel.

When the host asks for a read, we choose a range and may merge it with nearby ones into a single request. Normally we pick in file order. When read slots or memory run short, we pick ranges for waiting work first.

```rust
while let Some(read) = scan.next_read(clock()) {
    let sent = clock();
    let bytes = storage.fetch(read.span());
    read.complete_timed(sent, &clock, bytes);
}
```

The measured time updates our [estimate of the storage](io.md).

## Limits

Stretch boundaries are drawn at open, from the pages known then. The Vortex reader finds them in the footer. The Parquet reader normally describes each column of a row group as one page, and offers the smaller pages of the offset index as a finer layout, called a [refinement](../reference/glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index."). A Parquet stretch therefore starts as a row group, possibly divided among workers. After the filter, the offset index can still save reads by fetching only pages with surviving rows.

The host must run the loop, wake threads, time reads, and decide on retries ([Embed it in an engine](../extend/engine.md)).

Source: [`format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs), [`scan/host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), [`execution/evaluation/planning.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/planning.rs), [`execution/evaluation/scheduler/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/mod.rs), [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs).
