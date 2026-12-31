# How a scan runs

A scan has few real dependencies. A footer has to be read before the pages it describes. Bytes have to arrive before they can be decoded. A filter has to finish before we know which rows to return, and a `LIMIT` or an ordered result ties the files together at the end. Everything else can happen in any order, across columns and across files.

The usual pipeline fixes far more than that. It reads the footer, prunes, filters and fetches the remaining columns, one row group after another, and on object storage each of these steps can wait for a round trip. ScanDAL keeps only the real dependencies. It leaves every other choice open until a thread or a read slot is free, and then decides from what it has measured so far.

## Format, host and ScanDAL

Deciding late requires that nobody else has decided already. A reader that performs its own I/O has fixed the order of its reads, and one that starts its own threads has fixed how the work is divided. So the work is split among three parties, each of which knows something the others don't.

The **format** knows the file. Its reader describes it as a [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table."), a tree that says how the rows are divided, which bytes hold each column, what is known about the values and which function decodes them. The reader of a file performs no I/O and never sees the query. If there is an optional index, the plan says where it is and leaves open whether to read it.

The **host** owns the machine. It is the program that ScanDAL runs inside, such as DuckDB or a training loop, and it brings the threads, the memory and the means to read bytes. A host thread that works for a scan is called a *worker*.

**ScanDAL** knows the query, the plan and how both have behaved so far. It decides what to read, what to test first and when to decode. It starts no threads and performs no reads itself.

## Pages and stretches

A column is stored in *pages*. A page is a run of values in a column that is decoded together. The word is Parquet's, and we use it for every format. Most formats choose page boundaries for each column separately, so the pages of different columns need not begin at the same row.

A filter needs a unit of its own. A *stretch* is a range of rows that is filtered together. Stretches start out as the pages of one column in the filter, the one with the fewest pages, and we may divide them further to occupy more workers. The pages of all other columns may cross from one stretch into the next.

![Pages of three columns over 40,000 rows, with the rows that pass the filter](../assets/misaligned-pages-light.svg#only-light)
![Pages of three columns over 40,000 rows, with the rows that pass the filter](../assets/misaligned-pages-dark.svg#only-dark)

*Figure 1. Two stretches follow the pages of `status`, the column in the filter. `customer` and `amount` are only returned. Pages that both stretches need are decoded once, and pages without surviving rows are skipped.*

If each stretch decoded the pages it touches, a page that crosses a boundary would be decoded several times. Aligning the stretches with every column could leave only the row group as a unit, and nothing could be returned before all of it was filtered. We take a third way: **rows are filtered by stretch, and columns that are only returned are decoded by page, after the last stretch that touches the page.** The stretches then share one decoded result, for the rows that any of them kept. If none kept a row, it isn't decoded.

This is late materialization with two units instead of one. It costs some delay, since a finished stretch may have to wait for its neighbour before it can return its rows. Those rows leave as a *batch*, a run of result rows handed to the host at once.

## Tasks and their inputs

Parsing a footer, testing a stretch, decoding a page and assembling a batch are each a [task](../reference/glossary.md#task "One step of work, such as decoding a page or testing a condition on a stretch."). A task depends only on its inputs, which are ranges of bytes, decoded pages or the results of a filter.

```mermaid
flowchart LR
    F["parse footer"] --> S1["filter stretch 1"]
    F --> S2["filter stretch 2"]
    S1 --> C1["decode customer, page 1"]
    S1 --> C2["decode customer, page 2"]
    S2 --> C2
    C1 --> B1["batch 1"]
    C2 --> B1
    C2 --> B2["batch 2"]
```

*Figure 2. The dependencies of two stretches and one returned column. Reads are left out.*

What the graph leaves out matters as much as what it shows. The tasks of different files don't wait for each other, so one file can be decoded while another is being opened. Nor does a read have to wait for a filter once its range is known. The bytes of `customer` may be fetched before we know which rows survive. That can be wasteful, but it is never wrong, and whether it pays is a question of [cost](cost.md). The same holds for facts such as statistics and Bloom filters. They can settle a stretch without a test, and they may arrive early, late or not at all ([The evidence lattice](evidence.md)).

Tasks whose inputs have arrived wait in one queue for all open files. A host thread calls `step`, which runs one of them or hands over a finished batch, and returns. A task never holds its thread while it waits for bytes. When an input is missing, it leaves a note there and gives the thread back, and the arrival of the last input returns it to the queue. An input that many tasks need, such as a dictionary, collects many notes and is produced once.

## Reads

Between the moment a task asks for bytes and the moment the storage can take another request, a scan may learn that it doesn't need them. So we keep a list of wanted ranges, and form a read only when the host asks for one:

```rust
while let Some(read) = scan.next_read(clock()) {
    let sent = clock();
    let bytes = storage.fetch(read.span());
    read.complete_timed(sent, &clock, bytes);
}
```

At that moment we choose a range and may merge it with others nearby. Normally we follow their order in the file, and when read slots or memory run short, work that is already waiting goes first. A range that nobody needs any more is skipped, and since no request was sent, there is nothing to cancel. The time each read took goes into our estimate of the storage, on which the next decisions rest ([I/O scheduling](io.md)).

## Limits

The boundaries of stretches are drawn when a file is opened, from the pages known by then. The Vortex reader finds them in the footer. The Parquet reader normally describes each column of a row group as one page, and offers the smaller pages of the offset index as a [refinement](../reference/glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index."). So a stretch of a Parquet file starts out as a whole row group, which we may then divide among several workers. The offset index can still save reads once the filter has run, by fetching only the pages that hold surviving rows.

Leaving threads and I/O to the host makes the host do real work. It has to run the loop, wake its threads, time each read and decide whether to retry one that fails. [Embed it in an engine](../extend/engine.md) shows what that takes.

Source: [`format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs), [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), [`planning.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/planning.rs), [`scheduler/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/mod.rs), [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs).
