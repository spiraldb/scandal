# How a scan runs

To answer a query, we'd like to test its filter first and then read the other columns only where rows are left. Done one step at a time, that is slow on object storage, because each step waits for bytes before the next can begin.

There is nearly always something else to do. While one part of a table waits for its bytes, another part can be filtered or decoded. So ScanDAL cuts a scan into small pieces of work, and a thread takes any piece whose bytes have arrived.

This page follows one query from the end of a file to the rows it returns. The table `orders` has one file per day on object storage.

```sql
SELECT customer, amount FROM orders
WHERE day = DATE '2026-03-14' AND status = 'refunded'
```

## Who does what

Three parties take part: the format knows the file, the host owns the machine, and ScanDAL decides what to do next.

The format's reader describes a file as a [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table."). This is a tree that says how the rows are divided, which bytes hold each column, what is known about the values and which function decodes them. The reader performs no I/O and never sees the query. If the file has an optional index, the plan says where it is and leaves open whether to read it.

The host is the program that ScanDAL runs inside, such as DuckDB or a training loop. It brings the threads, the memory and the means to read bytes. A host thread that works for a scan is called a *worker*. It does so by calling one function, `step`, again and again.

ScanDAL is the library between the two. It knows which bytes the plan offers and which columns the query needs. From that it decides what to read, what to test first and when to decode. It starts no threads and performs no reads itself.

## Stretches and pages

A column is stored in *pages*. A page is the smallest piece of a column that can be decoded on its own. The word is Parquet's, and we use it for every format. The pages of different columns rarely begin at the same rows. In `orders`, a page holds 20,000 rows of `status`, 14,000 of `customer` or 30,000 of `amount`.

A *stretch* is a range of rows in a file that is filtered together. It follows the pages of one column in the filter. Here that column is `status`, so a stretch has 20,000 rows and needs one page of `status`. The pages of the other columns can cross from one stretch into the next, as Figure 1 shows for the first two stretches of a file.

![Pages of three columns over 40,000 rows, with the rows that pass the filter](../assets/misaligned-pages-light.svg#only-light)
![Pages of three columns over 40,000 rows, with the rows that pass the filter](../assets/misaligned-pages-dark.svg#only-dark)

*Figure 1. Three groups of rows pass the filter. Two pages are needed by both stretches, and each is decoded once. The last pages of `customer` and `amount` have no rows left and are skipped.*

The second page of `customer` has rows for both stretches. If each stretch decoded the pages it needs, this one would be decoded twice. Instead the page waits until both stretches have been filtered. It is then decoded once, for the rows that either of them kept.

This is the rule to remember: **rows are filtered by stretch, and columns that are only returned are decoded by page, after the last stretch that touches the page.** If no stretch kept a row on the page, it is never decoded.

## From footer to batch

**The footer.** The host opens the scan with a list of files. For each file, the reader names a range of bytes at the end. The host fetches them, and the reader turns them into a plan.

**Statistics.** The footer also gives the smallest and largest `day` in each row group, a run of 1,000,000 rows here. In the file for 14 March both are that date and there are no nulls. Every row passes, so the column `day` is never read. In the file for another day the same statistics rule out every row, and the footer is all we read.

**The filter.** That leaves `status`, which is stored as a dictionary and one code per row. We look for `'refunded'` in the dictionary first. If it isn't there, no row of the row group can match, and we needn't look at a single code. Otherwise each stretch [tests its codes](encoded.md) and keeps a set of row positions.

**The output columns.** `customer` and `amount` may already be on their way. When a round trip is long, it can pay to request them together with `status`, before we know which rows survive ([I/O scheduling](io.md)). Even then they remain undecoded until the filter has run. Then each page is decoded for its surviving rows, or dropped.

**The batch.** Once its pages are decoded, a stretch collects its surviving rows and passes them to the host as a *batch*, a run of result rows. In Figure 1, the first stretch returns two groups of rows and the second returns one. A stretch with many survivors is divided into several batches. Unless the query asks for table order, batches leave in the order they are finished.

## While bytes are missing

Turning a footer into a plan, testing a stretch, decoding a page and assembling a batch are each a [task](../reference/glossary.md#task "One step of work, such as decoding a page or testing a condition on a stretch."). The tasks of all open files wait in one queue. A worker may parse the footer of one file and then decode a page of another.

A task never waits for bytes. If an input is missing, the task leaves a note on it saying what to run later, and the worker takes something else. When the last missing input arrives, the task returns to the queue. Fifty stretches that need the same dictionary leave fifty notes on it, and it is read and decoded once.

Reads are arranged the other way round. The host asks for one when it is able to start one:

```rust
while let Some(read) = scan.next_read(clock()) {
    let sent = clock();
    let bytes = storage.fetch(read.span());
    read.complete_timed(sent, &clock, bytes);
}
```

Only at that moment do we decide what the read contains. Ranges that lie close together can be merged. A range that nobody needs any more is skipped, and since no request was sent, there is nothing to cancel.

When a worker finds no task it can run, `step` returns `Idle`. If no work has turned up in the meantime, the host may put the thread to sleep, and we call it back when there is some.

## Limits

The example is simpler than Parquet in one respect. It assumes that all pages are known when a file is opened, as they are with our Vortex reader. The Parquet reader first describes each column of a row group as one page, and offers the smaller pages of the offset index as a [refinement](../reference/glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index."). So a stretch of a Parquet file starts out as a whole row group, which we may then divide among several workers. If few of its rows survive, we can still use the offset index to fetch only the pages that hold them.

Decoding a shared page once has a price too. In Figure 1 the first stretch can't return its rows until the second has been filtered.

Finally, the host has real work to do. It has to run the loop, wake its threads, time each read and decide whether to retry one that fails. [Embed it in an engine](../extend/engine.md) builds such a host step by step.

Source: [`format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs), [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), [`planning.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/planning.rs), [`scheduler/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/mod.rs), [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs).
