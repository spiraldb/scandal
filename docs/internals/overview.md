# How a scan runs

Reading a footer, filtering, and fetching remaining columns in series stalls object storage on round trips when independent work is already ready. In ScanDAL, we keep only the dependencies that correctness requires. A footer must be read before the pages it describes, a filter must finish before we know which rows to return, and a `LIMIT` or ordered result ties files together at the end. Everything else is decided when a worker or read slot is free, from what the scan has measured so far.

## Separating description from execution

A file format describes a file as a [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table."), a tree that names how rows are divided, which bytes hold each column, what facts are known about their values, and which function decodes them. An optional index appears only as a byte range, and the format performs no I/O and never sees the query.

The [host](../reference/glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") is the program ScanDAL runs inside, such as DuckDB or a training loop. It supplies threads, memory, and reads, stepping the scan through a [worker](../reference/glossary.md#worker "A mutable handle through which a host thread or async task claims a seat and steps a scan. It can move between threads between steps.") handle.

ScanDAL sits between the format and the host with the query, the plan, and what the scan has measured. It starts no threads and issues no reads itself. It decides what to read, what to test first, and when to decode.

## Stretches and pages

A *page* is a run of values in one column that is decoded together. Because formats choose page boundaries independently per column, pages of different columns need not begin at the same row.

A [stretch](../reference/glossary.md#stretch "A range of rows in a file that is filtered together.") is a range of rows filtered together. Stretches begin as the pages of the filter column with the fewest pages. An unfiltered scan falls back to whichever column has the fewest pages, or to the whole file or row group when no column exposes a page grid. When workers have spare capacity, we split a stretch's row range so several workers can filter and assemble pieces in parallel. Splitting divides only row work, leaving the underlying physical pages whole and shared across the pieces.

Decoding every touched page per stretch would decode crossing pages repeatedly, while aligning stretches across all columns would often leave only the whole row group and delay every output until it finished. Instead, rows are filtered by stretch, and columns that are only returned are decoded by page after the last stretch touching that page finishes. Overlapping stretches combine their selections and share the retained decoded page, while a page with no surviving rows is skipped. Under memory pressure, a speculative decoded page can be discarded and decoded again, so decoders must be repeatable ([Memory management](memory.md)).

A stretch that finishes early waits for neighbours that share its output pages before those pages are decoded. Only then can we assemble its rows into a *batch*, a run of result rows handed to the host at once.

![Pages of three columns over 40,000 rows, with the rows that pass the filter](../assets/misaligned-pages-light.svg#only-light)
![Pages of three columns over 40,000 rows, with the rows that pass the filter](../assets/misaligned-pages-dark.svg#only-dark)

*Figure 1. Two stretches follow `status` while `customer` and `amount` are only returned. Stretch 1 waits for stretch 2 before the shared `customer` and `amount` pages are decoded once for both stretches when memory allows.*

## Tasks

Parsing a footer, testing a stretch, decoding a page, and assembling a batch are each a [task](../reference/glossary.md#task "One step of work, such as decoding a page or testing a condition on a stretch."). A task waits only for its own inputs: byte ranges, decoded pages, and filter results. Tasks from different files run concurrently.

A read whose byte range is known need not wait for a filter. Fetching early can waste bandwidth if no rows survive, yet it never changes the result. Whether it pays is a question of [cost](cost.md). Optional [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") such as statistics and Bloom filters can settle a stretch without reading or testing its filter column, and they may arrive early, late, or never ([The evidence lattice](evidence.md)).

```mermaid
flowchart LR
    rf["Read footer"] --> pf["Parse footer"]
    pf --> rc["Read filter column"]
    pf --> rp["Read other columns"]
    pf --> ev["Optional facts"]
    rc -->|"unresolved rows"| ts["Test stretch"]
    ts --> sel["Stretch selection"]
    ev -.->|"proved rows"| sel
    sel --> dp["Decode page"]
    rp --> dp
    sel --> ab["Assemble batch"]
    dp --> ab
```

*Figure 2. Task dependencies within a file. Solid arrows are required input dependencies. The dashed arrow is optional evidence that can settle rows without reading or testing the filter column.*

Ready tasks from all open files share one queue. A worker calls `step`, runs one task or receives a finished batch, and returns without ever blocking on I/O. A task missing an input registers itself on that input and re-enters the queue when the last dependency lands. When several tasks need the same input, such as a dictionary, it is produced once while retained in scope ([Plans](plans.md)).

## Forming reads late

Wanted byte ranges wait in a list, and ScanDAL forms a read only when the host asks for one. Between a task requesting bytes and storage having room to fetch them, filters or a `LIMIT` may eliminate those rows. Unneeded ranges are skipped before issue, so nothing has to be cancelled.

When the host asks for a read, ScanDAL picks a range and may merge nearby ranges into one request. It normally picks in file order, switching to ranges for waiting work first when read slots or memory run short. Each completed read's measured duration updates our [estimate of the storage](io.md). The [host API reference](../reference/host-api.md) specifies how a host drives workers, reads, wakeups, and shutdown, with runnable loops in [Embed it in an engine](../extend/engine.md).

## Limits

Stretch boundaries are drawn when a file opens, from the pages known then. The Vortex reader finds them in the footer. The Parquet reader describes each column of a row group as one page and offers the smaller pages of the offset index as a [refinement](../reference/glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index."). A Parquet stretch therefore starts as a row group, possibly split among workers. After filtering, the offset index can still save reads by fetching only pages with surviving rows.

ScanDAL relies on the host to drive worker loops, wake threads, time reads, and retry failed storage requests ([Host API](../reference/host-api.md)).

Source: [`format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs), [`scan/host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), [`execution/evaluation/planning.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/planning.rs), [`execution/evaluation/scheduler/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/mod.rs), [`work/mod.rs`](https://github.com/spiraldb/scandal-core/src/work/mod.rs).
