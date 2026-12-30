# The scan as a component

Analytical database systems have been coming apart into pieces that can be shared [1]. Arrow is a common representation in memory and Parquet a common one on disk. DuckDB, DataFusion and Velox are execution engines that other systems embed. The *scan*, which turns stored files into the rows and columns that a query asked for, has not been separated in the same way. It is divided between a format's library and an engine's reader, and written again for each pair of the two.

ScanDAL, the scanning data access layer, is a scan engine built as a component of its own. Formats describe what is stored. Host systems supply threads, memory and I/O. ScanDAL decides what to read, in which order, and how much of the query can be answered without reading at all. The same core runs in DataFusion, DuckDB and Polars, and reads Parquet, Vortex, Lance, DuckDB and Arrow files as well as Iceberg, Delta and Lance tables.

## Where the scan belongs

Take a table `orders` in Parquet on an object store, and a query for the `customer` and `amount` of every order whose `status` is `'refunded'`. A row group carries a Bloom filter on `status`. Fetching it costs a request and may eliminate the row group. Whether that is a good trade depends on the size and position of the filter, which the file records, on the columns that would otherwise be read, which the query determines, and on the latency of the store and the requests already in flight, which can be observed only while the scan runs. Most decisions in a scan have this structure.

| Decision | The format knows | The query determines | The running scan observes |
| --- | --- | --- | --- |
| Fetch a Bloom filter or page index | its size and the rows it covers | the predicate, the other columns | latency, how often it has helped |
| Order the filters | column sizes and encodings | which predicates may fail | selectivity, CPU per row |
| Fetch a projected column early | page sizes | the projection | latency, selectivity, reads in flight |
| Read through a gap between ranges | offsets | the columns wanted | latency and throughput |
| Decode a page or discard it | page boundaries | bounds from joins and Top-N | rows already eliminated |

*Table 1. The information behind five scan decisions.*

A format library sees the first of these columns and an engine sees the second. Neither is in a good position to act on all three, so the decisions tend to become fixed rules in a reader, or options that its caller is left to set. The effort that goes into them accrues to one format in one engine. This is a particular burden on new formats. A better encoding has to compete with Parquet, and also with ten years of work on Parquet readers.

The authors of AnyBlox [2] describe the same N × M problem for decoders, and solve it by shipping WebAssembly decoders with the data. Filtering rows is deliberately outside their interface. We are concerned with that other half: given that a page can be decoded, whether it should be, and when.

## Formats as descriptions

A format in ScanDAL lowers a file to a *plan*. The plan is a tree that records which byte ranges make up each column, which statistics and indexes are available, where a column can be divided, and how to decode a page once its bytes have arrived. In code, a page is one expression:

```rust
ColumnPlan::array(rows, dtype, span, |bytes| decode(bytes))
```

It names the bytes and the function that turns them into an array. It doesn't say when the page is read, or whether it is. Footers and page indexes are expressed the same way, as values computed from bytes, so a format contains no I/O, no asynchronous code, no cache and no filter evaluation.

Because a plan is data, plans compose. A snapshot of an Iceberg table is a plan whose children are the plans of its data files, with deletes attached. The children may be Parquet or Vortex, and no code exists for the combination.

The interface keeps readers small. Our example format has dictionaries, nullable strings, lists and page indexes, and its reader is about 600 lines of Rust. The Vortex reader is about 1,600 lines on top of Vortex's own decoders. Parquet takes nearly 16,000, more than half of them page decoding. Each receives the whole scan engine in return. [Add a file format](extend/file-format.md) develops the small one step by step.

## Hosts with little in common

ScanDAL starts no threads, performs no I/O and doesn't read a clock. The host advances a scan by calling `step` on a worker, and asks for the next read whenever it is able to start one.

```mermaid
flowchart LR
    F["Formats and tables"] -->|"plans"| S["ScanDAL"]
    H["Host"] -->|"threads, memory, completed reads"| S
    S -->|"reads to perform, batches"| H
```

This is enough for systems that disagree about nearly everything else. DuckDB steps its workers from the threads of a morsel-driven pipeline [3]. DataFusion polls them as streams on Tokio. Polars pulls Arrow batches from blocking threads. An engine that is being written today can adopt ScanDAL as a single table source and begin with every format above; [Embed it in an engine](extend/engine.md) shows a complete host.

Nor does the interface presume SQL. A training job that draws shuffled batches from a dataset larger than memory has no joins and no optimizer, yet it faces the problems of a scan: small scattered requests, large encoded pages, and storage with latency. It also has something most queries lack, since the sampler knows which rows the next batches will need. ScanDAL's `Gather` accepts batches of row positions announced in advance, and uses them to merge reads and to decode a shared page once for all the batches that touch it. Our database adapters already depend on it, because fetching wide columns for the rows that survive a join is the same operation. A PyTorch loader built on it is a natural next host, and one we have yet to write.

## What accumulates

A technique implemented in the scan engine is available to every format in every host. Some of these are well known and rarely found together in one reader: late materialization, dictionary-aware filtering, aggregates answered from statistics. Others become possible because one component sees all three columns of Table 1.

- Statistics, Bloom filters, dictionaries and join bounds are all reduced to one [lattice of evidence](internals/evidence.md), a verdict of *in*, *out* or *maybe* on a range of rows. A new kind of statistic or index joins the others without a rule of its own.
- Every optional step has a [price in time](internals/cost.md), computed from the storage and selectivities measured so far. There is no selectivity threshold at which to consult an index, and no configuration for S3.
- [Reads are formed](internals/io.md) at the moment the host can start one, so demand that a filter has removed never becomes a request.
- [Runtime filters](internals/runtime-filters.md) take effect on files, pages and rows of a scan that is already under way.

## Results

Table 2 compares ScanDAL with the reader that each engine otherwise uses, on local NVMe with 8 workers. Values above 1 favour ScanDAL.

| Suite | Host | Parquet | Vortex |
| --- | --- | ---: | ---: |
| TPC-H SF10 | DataFusion | 1.29 | 1.37 |
| | DuckDB | 1.09 | 1.48 |
| | Polars | 0.76 | – |
| TPC-DS SF10 | DataFusion | 1.69 | 1.40 |
| | DuckDB | 1.17 | 1.51 |
| ClickBench, 100M rows | DataFusion | 1.45 | 1.71 |
| | DuckDB | 1.31 | 1.41 |

*Table 2. Speedup in elapsed time, as the geometric mean over the queries of each suite.*

DuckDB's Parquet reader is a strong baseline, and the margin over it is correspondingly small. Polars is faster with its own reader. Individual queries also lose, the worst being TPC-DS Q72 on DuckDB at 0.41. Our measurements of remote reads use a simulated object store, and we haven't yet repeated them against a real one. [Benchmarks](reference/benchmarks.md) has the method and every query.

## Where this leads

ScanDAL is young. It only reads, its interfaces still change, and its memory budget is a target rather than a guarantee. If the scan is a sound place to divide the stack, though, several things that are now hard should become ordinary.

An index could live beside immutable files instead of inside them. The scan already accepts an index bound to a snapshot as one more source of evidence, so a text or vector index could be added to existing Parquet without rewriting it, and used by every engine. A scan also knows which statistics repaid the cost of reading them, which is what a writer would want to know when choosing a layout for the next file. Work on sharing scans between concurrent queries [4] could be taken up in one place, for engines that have never heard of each other. And with decoders that travel with the data, as in AnyBlox and F3 [5], a format invented tomorrow might be read well by a system released today.

None of these exist yet. They seem to us good reasons to give the scan an interface of its own.

To try it, begin with the [Quickstart](quickstart.md). To see how it works, begin with [How a scan runs](internals/overview.md).

---

[1] P. Pedreira et al. [The Composable Data Management System Manifesto](https://doi.org/10.14778/3603581.3603604). PVLDB 16(10), 2023.<br>
[2] M. Gienieczko et al. [AnyBlox: A Framework for Self-Decoding Datasets](https://doi.org/10.14778/3749646.3749672). PVLDB 18(11), 2025.<br>
[3] V. Leis et al. [Morsel-Driven Parallelism](https://doi.org/10.1145/2588555.2610507). SIGMOD 2014.<br>
[4] M. Świtakowski, P. Boncz, M. Zukowski. [From Cooperative Scans to Predictive Buffer Management](https://doi.org/10.14778/2367502.2367515). PVLDB 5(12), 2012.<br>
[5] X. Zeng et al. [F3: The Open-Source Data File Format for the Future](https://doi.org/10.1145/3749163). Proc. ACM Manag. Data 3(4), 2025.
