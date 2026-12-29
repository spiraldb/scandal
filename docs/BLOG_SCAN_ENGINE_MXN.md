# Turning N × M Readers into N + M with a Shared Scan Engine

Notes on why ScanDAL factors columnar scan execution into one sans-I/O core shared by query engines and storage formats.

## 1. The N × M problem

Query engines (such as DataFusion, DuckDB, and Polars) and file or table formats (such as Parquet, Vortex, Lance, Delta Lake, Iceberg, `.duckdb`, and Arrow IPC) face an N × M integration tax. Rebuilding range coalescing, late materialization, predicate ordering, zone and Bloom pruning, dictionary pushdown, list and `UNNEST` pushdown, `LIMIT` and Top-N, memory backpressure, and work distribution for every engine and format pair leaves secondary readers missing core optimizations.

ScanDAL replaces N × M pairs with N + M adapters:

- Each file or table format implements `FileFormat` or `TableFormat` and lowers its physical layout, `Cell<T>` metadata dependencies, `Codec` decoders, and `Evidence` hooks into one immutable `Plan` tree.
- Each query engine implements one host adapter that loads metadata with `seam::Load`, lowers queries into `Query`, steps `Worker` seats, pulls `Read` tokens via `Scan::next_read`, and exports batches.
- Table formats (`scandal-delta`, `scandal-iceberg`, `scandal-lance-table`) compose over the same `Formats` registry of file readers, so mixed-format tables run through one engine.

## 2. Sans-I/O embedding

ScanDAL spawns no threads, async tasks, timers, or runtimes and performs no syscalls. Hosts supply monotonic nanosecond timestamps and drive two loops:

- **Compute:** host threads or async tasks call `Worker::step(now)` and receive `Output(Batch)`, `Continue`, `Idle`, or `Done`.
- **I/O:** storage workers call `Scan::next_read(now)` only when ready to start a read, and settle each linear `Read` token once via `complete_timed(sent, now, result)` (or drop it to return still-wanted spans).

This fits distinct host runtimes without changing the core:

- **Apache DataFusion 56 (`scandal-datafusion`):** output partitions poll one shared `Scan`, local reads use Linux inline `NOWAIT` reads plus Tokio blocking workers, and remote reads run as `object_store` futures with `If-Match` checks.
- **DuckDB v2.0 (`scandal-duckdb`):** pipeline workers own `Worker` seats across callbacks, run local reads inline through DuckDB's `FileSystem`, dispatch remote reads onto `AsyncPool`, and export Vortex arrays directly to DuckDB `DataChunk`s.
- **Python Polars 2.2 (`scandal-polars`, `python/scandal`):** a shared worker pool runs scans off the GIL and transfers ordered Arrow batches through the Arrow C Data Interface.

## 3. Host semantics and format capabilities

- **Host-exact expressions:** ScanDAL executes open Vortex `ScalarFn` and `AggregateFn` trees bound to the host's types, nullability, overflow behavior, and `FloatOrder`. Fallible expressions stay behind their guards. Exact filters belong to ScanDAL alone; dynamic join bounds and Top-N cutoffs travel as monotone, infallible `Advice`.
- **Format-native strengths preserved:** Parquet exposes page-index refinements, Bloom filters, `sorting_columns`, shared dictionaries, typed page decoding, and nested Dremel structures. Vortex exposes zoned layouts, per-encoding cuts, 64-byte alignment, and exact sums. Lance exposes V2.1/V2.2 `MiniBlock`, `FullZip`, `Constant`, flat `BlobLayout`, arbitrary nested structs/lists/maps, and subfield validity across fragment files. Delta Lake, Iceberg, and Lance tables expose partition pruning, schema evolution, and deletion masks without renumbering physical addresses.
- **Storage-aware pricing:** `scandal_core::Link` fits round-trip latency and bandwidth live from host read completions. One nanosecond cost model governs gap coalescing, predicate order, optional proof lookups, coarse-to-fine refinement, and speculative read-ahead across local disks and high-latency object stores.

## 4. References

- Prammer, Zeng, Meng, McKinney, Zhang, Pavlo, Patel (CIDR 2025), [*Towards Functional Decomposition of Storage Formats*](https://db.cs.cmu.edu/papers/2025/p19-prammer.pdf).
- Zeng et al. (VLDB 2023), *Empirical Evaluation of Columnar Storage Formats*.
- Lamb et al. (SIGMOD 2024), *Apache DataFusion*; Raasveldt & Mühleisen (SIGMOD 2019), *DuckDB*; Pedreira et al. (VLDB 2022), *Velox*.
- Abadi et al. (ICDE 2007), *Materialization Strategies in a Column-Oriented DBMS*.
- Leis, Boncz, Kemper, Neumann (SIGMOD 2014), *Morsel-Driven Parallelism*; Melnik et al. (VLDB 2010), *Dremel*.
- Kuschewski et al. (SIGMOD 2023), *BtrBlocks*; Afroozeh et al. (SIGMOD 2024), *ALP*; Boncz et al. (VLDB 2020), *FSST*.
