# The Idea of a Scan Engine: $M \times N \to M + N$ Leverage & How to Embed It in Query Engines

Architectural notes for a deep-dive on why scan execution should be factored out into a shared sans-IO engine rather than re-implemented $M \times N$ times.

---

## 1. The $M \times N$ Problem $\to$ $M + N$ Architecture

Query engines ($M$: DuckDB, DataFusion, ClickHouse, Spark/Trino, Postgres, CUDA) and table/file formats ($N$: Vortex, Parquet, ORC, Iceberg, custom proprietary formats) face an $M \times N$ integration tax. Re-implementing S3 range coalescing, late materialization, dynamic conjunct ordering, zone/Bloom pruning, dictionary pushdown, `OrderBuffer` + `LIMIT`, memory budgets, and work-stealing $M \times N$ times guarantees that most combinations miss critical optimizations.

`vortex-scandal` collapses $M \times N \to M + N$:
- **6 plain `dyn`-compatible format traits** (`LeafNode`, `LazyNode`, `ZoneSource`, `FieldTable`, `NestedNode`, `DeleteSource`) lowering into a **concrete `enum Plan`** (zero manual VTables).
- **3 finite physical-order drivers** (`Scan`, `SemiJoin`, `Merge`) + **`Splitter`** sharing ~85% of the core.

---

## 2. Embedding Without Friction (True Sans-IO Pull Core)

A scan engine must **never** own threads, Tokio runtimes, syscalls, or `Instant::now()`.

`vortex-scandal` exposes a pure pull-based state machine:
- Explicit `now_ns: u64` passed into `Worker::step(now_ns)`
- Declarative `IoScheduler::take_reads` / `complete`
- Epoch-checked `Waiter::register(waker)`

This lets every host engine embed `scandal` natively:
- **DuckDB**: C++ worker threads (`open: None`, `ReusableDict`).
- **DataFusion**: Async `Stream`s (`DynamicFilter` generation-bumped pruning).
- **ClickHouse**: Pull `ISource` (zero `FlightTable` / `Frontier` hangs).
- **Spark / Trino**: `Scan::splitter(plan, n)` for distributed split generation.
- **Postgres**: `RowSpace::Sparse` (ctid/visibility-aware), `CurrentResourceOwner`, `ReadStream`.
- **CUDA**: `Chunking::Aligned` eliminating nested `ChunkedArray`s.

---

## 3. Host Semantics Without Lowest-Common-Denominator Compromises

- **Property-Driven Fn Rules**: `Dict` pushdown, stat pruning, and 0-I/O aggregate summaries dispatch on semantic function properties (`is_null_strict`, `is_infallible`, `float_order`, `overflow_policy`, `nan_policy`, `empty_policy`) rather than hardcoded fn IDs, so host-defined Vortex `ScalarFn` / `AggregateFn`s work automatically.
- **Format-Specific Superpowers Preserved**:
  - **Vortex**: `ListPack`, `CanonicalSlots`, custom `VortexLayoutLowerer`s, sync `SerializedArray` decode.
  - **Parquet**: Zero-Arrow native page decoding + skipped decoding (`RowSet`), lazy UTF-8 validation on surviving dict entries, `ShreddedPack`, 3-tier Bloom-before-PageIndex waterfall.
  - **Iceberg**: Metadata-first `DELETES` (0 delete I/O on pruned files) + Puffin DV `RoaringTreemap`.
  - **ORC**: 1-RTT `StripeFooter + IndexStreams` + detached 256 KiB block cache.

---

## 4. Empirical Proof Points

- **`scandal-vortex`** beats `vortex-v1`, `vortex-v2` (`scan_file()`), and `parquet-rs` across NVMe and `s3_50ms`, reaching **`1.76B rows/s` (`5.70 ms`, `~105 GB/s` DRAM write bandwidth)** on 10M-row `clickbench_10m` with **`0.0%` frontier wait** and **`0.2%–2.6%` NVMe I/O wait** (`1–8T`), plus **`54.35 ms` 1-GET** S3 on `wide_1k`.
- **`scandal-parquet`** sweeps `parquet-rs` **12/12** across NVMe and `s3_50ms`, achieving **`35.3×` fewer S3 GETs (`106 -> 3`)** and **`8.22×` faster NVMe** on `clickbench_like`, **`10.29×` 1T->16T scaling (`10.62 ms` = `941.6M rows/s`, `12.10×` faster than `parquet-rs`)** on 10M-row `cb10m_proj`, and **`10.19×` 1T->16T scaling (`16.65 ms`, `14.89×` faster than `parquet-rs`)** on 10M-row `cb10m_like` at `98.4%` CPU / `0.0%` frontier wait.
