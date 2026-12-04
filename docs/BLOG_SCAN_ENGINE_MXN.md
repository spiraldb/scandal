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

- **Single-Query Mixed-Format Proof (`S7`)**: Verified in `tests/mixed_format_s7.rs` — ONE `scandal::Scan` over a `Plan::Concat` uniting a real Vortex file + a real Parquet file + an Iceberg `Plan::Deleted` (`PosDeleteSource`) child + an ORC `Plan::Zoned(OrcRowIndexZoneSource)` child, plus cross-engine `SumAccumulator` policy divergence (`DuckDB`, `Spark ANSI`, `ClickHouse`).
- **Rung-2 Fault Blast Radius (`S8`)**: Over real loopback TCP/HTTP/1.1 `Range:` with `reset_peer_every_n=7`, `IoIntent::Announce` + `CoalesceConfig::object_store()` + 1-RTT `Suffix` open cut exposed network round-trips, yielding **`10.7×–16×` fewer total retries** (`53×` fewer on `clickbench_like`) and **`3.69×–5.17×` faster** wall time than `parquet-rs` / `vortex-v1`.
- **Driver 2 (`SemiJoin`) Sorted-File E2E**: Verified in `tests/semi_join_e2e.rs` — probes `vortex.alp` (`-0.0` patches), `vortex.fsst` (sparse scalar pivot + `BoundedMax`), `vortex.runend` descending, `vortex.dict`, and `FoR`/`BitPacked` directly, skipping up to **`81.3%` of zones**, **`4.25×` GETs**, and **`5.85×` bytes** vs a full scan, with 2-run overlapping `KeyOrdered` support.
- **Driver 3 (`Merge` LSM Compaction / MoR) E2E**: Verified in `tests/merge_e2e.rs` — `6/10` 0-decode `PassthroughZone`s, **`2.75×` fewer GETs (`12` vs `33`)** and **`6.56×` fewer bytes (`111.6 KB` vs `731.9 KB`)** under `LastWriteWins` late payload skipping, plus `KeepAll` and `Combine(SumNumeric / LatestNonNull)`.
- **Distributed `Splitter` (`Scan::splitter(plan, target_splits)`) for Spark / Trino / Ray (`#250`)**:
  - Verified in `tests/splitter_e2e.rs` (`6/6` E2E): balances `5.8×` skewed mixed Vortex + Parquet files into exact `2,000`-row splits (bit-identical to unsplit `Scan`), prunes dead files/RowGroups via `Blueprint` (`0` scan GETs on pruned files), enforces `R7` delete-after-prune (`0` `fetch_deleted` calls on pruned files), supports `LazyExpansion::MinimalHierarchy` (`0` child shard expansions), and ships wire-serializable `SplitDescriptor { source_id, row_range, prefetched_meta }` so remote workers open Vortex & Parquet splits with **`0` remote metadata/footer GETs**.
- **100.0% Zero-Arrow `formats/parquet` (`#254`)**: Native Dremel `ShreddedPack` (RLE-direct `rep_levels -> offsets`, $O(\text{runs})$ `def_levels`, `ColumnCache` `misses=1 / hits=49` sharing) achieves **`0.81 ms` @ 8T (`24.7B elems/s`, `37.8×` faster than `parquet-rs`)** on `statpopgen_5k`, **`0.04 ms` NVMe / `52.34 ms` 1-GET S3** on 0-I/O `lineitem_agg`, and **14/14 undefeated Head-to-Head wins**.
- **5th Format on the Shared Core — PostgreSQL `RowSpace::Sparse` (`#264`/`#265`)**:
  - Verified in `formats/postgres/mod.rs` (`stride = 225`): models each 8 KiB heap page as `Plan::Deleted(PgPageDeleteSource)` (skipping `Unused`/`LP_REDIRECT`/`LP_DEAD` TIDs) wrapping `Plan::Struct(PgHeapPageTable)` with separate `PgIdLeaf` and post-filter lazy `PgToastValLeaf` (`detoast_calls == 1`). `RowSpace::Sparse` rejects `BrinZoneSource`'s `ExactCount(450)` even when `all_visible == true`, counting exact `2` live tuples (`R8`), while BRIN `BoundedMin`/`Max` prunes dead pages in `0` page reads.
- **Property-Driven Host `ScalarFnProperties` / `AggregateFnProperties` (`#266`)**:
  - Verified in `tests/custom_host_fns.rs` (`3/3`): `DictPushdownCompiler`, `FalsifyExpr`/`SatisfyExpr`, two-stage `LeasePhase::DictValues -> DictCodes`, and `ScanAggState` dispatch purely on `is_null_strict()`, `is_infallible()`, `stat_falsify`/`stat_satisfy`, and `can_answer_from_stats` (zero hardcoded fn IDs). `DuckDbCheckedDiv` (fallible) is rejected from `Dict` pushdown; `ClickHouseAsciiLowerEq` (null-strict + infallible) pushes onto `Dict::values` with `0` `codes` GETs on `all_false`; `DuckDbTotalOrderMax` answers in `0` leaf GETs when `nan_count == Some(0)` and falls back per-zone when `nan_count == None`.
- **Parquet Driver 2 (`SemiJoin`) — 0 Edits to `semi_join/*` (`#270`)**:
  - Verified in `tests/parquet_semi_join_e2e.rs` (`4/4` E2E): `ParquetPlanBuilder::open_semi_join` + `ParquetColumnChunk::probe_sorted` plugged directly into `SemiJoin` with **0 edits to `semi_join/*`**, cutting GETs up to **`5.50×` (`6` vs `33`)** and bytes up to **`6.04×` (`26.6 KB` vs `160.6 KB`)** across `PLAIN`, `DELTA_V2`, `RLE_DICTIONARY`, `Int64`, `Float64 (±0.0)`, `Utf8 (>80B)`, `Descending`, and multi-run `KeyOrdered`.
- **Tier-2 Extreme-Scale Validation (`#274`)**:
  - `wide_10k` (`10,000` cols, $K=5$): `0` FlatBuffers errors, `1.37×` faster (`scandal-pq` `3.80 ms`), `1.41×` fewer S3 bytes (`scandal-vortex`).
  - `polarsignals_nested` (`List<Struct<List<i64>>>`): `4.18×` faster NVMe (`1.11 ms`), `3.93×` faster & `9×` fewer S3 GETs (`2` vs `18`).
  - `lineitem_sf1` (`6M` rows): **`5.49B rows/s`** (`1.09 ms`) on `sf1_proj` (`scandal-vortex`), **`42.4×`** NVMe / **`21.5×` fewer S3 GETs** on `sf1_flt` (`scandal-pq`), and **`128.8×` NVMe / `358×` fewer S3 bytes** on 0-I/O `sf1_agg`.
- **Phase 3 Host Engine Embedding Kit (`crates/scandal/src/host/`, `#285`/`#290`)**:
  - `RecordBatchStream` (DataFusion `SendableRecordBatchStream` shape), `SyncPullScanner` (DuckDB/ClickHouse pull shape), and lock-free generation-stamped `DynamicFilter` (`AtomicU64` + `ArcSwap`, `0` locks / `0` RMWs on steady-state morsels) pruning **`88.9%` (`8/9`)** of remaining Vortex AND Parquet zones mid-scan with **`0` extra leaf I/O** & **`5.0×` fewer GETs**, plus `LIMIT 100` early-cancel with **`0 B` leaked permits**.
- **Custom Vortex Layout Extensibility (`tests/custom_vortex_layout.rs`, `#294`/`#295`)**:
  - External crate implements `CustomTenantStructLowerer`, `CustomZonedDelegator`, and `CustomTenantFlatLowerer` (`VortexLayoutLowerer` registered via `VortexPlanBuilder::register_lowerer`) with **0 `pub(crate)` backdoors**, running end-to-end through `Splitter` + `Scan` and `RecordBatchStream` + `DynamicFilter`.
- **Wave 5 6M-Row Host Embedding & Multi-Format Scale (`host_embed_bench.rs`, `#309` + `#314`)**:
  - **Zero-Tax Adapter Proof**: `SyncPullScanner` **`+0.4%` (`+8 ps/row` at `522M rows/s`)**, `RecordBatchStream` **`+0.7%–+4.6%`** vs raw `Scan`.
  - **6M-Row Mid-Scan `DynamicFilter` HashJoin Pushdown**: **`16.5×` NVMe / `70×` fewer bytes** (`98.9%` Vortex zones pruned mid-flight), **`4.98×` NVMe / `1.78×` S3 (`6.45×` fewer bytes)** on Parquet.
  - **`LIMIT 100` Early-Cancel**: **`35.6×` NVMe / `222×` fewer bytes** (`0 B` leaked permits).
  - **ORC 1-RTT (`2.0×` fewer S3 GETs) + 4-Format `Plan::Concat([Vortex, Parquet, Iceberg+DV, ORC])` through ONE `RecordBatchStream`**: **`2.97 ms` (`335.9M rows/s`) NVMe** and **`8` total S3 GETs (`2` GETs/format)**.

---

## Wave 6: Real DataFusion 56 SQL (`SF=1.0` TPC-H & ClickBench) & `SharedIoPump` Contention Study

Head-to-head DataFusion 56 SQL benchmark (`crates/scandal-datafusion` + `crates/scandal-bench/benches/datafusion_tpch_clickbench.rs`) across 8-table TPC-H (`SF=1.0`, 6M `lineitem` / 1.5M `orders`) and ClickBench (`1M` `hits`, `16` partitions, Apple M5 Max):

- **12/12 Cloud S3 (`s3_50ms`) Clean Sweep**: Both `scandal-df-vx` and `scandal-df-pq` beat both steelmanned `df-parquet` and upstream `vortex-datafusion` on every single query:
  - `Q1` (`3.99×` / `3.39×`), `Q3` (`3.89×` / `2.46×`, `376` VX zones dynamically pruned), `Q5` 6-way join (`5.59×` / `4.30×`, `620` VX / `86` PQ zones dynamically pruned), `Q6` (`11.71×`, **`405 -> 1` GET**), `Q9` 6-way + `LIKE` (`3.32×` / `2.11×`, **`4,103 -> 12` GETs** = `342×` fewer GETs), `Q12` (`8.30×` / `5.09×`), `Q18` (`7.12×` / `5.49×`), `CB-Q0` (`509×`), `CB-Q1` (`5.87×`), `CB-Q23` (**`151 -> 1` GET**), `CB-Q29` (`5.55×`).
- **Local NVMe (`16` Partitions)**: `scandal-df-vx` beats `df-parquet` on `12/12` and beats upstream `vortex-datafusion` on `Q1` (`16.40 ms` `#1`), `Q3` (`1.84×`), `Q5` (`1.91×`), `Q12` (`5.95 ms` `#1`), `CB-Q0` (`2.0×`), `CB-Q1` (`2.21×`), `CB-Q23` (`1.40×`); `scandal-df-pq` beats `df-parquet` on `10/12`.
- **`SharedRuntime` vs `DedicatedThread` (`SharedIoPump`)**: On NVMe, `DedicatedThread` beats `SharedRuntime` by **`1.08×–1.23×`** (`Q1` `1.22×`, `CB-Q23` `1.23×`, `Q9` PQ `1.09×`, `Q5` PQ `1.08×`, and `1.34×–3.20×` under external CPU oversubscription) when all 16 Tokio threads saturate joins/shuffles; on Cloud S3, `IoIntent::Announce` collapses `258–4,103` GETs into `1–18` waves so `SharedRuntime` needs only `1–18` wakeups (`2–32 µs` mean wake lag), eliminating S3 I/O starvation completely.
- **Interactive Visual Architecture Explainer**: See `docs/explainer/index.html` (standalone, zero external CDN deps, light/dark mode, 5 live interactive simulators + verified M5 Max charts).

---

## Wave 7: 17-Query SQL Sweep, `10M`-Row ClickBench, `Probe::Random` + `S3FifoCache`, and Crate-Split Readiness

- **17/17 Cloud S3 (`s3_50ms`) Clean Sweep (`SF=1.0` 12 TPC-H + 5 ClickBench) & 5/5 `10M`-Row ClickBench S3 Sweep**:
  - `Q4` (`5.06×` / `4.55×`, `703` dyn zones, NVMe `#1` `3.58 ms`), `Q7` (`4.01×`, `991 -> 8` GETs), `Q9` (`DynamicBloom` pushdown cutting PQ NVMe `46.5 -> 34.99 ms` beating `df-parquet`, S3 `4,103 -> 13` GETs), `Q10` (NVMe `#1` `10.40 ms` = `1.65×` vs VX-DF, `2.41×` vs DF-PQ), `Q14` (`12.13×` S3 `187 -> 2` GETs, `2.22×` PQ NVMe), `Q18` (NVMe `#1` `41.09 ms`, S3 `7.96×`/`6.25×`), `Q19` (`3,861 -> 10` GETs = `386×` fewer GETs).
  - **`10M`-Row ClickBench**: `CB-Q1` (`58.8×` S3 / `1.78×` NVMe), `CB-Q29` (`16.07×` S3 / `#1` NVMe `16.92 ms`), `DedicatedThread` `1.19×–1.23×` NVMe wins on CPU-saturated `CB-Q20`/`CB-Q23`.
- **Unified 3-Pattern Storage Taxonomy (`Scan` / `Probe` [`Sorted` & `Random`] / `Merge`)**: Driver 4 (`Probe::Random` for unsorted streaming Iceberg `_row_id` & composite keys, zero read-ahead, `CoalesceConfig::point_probe()`), `S3FifoCache` with protected `CacheTier::Pinned(Footer|ZoneMap|Bloom|DictValues)` resisting scan pollution under Zipf(1.1) (`>= 90%` warm cache hit rate, `0` physical GETs), and `ProbeRouter` (Jump Consistent Hash + bounded-load spillover) as the cluster-affinity dual of `Scan::splitter`.
- **Modularity & Crate-Split Readiness**: slim `--no-default-features` `Scan`-only `scandal` core (`48/48` tests), optional `semi-join`/`merge`/`probe` driver features, and zero `pub(crate)` backdoors across all 36 files (`25,250` LOC) of all 5 formats (`docs/CRATE_SPLIT_PLAN.md`).

---

## Wave 8: Clean Acyclic 8-Crate Workspace Split & Unified `Scan / Probe / Merge` Taxonomy

- **Engineering Economics**: Getting I/O scheduling/coalescing, memory-bounded prefetch, predicate/dict scheduling, dynamic join filters, nested/unnest decoding, and work-stealing truly right takes huge effort — repeating that work $M \times N$ times across every engine and format isn't worth doing.
- **4 Columnar/Lakehouse Formats & Hosts**: `scandal-vortex`, `scandal-parquet`, `scandal-iceberg`, and `scandal-orc` cleanly depend on the slim sans-IO `scandal` core (`0.94s` `--no-default-features` check, zero format or Arrow deps), powering hosts like `scandal-datafusion` (which compiles zero `probe`/`merge`/Iceberg/ORC code), DuckDB, and Postgres host extensions (`pg_mooncake`-style Vortex segments stored inside Postgres block storage/SMGR; `scandal-postgres` serves as a brief `RowSpace::Sparse` reference footnote).
- **Unified Taxonomy**: `Scan` / `Probe` (`Sorted` [`Include`/`Exclude`] & `Random` [`S3-FIFO` + `ProbeRouter`]) / `Merge`.
