# The Idea of a Scan Engine: $M \times N \to M + N$ Leverage & How to Embed It in Query Engines

Architectural notes for a deep-dive on why scan execution should be factored out into a shared sans-IO engine rather than re-implemented $M \times N$ times.

---

## 1. The $M \times N$ Problem $\to$ $M + N$ Architecture

Query engines ($M$: DuckDB, DataFusion, ClickHouse, Spark/Trino, Postgres, CUDA) and table/file formats ($N$: Vortex, Parquet, ORC, Iceberg, custom proprietary formats) face an $M \times N$ integration tax. Re-implementing S3 range coalescing, late materialization, dynamic conjunct ordering, zone/Bloom pruning, dictionary pushdown, `OrderBuffer` + `LIMIT`, memory budgets, and work-stealing $M \times N$ times guarantees that most combinations miss critical optimizations.

`vortex-scandal` collapses $M \times N \to M + N$:
- **7 plain `dyn`-compatible format traits** (`LeafNode`, `LazyNode`, `PartitionSource`, `EvidenceSource`, `FieldTable`, `NestedNode`, `DeleteSource`) lowering into a **concrete `enum Plan`** (zero manual VTables).
- **3 finite physical-order access patterns** (`Scan`, `Probe` [`Sorted`, formerly `SemiJoin`, and `Random`], `Merge`) + **`Splitter`** sharing ~85% of the core.

---

## 2. Embedding Without Friction (True Sans-IO Pull Core)

A scan engine must **never** own threads, Tokio runtimes, syscalls, or `Instant::now()`.

`vortex-scandal` exposes a pure pull-based state machine:
- No clock inside the core: `Worker::poll()` / `Worker::step()` take no time argument, and the only time input is explicit host timestamps (`IoScheduler::observe_transfer_sample_ns`)
- Declarative `IoScheduler::take_reads` / `complete`
- Epoch-checked `Waiter::register_scoped(waker)`

This lets every host engine embed `scandal` natively:
- **DuckDB**: C++ worker threads (`open: None`, `ReusableDict`).
- **DataFusion**: Async `Stream`s (`DynamicFilter` generation-bumped pruning).
- **ClickHouse**: Pull `ISource` (zero `FlightTable` / `Frontier` hangs).
- **Spark / Trino**: `Scan::splitter(plan, n)` for distributed split generation.
- **Postgres** (prototype since removed): a sparse ctid/visibility-aware row space, `CurrentResourceOwner`, `ReadStream`.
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

- **Single-Query Mixed-Format Proof (`S7`)**: Verified in `tests/mixed_format_s7.rs` — ONE `scandal::Scan` over a `Plan::RowSequence` uniting a real Vortex file + a real Parquet file + an Iceberg `Plan::Deleted` (`PosDeleteSource`) child + an ORC `Plan::Zoned(OrcRowIndexZoneSource)` child, plus cross-engine `SumAccumulator` policy divergence (`DuckDB`, `Spark ANSI`, `ClickHouse`).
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
  - **ORC 1-RTT (`2.0×` fewer S3 GETs) + 4-Format `Plan::RowSequence([Vortex, Parquet, Iceberg+DV, ORC])` through ONE `RecordBatchStream`**: **`2.97 ms` (`335.9M rows/s`) NVMe** and **`8` total S3 GETs (`2` GETs/format)**.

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
- **Modularity & Crate-Split Readiness**: slim `--no-default-features` `Scan`-only `scandal` core (`48/48` tests), optional `semi-join`/`merge`/`probe` driver features, and zero `pub(crate)` backdoors across all 36 files (`25,250` LOC) of all 5 formats; the split has since landed as `scandal-{vortex,parquet,iceberg,orc}`.

---

## Wave 8: Clean Acyclic 8-Crate Workspace Split & Unified `Scan / Probe / Merge` Taxonomy

- **Engineering Economics**: Getting I/O scheduling/coalescing, memory-bounded prefetch, predicate/dict scheduling, dynamic join filters, nested/unnest decoding, and work-stealing truly right takes huge effort — repeating that work $M \times N$ times across every engine and format isn't worth doing.
- **4 Columnar/Lakehouse Formats & Hosts**: `scandal-vortex`, `scandal-parquet`, `scandal-iceberg`, and `scandal-orc` cleanly depend on the slim sans-IO `scandal` core (`0.94s` `--no-default-features` check, zero format or Arrow deps), powering hosts like `scandal-datafusion` (which compiles zero `probe`/`merge`/Iceberg/ORC code), DuckDB, and Postgres host extensions (`pg_mooncake`-style Vortex segments stored inside Postgres block storage/SMGR; `scandal-postgres` serves as a brief `RowSpace::Sparse` reference footnote).
- **Unified Taxonomy**: `Scan` / `Probe` (`Sorted` [`Include`/`Exclude`] & `Random` [`S3-FIFO` + `ProbeRouter`]) / `Merge`.

---

## References & Related Work

- **Prammer, Zeng, Meng, McKinney, Zhang, Pavlo, Patel (CIDR 2025)** — [*Towards Functional Decomposition of Storage Formats*](https://db.cs.cmu.edu/papers/2025/p19-prammer.pdf) (Search Acceleration Layer separation from compression blocks, paralleling `Plan::Zoned` + `ZoneBounds::{Fixed, Ragged}` + stackable Evidence providers, and cloud object-store request amplification).
- **Zeng et al. (VLDB 2023)** — *Empirical Evaluation of Columnar Storage Formats*.
- **Lamb et al. (SIGMOD 2024)** — *Apache DataFusion*; **Raasveldt & Mühleisen (SIGMOD 2019)** — *DuckDB*; **Pedreira et al. (VLDB 2022)** — *Velox*.
- **Abadi et al. (ICDE 2007)** — *Materialization Strategies in a Column-Oriented DBMS*.
- **Leis, Boncz, Kemper, Neumann (SIGMOD 2014)** — *Morsel-Driven Parallelism*; **Melnik et al. (VLDB 2010)** — *Dremel*.
- **Kuschewski et al. (SIGMOD 2023)** — *BtrBlocks*; **Afroozeh et al. (SIGMOD 2024)** — *ALP*; **Boncz et al. (VLDB 2020)** — *FSST*.
- **Yang et al. (SOSP 2023)** — *FIFO Queues Are All You Need for Cache Eviction (S3-FIFO)*; **Lamping & Veach (2014)** — *Jump Consistent Hash*; **Mirrokni et al. (2018)** — *Consistent Hashing with Bounded Loads*.

- **Storage-Physics-Aware Sans-IO ($M + N$ + Storage Backends)**: While `Formats × Engines` ($4 \times 3 = 12 \to 4 + 3 = 7$) is the core $M \times N$ duplication problem, generic `get_range()` VFS interfaces ignore storage economics. `scandal`'s sans-IO core adapts coalescing (`CoalesceConfig`), intent (`IoIntent::{Announce, Prefetch}`), cache eviction (`S3-FIFO` vs single-pass), and I/O pumping (`SharedRuntime` vs `DedicatedThread`) to the physics of whatever backend (`Cloud Object Store`, `Local NVMe`, `Postgres SMGR`, `KV/Edge Caches`) is plugged in.

---

## Wave 10: Full 22/22 TPC-H Double Clean Sweep, `probe_bench.rs`, and Multi-Format `scandal-datafusion`

- **Full 22/22 TPC-H `SF=1.0` Double Clean Sweep on Cloud S3 (`s3_50ms`, fair `object_store::coalesce_ranges`)**: Both `scandal-df-vx` (`6.73 s`, `211` GETs, `444.7 MiB`) and `scandal-df-pq` (`11.15 s`, `234–241` GETs, `1,115 MiB`, `3.34×` / `8.57×` fewer GETs) beat both steelmanned `df-parquet` (`37.27 s`, `2,005` GETs, `2,174 MiB` = **`9.50×` fewer GETs**) and upstream `vortex-datafusion` (`23.96 s`, `511` GETs, `2,260 MiB` = **`5.08×` fewer MiB**) on **every single one of all 22 official TPC-H queries** (`5.54×` vs `df-parquet`, `3.56×` vs `vortex-datafusion`), and `scandal-df-vx(dedic)` (`1,547.97 ms` sum / `37.15 ms` geomean vs `vortex-datafusion` `1,924.66 ms` / `46.17 ms`, `1.243×` faster on BOTH sum & geomean) + `scandal-df-pq(dedic)` (`2,713.11 ms` / `76.92 ms` vs `df-parquet` `3,373.64 ms` / `107.24 ms`, `1.243×` sum / `1.394×` geomean) win **22/22 `SF=10.0` (`86.6M` rows) NVMe** as well.
- **7-Query Simultaneous `ScandalRuntime`**: Cold `rt-shared` `1.63×` vs isolated PQ (`-38.1%` S3 MiB) & `1.14×` vs isolated VX (`-36.5%` GETs), `3.0×` lower NVMe OS RSS delta (`127.8` vs `384.6 MiB`), `0 B` `FairSpillPool` leak; bounded `64+8 MiB` `S3FifoCache` layer (`77.2%` PQ / `96.7%` VX, `4` GETs, `113.6 ms`).
- **Pure-Rust `.duckdb` v1.5.2 Format + 5-Way DuckDB Host**: `scandal-vx` (`18.04 ms`), `scandal-db` (`21.97 ms`, `1.55×`), and `scandal-pq` (`26.03 ms`, `1.31×`) all clean-sweep native `duckdb-pq` (`34.09 ms`, `5/5`).
- **6M-Row `Probe::Random` + `S3FifoCache` + `ProbeRouter` + `Probe::Sorted Exclude` (`probe_bench.rs`)**: `99.7%` warm hit rate on Vortex (`0.78 ms` p50 on `s3_50ms` = **`69.0×` faster** than uncached despite `8.4 MiB > 6 MiB` scan bursts!), `98.6%` on Parquet (`19.6×` faster), 16-node `ProbeRouter` bounded `1.25×` capping `18%` hot-key skew strictly at `1.25×` (vs `3.64×` strict JumpHash) with `92.7%` warm hit rate & `3.75×` fewer S3 GETs vs Round-Robin, and `Probe::Sorted Exclude` skipping `99.2%` of key blocks (`0` disjoint-zone key I/O).
- **Multi-Format `scandal-datafusion`**: Real DataFusion 56 SQL over Iceberg v3 Puffin DVs (`0` delete GETs on pruned files, exact post-delete `COUNT(*)`) + ORC 1-RTT + 4-format heterogeneous tables (`Vortex + Parquet + Iceberg + ORC`) through ONE `ScandalExec`.

---

## Wave 11: 22/22 TPC-H NVMe Victory, Zero-Memset POSIX `pread`, and `107.1×` Warm S3 `Probe::Random`

- **22/22 TPC-H `SF=1.0` NVMe Victory**: `scandal-df-vx(dedic)` (**`323.63 ms` total / `11.72 ms` geomean**) beats upstream `vortex-datafusion` (`331.87 ms` / `12.05 ms`, `12/22` wins); `scandal-df-pq(dedic)` (**`482.36 ms` total / `17.96 ms` geomean**) beats steelmanned `df-parquet` (`545.86 ms` / `21.20 ms`, **`1.13×` sum / `1.18×` geomean, `17/22` wins**).
- **War Story (`JoinSelection` Statistics)**: Missing `[min, max]` column bounds + compressed byte sizes caused DataFusion's `JoinSelection` to invert build/probe sides & collapse `Q7`/`Q8`/`Q9`/`Q21` into single-threaded `CollectLeft` (`491.9 MB` on `Q21`). Fixing `build_schema_statistics` flipped a `+54.8 ms` deficit into a `-8.92 ms` lead (`Q21` `50.6 -> 18.46 ms`, `Q7` `29.4 -> 10.90 ms`, `Q8` `23.6 -> 11.43 ms`, `Q9` `30.5 -> 17.74 ms`; S3 `Q7` `7.86×`, `Q8` `5.64×`, `Q9` `4.59×`, `Q21` `5.78×`).
- **Zero-Memset POSIX `pread` + `S3FifoCache` Shard-Batching**: `Probe::Random` cached NVMe beats uncached on both Vortex (`11.61 -> 8.37 ms`) and Parquet (`50.78 -> 48.04 ms`), and Vortex `s3_50ms` warm p50 hits **`0.50 ms` (`107.1×` faster than uncached)**.

---

## Wave 12–13A: `SF=10` Tight-Budget & Peak RSS, Zero-Recompression `VortexPassthroughWriter`, `scandal-duckdb`, and Core Combinators

- **`SF=10` (`60M` rows, `86.6M` total) Tight-Budget & OS Peak RSS (`sf10_memory_bench.rs`)**: Direct `Q6-filter` Parquet **`1.10B rows/s`** (`15.0 GiB/s`, `135 MiB` RSS) and `Q1-full` Vortex `73.29 ms` (`10.7 GiB/s`) at exact `64.00 / 127.99 MiB` `SegmentBudget` (`0` deadlocks, `0 B` leaked); DataFusion `SF=10` (`60/60` parity) `scandal-vx(64M)` `#1` on `Q1` (`189.15 ms` @ `FairSpillPool` with **`+0.1 MiB` RSS delta** vs `+485.7 MiB` on `vortex-datafusion`), `Q3` (`30.36 ms`, `3,764` dyn zones), `Q5` (`52.7 ms`, `1.79×`/`5.10×`, `6,202` dyn zones), `Q18` (`922.3 ms`).
- **Zero-Recompression `VortexPassthroughWriter` (`lsm_compaction_bench.rs`)**: `6/6` sweep on 4-way Vortex LSM compaction (`524K` rows, `FoR+BitPacked`/`ALP`/`FSST`), up to **`3.21×`** (`484.2 MiB/s`) on `KeepAll` and **`4.08×`** (`17.35 ms` vs `70.72 ms`, `746.3 MiB/s`) on `LastWriteWins` at `80%` disjoint (`10.39 MiB` spliced verbatim, `< 0.1%` size delta, L1→L2 multi-level zero-decode compaction verified, 100% bit-exact parity via upstream `vortex-file`).
- **Standalone `crates/scandal-duckdb`**: Multi-threaded DuckDB `v1.5.2` `VTab` (`scandal_parquet`, `scandal_vortex`, projection + `filter := '...'` pushdown; since then DuckDB `v2.0`, a third `scandal_duckdb` function, `row_limit :=`, and one process-wide `ScanRuntime` and block cache); real 7-col TPC-H `Q1` (`scandal-vx` **`19.34 ms`** beats `duckdb-pq` `20.69 ms`) and `Wide 2-col proj` (`scandal-vx` **`2.88 ms`** beats `duckdb-pq` `3.14 ms`).
- **Zero-Variant Core Combinators (`scandal::plan::combinators`)**: `ConstantLeaf` + `ConstantZoneSource` (`0`-I/O Hive pruning & `SatisfyExpr` filter elision), `RowIdLeaf`, `CastLeaf`, `RemapFieldTable` (`O(K)` batched).
