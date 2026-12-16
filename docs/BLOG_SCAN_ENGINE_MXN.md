# The Idea of a Scan Engine: $M \times N \to M + N$ Leverage & How to Embed It in Query Engines

Architectural notes for a deep-dive on why scan execution should be factored out into a shared sans-IO engine rather than re-implemented $M \times N$ times.

---

## 1. The $M \times N$ Problem $\to$ $M + N$ Architecture

Query engines ($M$: DuckDB, DataFusion, ClickHouse, Spark/Trino, Postgres, CUDA) and table/file formats ($N$: Vortex, Parquet, ORC, Iceberg, custom proprietary formats) face an $M \times N$ integration tax. Re-implementing S3 range coalescing, late materialization, dynamic conjunct ordering, zone/Bloom pruning, dictionary pushdown, `OrderBuffer` + `LIMIT`, memory budgets, and work-stealing $M \times N$ times guarantees that most combinations miss critical optimizations.

`vortex-scandal` collapses $M \times N \to M + N$:
- **8 format traits** cover leaf decode, lazy expansion, partition discovery, evidence, field lookup, async array production and deletes. `scandal::plan::Plan` uses `LeafNode`, `LazyNode`, `PartitionSource`, `ZoneSource`, `SecondaryIndex`, `FieldSource`, `AsyncLeafNode` and `DeleteSource`. `Plan::Zoned` provides physical zone evidence and `Plan::Indexed` adds a secondary index.
- **3 access patterns** share ~85% of the core. Hosts wrap `scandal::operator::scan::Scan`, `scandal::operator::probe::{SortedProbe, RandomProbe}` or `scandal::operator::merge::Merge`. `scandal::split::Splitter` prepares independent plans for distributed workers.

---

## 2. Embedding Without Friction (True Sans-IO Pull Core)

A scan engine must **never** own threads, Tokio runtimes, syscalls, or `Instant::now()`.

A host passes a `ScanRequest` to `Scan::open` or reuses the `PreparedScan` from `DirectorySnapshot::prepare`. Each `PreparedScan::start` creates a separate execution. The host creates a worker with `scan.worker()`. It can use `drive` for inline execution or pair `step` with `complete` to choose where each CPU task runs.

Hosts step probes and merges directly. Both probes accept `push_input`, report `NeedInput`, and drain through `Done` after `finish_input`. A merge writer validates the source and schema before copying a `PassthroughZone`.

- The host reports transfer timing through `IoScheduler::observe_transfer_sample_ns`. Workers need no clock.
- The host issues physical reads with `IoScheduler::issue_reads` and reports each result through its `ReadCompletion` token.
- On `Yield`, the host services I/O and reschedules. On `Blocked`, it calls `Waiter::register_scoped` and retries if the epoch has advanced.

This lets every host engine embed `scandal` natively:
- **DuckDB**: C++ worker threads (`ReusableDict`).
- **DataFusion**: Async `Stream`s (pruning when a dynamic filter changes generation).
- A prospective ClickHouse host could wrap the worker in a pull-based `ISource`.
- Spark or Trino could use `Scan::splitter(plan, n)` to generate splits.
- **Postgres** (prototype since removed): a sparse ctid/visibility-aware row space, `CurrentResourceOwner`, `ReadStream`.
- A prospective CUDA host could use `Chunking::Aligned` for aligned batches.

---

## 3. Host Semantics Without Lowest-Common-Denominator Compromises

- **Property-Driven Fn Rules**: dictionary pushdown, stat pruning, and 0-I/O aggregate summaries dispatch on semantic function properties (strictness, fallibility, float ordering, overflow, NaN and empty-input semantics) rather than hardcoded fn IDs, so host-defined Vortex functions can participate when they supply the required guarantees.
- **Format-Specific Superpowers Preserved**:
  - **Vortex**: list decoding, `CanonicalSlots`, custom `VortexLayoutLowerer`s, sync `SerializedArray` decode.
  - **Parquet**: Native flat page decoding + skipped decoding (`RowSet`), lazy UTF-8 validation on surviving dict entries, `ShreddedPack`, 3-tier Bloom-before-PageIndex waterfall.
  - **Iceberg**: Metadata-first `DELETES` (0 delete I/O on pruned files) + Puffin DV `RoaringTreemap`.
  - **Synthetic stripe fixture**: 1-RTT stripe footer and index reads + detached 256 KiB block cache.

---

## 4. Empirical Proof Points

- **`scandal-vortex`** beats `vortex-v1`, `vortex-v2` (`scan_file()`), and `parquet-rs` on NVMe, reaching **`1.76B rows/s` (`5.70 ms`, `~105 GB/s` DRAM write bandwidth)** on 10M-row `clickbench_10m` with **`0.0%` frontier wait** and **`0.2%–2.6%` NVMe I/O wait** (`1–8T`).
- **`scandal-parquet`** was **`8.22×` faster than `parquet-rs`** on NVMe for `clickbench_like`. It achieved **`10.29×` 1T->16T scaling (`10.62 ms` = `941.6M rows/s`, `12.10×` faster than `parquet-rs`)** on 10M-row `cb10m_proj` and **`10.19×` 1T->16T scaling (`16.65 ms`, `14.89×` faster than `parquet-rs`)** on 10M-row `cb10m_like` at `98.4%` CPU / `0.0%` frontier wait.

- **Single-Query Mixed-Format Proof (`S7`)**: Verified in `crates/scandal-bench/tests/mixed_format_s7.rs` — ONE `scandal::operator::scan::Scan` over a `Plan::Concat` uniting a real Vortex file + a real Parquet file + an Iceberg `Plan::Deleted` (`PosDeleteSource`) child. The test checks the combined rows and struct validity.
- **Rung-2 Fault Blast Radius (`S8`)**: Over real loopback TCP/HTTP/1.1 `Range:` with `reset_peer_every_n=7`, `ReadHint::Announce` + `CoalesceConfig::object_store()` + 1-RTT `Suffix` open cut exposed network round-trips, yielding **`10.7×–16×` fewer total retries** (`53×` fewer on `clickbench_like`) and **`3.69×–5.17×` faster** wall time than `parquet-rs` / `vortex-v1`.
- **`SortedProbe` Sorted-File E2E**: Verified in `crates/scandal-vortex/src/tests/sorted_probe_e2e.rs` — probes `vortex.alp` (`-0.0` patches), `vortex.fsst` (sparse scalar pivot + an upper bound), `vortex.runend` descending, `vortex.dict`, and `FoR`/`BitPacked` directly, skipping up to **`81.3%` of zones**, **`4.25×` GETs**, and **`5.85×` bytes** vs a full scan, with 2-run overlapping `KeyOrdered` support.
- **`Merge` (LSM compaction / MoR) E2E**: Verified in `crates/scandal-vortex/src/tests/merge_e2e.rs` — `6/10` 0-decode `PassthroughZone`s, **`2.75×` fewer GETs (`12` vs `33`)** and **`6.56×` fewer bytes (`111.6 KB` vs `731.9 KB`)** under `LastWriteWins` late payload skipping, plus `KeepAll` and `Combine(SumNumeric / LatestNonNull)`.
- **Distributed `Splitter` (`Scan::splitter(plan, target_splits)`) for Spark / Trino / Ray (`#250`)**:
  - Verified in `crates/scandal-bench/tests/splitter_e2e.rs` (`6/6` E2E): balances `5.8×` skewed mixed Vortex + Parquet files into exact `2,000`-row splits (bit-identical to unsplit `Scan`), prunes dead files/RowGroups via `ScanRequest` (`0` scan GETs on pruned files), enforces `R7` delete-after-prune (`0` `fetch_deleted` calls on pruned files) and uses `ExpansionDepth::MinimalHierarchy` to plan the balanced manifest with `0` child shard expansions.
- `ShreddedPack` lowers projected Parquet fields to `Plan::Leaf`. It decodes requested buffers with `ParquetRecordBatchReader`, imports the result into Vortex and shares list offsets and validity in `ColumnCache`. The historical Parquet sweep (`#254`) reported **`0.81 ms` @ 8T (`24.7B elems/s`, `37.8×` faster than `parquet-rs`)** on `statpopgen_5k` and **`0.04 ms` NVMe** on 0-I/O `lineitem_agg`.
- **5th Format on the Shared Core — PostgreSQL sparse row positions (`#264`/`#265`)**:
  - The PostgreSQL prototype (`stride = 225`) modeled each 8 KiB heap page as `Plan::Deleted` over `Plan::Struct`, skipping `Unused`/`LP_REDIRECT`/`LP_DEAD` TIDs and loading TOAST values after filtering (1 detoast call). Sparse positions invalidated a BRIN count of 450 even when `all_visible == true`. The scan counted exactly `2` live tuples (`R8`) and used BRIN bounds to prune dead pages in `0` page reads.
- **Property-Driven Host scalar and aggregate functions (`#266`)**:
  - `crates/scandal/tests/custom_host_fns.rs` (`3/3`) tested dictionary values before codes and metadata aggregation through `AccumulatorSet` with explicit metadata and ordering support for `DuckDbTotalOrderMax`. Fallible `DuckDbCheckedDiv` cannot run on unreferenced values. Strict, infallible `ClickHouseAsciiLowerEq` needs `0` code GETs on an `all_false` dictionary. `DuckDbTotalOrderMax` answers in `0` leaf GETs when `nan_count == Some(0)` and falls back per zone when `nan_count == None`.
- **Parquet `SortedProbe` — 0 Edits to the sorted probe driver (`#270`)**:
  - Verified in `crates/scandal-parquet/src/tests/parquet_sorted_probe_e2e.rs` (`4/4` E2E): Parquet key spans and `LeafNode::probe_sorted` plugged directly into `SortedProbe` with **0 edits to the sorted probe driver**, cutting GETs up to **`5.50×` (`6` vs `33`)** and bytes up to **`6.04×` (`26.6 KB` vs `160.6 KB`)** across `PLAIN`, `DELTA_V2`, `RLE_DICTIONARY`, `Int64`, `Float64 (±0.0)`, `Utf8 (>80B)`, `Descending`, and multi-run `KeyOrdered`.
- **Tier-2 Extreme-Scale Validation (`#274`)**:
  - `wide_10k` (`10,000` cols, $K=5$): `0` FlatBuffers errors, `1.37×` faster (`scandal-pq` `3.80 ms`).
  - `polarsignals_nested` (`List<Struct<List<i64>>>`): `4.18×` faster NVMe (`1.11 ms`).
  - `lineitem_sf1` (`6M` rows): **`5.49B rows/s`** (`1.09 ms`) on `sf1_proj` (`scandal-vortex`), **`42.4×`** NVMe on `sf1_flt` (`scandal-pq`), and **`128.8×` NVMe** on 0-I/O `sf1_agg`.
- **Phase 3 Host Engine Embedding Kit (`crates/scandal/src/host/`, `#285`/`#290`)**:
  - Benchmark adapters `RecordBatchStream` (DataFusion `SendableRecordBatchStream` shape), `SyncPullScanner` (DuckDB/ClickHouse pull shape), and lock-free generation-stamped dynamic filter (`AtomicU64` + `ArcSwap`, `0` locks / `0` RMWs on steady-state morsels) pruning **`88.9%` (`8/9`)** of remaining Vortex AND Parquet zones mid-scan with **`0` extra leaf I/O** & **`5.0×` fewer GETs**, plus `LIMIT 100` early-cancel with **`0 B` leaked permits**.
- **Custom Vortex Layout Extensibility (`crates/scandal-vortex/src/tests/custom_vortex_layout.rs`, `#294`/`#295`)**:
  - External crate implements `CustomTenantStructLowerer`, `CustomZonedDelegator`, and `CustomTenantFlatLowerer` (`VortexLayoutLowerer` registered via `VortexLowererRegistry::register`) with **0 `pub(crate)` backdoors**, running end-to-end through `Splitter` + `Scan` and `RecordBatchStream` with a dynamic filter.
- **Wave 5 6M-Row Host Embedding & Multi-Format Scale (`host_embed_bench.rs`, `#309` + `#314`)**:
  - **Zero-Tax Adapter Proof**: `SyncPullScanner` **`+0.4%` (`+8 ps/row` at `522M rows/s`)**, `RecordBatchStream` **`+0.7%–+4.6%`** vs raw `Scan`.
  - **6M-Row Mid-Scan Hash Join Filter Pushdown**: **`16.5×` NVMe / `70×` fewer bytes** (`98.9%` Vortex zones pruned mid-flight), **`4.98×` NVMe** on Parquet.
  - **`LIMIT 100` Early-Cancel**: **`35.6×` NVMe / `222×` fewer bytes** (`0 B` leaked permits).
  - **4-source `Plan::Concat` over Vortex, Parquet, Iceberg+DV and a synthetic stripe through ONE `RecordBatchStream`**: **`2.97 ms` (`335.9M rows/s`) NVMe**.

---

## Wave 6: Real DataFusion 56 SQL (`SF=1.0` TPC-H & ClickBench) & `SharedIoPump` Contention Study

Head-to-head DataFusion 56 SQL benchmark (`crates/scandal-datafusion` + `crates/scandal-bench/benches/datafusion_tpch_clickbench.rs`) across 8-table TPC-H (`SF=1.0`, 6M `lineitem` / 1.5M `orders`) and ClickBench (`1M` `hits`, `16` partitions, Apple M5 Max):

- **Local NVMe (`16` Partitions)**: `scandal-df-vx` beats `df-parquet` on `12/12` and beats upstream `vortex-datafusion` on `Q1` (`16.40 ms` `#1`), `Q3` (`1.84×`), `Q5` (`1.91×`), `Q12` (`5.95 ms` `#1`), `CB-Q0` (`2.0×`), `CB-Q1` (`2.21×`), `CB-Q23` (`1.40×`); `scandal-df-pq` beats `df-parquet` on `10/12`.
- **Shared runtime vs dedicated thread (`SharedIoPump`)**: On NVMe, a dedicated thread beats the shared runtime by **`1.08×–1.23×`** (`Q1` `1.22×`, `CB-Q23` `1.23×`, `Q9` PQ `1.09×`, `Q5` PQ `1.08×`, and `1.34×–3.20×` under external CPU oversubscription) when all 16 Tokio threads saturate joins/shuffles.
- **Interactive Visual Architecture Explainer**: See `docs/explainer/index.html` (standalone, zero external CDN deps, light/dark mode, interactive examples and local measurements).

---

## Wave 7: 17-Query SQL Sweep, `10M`-Row ClickBench, `RandomProbe` + `S3FifoCache`, and Crate-Split Readiness

- **NVMe results for TPC-H SF=1 and ClickBench**
  - On NVMe, `Q4` took `3.58 ms` and `Q18` took `41.09 ms`. A runtime Bloom filter cut Parquet `Q9` from `46.5` to `34.99 ms`. `Q10` took `10.40 ms` (`1.65×` vs VX-DF, `2.41×` vs DF-PQ). `Q14` on Parquet improved by `2.22×`.
  - **`10M`-Row ClickBench**: `CB-Q1` **`1.78×`** NVMe, `CB-Q29` `#1` NVMe `16.92 ms`, and the dedicated I/O thread achieved **`1.19×–1.23×`** NVMe wins on CPU-saturated `CB-Q20`/`CB-Q23`.
- **Unified 3-Pattern Storage Taxonomy (`Scan` / `SortedProbe` and `RandomProbe` / `Merge`)**: `RandomProbe` (for unsorted streaming Iceberg `_row_id` & composite keys, zero read-ahead, `CoalesceConfig::point_probe()`), `S3FifoCache` with protected `CacheTier::Pinned(Footer|ZoneMap|Bloom|DictValues)` resisting scan pollution under Zipf(1.1) (`>= 90%` warm cache hit rate, `0` physical GETs), and a historical bounded-load routing experiment (Jump Consistent Hash + bounded-load spillover) as the way to keep related lookups on the same node.
- **Modularity & Crate-Split Readiness**: slim `--no-default-features` `Scan`-only `scandal` core (`48/48` tests), optional `merge` and `probe` features, and zero `pub(crate)` backdoors across all 36 files (`25,250` LOC) of all 5 formats. The split produced the Vortex, Parquet and Iceberg crates and the synthetic stripe fixture.

---

## Wave 8: Clean Acyclic 8-Crate Workspace Split & Unified Scan, Probe, and Merge Taxonomy

- **Engineering Economics**: Getting I/O scheduling/coalescing, memory-bounded prefetch, predicate/dict scheduling, dynamic join filters, nested/unnest decoding, and work-stealing truly right takes huge effort — repeating that work $M \times N$ times across every engine and format isn't worth doing.
- **4 Workspace Adapters & Hosts**: `scandal-vortex`, `scandal-parquet`, `scandal-iceberg`, and the synthetic stripe fixture cleanly depend on the slim sans-IO `scandal` core (`0.94s` `--no-default-features` check, zero format or Arrow deps), powering hosts like `scandal-datafusion` (which then compiled zero `probe`/`merge`/Iceberg/fixture code), DuckDB, and Postgres host extensions (`pg_mooncake`-style Vortex segments stored inside Postgres block storage/SMGR; the PostgreSQL prototype demonstrated sparse row positions).
- **Unified Taxonomy**: `Scan` / probes (`SortedProbe` [`Include`/`Exclude`] & `RandomProbe` [`S3-FIFO`]) / `Merge`.

---

## References & Related Work

- **Prammer, Zeng, Meng, McKinney, Zhang, Pavlo, Patel (CIDR 2025)** — [*Towards Functional Decomposition of Storage Formats*](https://db.cs.cmu.edu/papers/2025/p19-prammer.pdf) (Search Acceleration Layer separation from compression blocks, paralleling `Plan::Zoned` + `ZoneBounds::{Fixed, Ragged}` + stackable Evidence providers, and cloud object-store request amplification).
- **Zeng et al. (VLDB 2023)** — *Empirical Evaluation of Columnar Storage Formats*.
- **Lamb et al. (SIGMOD 2024)** — *Apache DataFusion*; **Raasveldt & Mühleisen (SIGMOD 2019)** — *DuckDB*; **Pedreira et al. (VLDB 2022)** — *Velox*.
- **Abadi et al. (ICDE 2007)** — *Materialization Strategies in a Column-Oriented DBMS*.
- **Leis, Boncz, Kemper, Neumann (SIGMOD 2014)** — *Morsel-Driven Parallelism*; **Melnik et al. (VLDB 2010)** — *Dremel*.
- **Kuschewski et al. (SIGMOD 2023)** — *BtrBlocks*; **Afroozeh et al. (SIGMOD 2024)** — *ALP*; **Boncz et al. (VLDB 2020)** — *FSST*.
- **Yang et al. (SOSP 2023)** — *FIFO Queues Are All You Need for Cache Eviction (S3-FIFO)*; **Lamping & Veach (2014)** — *Jump Consistent Hash*; **Mirrokni et al. (2018)** — *Consistent Hashing with Bounded Loads*.

- **Storage-Physics-Aware Sans-IO ($M + N$ + Storage Backends)**: While `Formats × Engines` ($4 \times 3 = 12 \to 4 + 3 = 7$) is the core $M \times N$ duplication problem, generic `get_range()` VFS interfaces ignore storage economics. `scandal`'s sans-IO core adapts coalescing (`CoalesceConfig`), intent (`ReadHint::{Announce, Prefetch}`), cache eviction (`S3-FIFO` vs single-pass), and I/O pumping (Shared runtime vs dedicated thread) to the physics of whatever backend (`Cloud Object Store`, `Local NVMe`, `Postgres SMGR`, `KV/Edge Caches`) is plugged in.

---

## Wave 10: TPC-H on NVMe, `probe_bench.rs`, and Multi-Format `scandal-datafusion`

- `scandal-df-vx(dedic)` (`1,547.97 ms` sum / `37.15 ms` geomean vs `vortex-datafusion` `1,924.66 ms` / `46.17 ms`, `1.243×` faster on BOTH sum & geomean) + `scandal-df-pq(dedic)` (`2,713.11 ms` / `76.92 ms` vs `df-parquet` `3,373.64 ms` / `107.24 ms`, `1.243×` sum / `1.394×` geomean) win **22/22 `SF=10.0` (`86.6M` rows) NVMe**.
- Seven concurrent queries using a shared `ScanRuntime` had a `3.0×` lower NVMe RSS delta (`127.8` vs `384.6 MiB`).
- **Pure-Rust `.duckdb` v1.5.2 Format + 5-Way DuckDB Host**: `scandal-vx` (`18.04 ms`), `scandal-db` (`21.97 ms`, `1.55×`), and `scandal-pq` (`26.03 ms`, `1.31×`) all clean-sweep native `duckdb-pq` (`34.09 ms`, `5/5`).
- **6M-Row `RandomProbe` + `S3FifoCache` + `SortedProbe` with `MatchMode::Exclude` (`probe_bench.rs`)**:
  - `SortedProbe` with `MatchMode::Exclude` skipping `99.2%` of key blocks (`0` disjoint-zone key I/O).
- **Multi-Format `scandal-datafusion`**: Real DataFusion 56 SQL over Iceberg v3 Puffin DVs (`0` delete GETs on pruned files, exact post-delete `COUNT(*)`) + 1-RTT synthetic stripe reads + 4-source heterogeneous tables (`Vortex + Parquet + Iceberg + synthetic stripe`) through ONE `ScandalExec`.

---

## Wave 11: 22/22 TPC-H NVMe Victory, Zero-Memset POSIX `pread`, and `RandomProbe` on NVMe

- **22/22 TPC-H `SF=1.0` NVMe Victory**: `scandal-df-vx(dedic)` (**`323.63 ms` total / `11.72 ms` geomean**) beats upstream `vortex-datafusion` (`331.87 ms` / `12.05 ms`, `12/22` wins); `scandal-df-pq(dedic)` (**`482.36 ms` total / `17.96 ms` geomean**) beats steelmanned `df-parquet` (`545.86 ms` / `21.20 ms`, **`1.13×` sum / `1.18×` geomean, `17/22` wins**).
- **War Story (`JoinSelection` Statistics)**: Missing `[min, max]` column bounds + compressed byte sizes caused DataFusion's `JoinSelection` to invert build/probe sides & collapse `Q7`/`Q8`/`Q9`/`Q21` into single-threaded `CollectLeft` (`491.9 MB` on `Q21`). Fixing `build_schema_statistics` flipped a `+54.8 ms` deficit into a `-8.92 ms` lead (`Q21` `50.6 -> 18.46 ms`, `Q7` `29.4 -> 10.90 ms`, `Q8` `23.6 -> 11.43 ms`, `Q9` `30.5 -> 17.74 ms`).
- **Zero-Memset POSIX `pread` + `S3FifoCache` Shard-Batching**: `RandomProbe` cached NVMe beats uncached on both Vortex (`11.61 -> 8.37 ms`) and Parquet (`50.78 -> 48.04 ms`).

---

## Wave 12–13A: `SF=10` Tight-Budget & Peak RSS, Zero-Recompression `VortexPassthroughWriter`, `scandal-duckdb`, and Core Combinators

- **`SF=10` (`60M` rows, `86.6M` total) Tight-Budget & OS Peak RSS (`sf10_memory_bench.rs`)**: Direct `Q6-filter` Parquet **`1.10B rows/s`** (`15.0 GiB/s`, `135 MiB` RSS) and `Q1-full` Vortex `73.29 ms` (`10.7 GiB/s`) at exact `64.00 / 127.99 MiB` `SegmentBudget` (`0` deadlocks, `0 B` leaked); DataFusion `SF=10` (`60/60` parity) `scandal-vx(64M)` `#1` on `Q1` (`189.15 ms` @ `FairSpillPool` with **`+0.1 MiB` RSS delta** vs `+485.7 MiB` on `vortex-datafusion`), `Q3` (`30.36 ms`, `3,764` dyn zones), `Q5` (`52.7 ms`, `1.79×`/`5.10×`, `6,202` dyn zones), `Q18` (`922.3 ms`).
- **Zero-Recompression `VortexPassthroughWriter` (`lsm_compaction_bench.rs`)**: `6/6` sweep on 4-way Vortex LSM compaction (`524K` rows, `FoR+BitPacked`/`ALP`/`FSST`), up to **`3.21×`** (`484.2 MiB/s`) on `KeepAll` and **`4.08×`** (`17.35 ms` vs `70.72 ms`, `746.3 MiB/s`) on `LastWriteWins` at `80%` disjoint (`10.39 MiB` spliced verbatim, `< 0.1%` size delta, L1→L2 multi-level zero-decode compaction verified, 100% bit-exact parity via upstream `vortex-file`).
- **Standalone `crates/scandal-duckdb`**: Multi-threaded DuckDB `v1.5.2` `VTab` (`scandal_parquet`, `scandal_vortex`, projection + `filter := '...'` pushdown; since then DuckDB `v2.0`, a third `scandal_duckdb` function, `row_limit :=`, and one process-wide `ScanRuntime` and block cache); real 7-col TPC-H `Q1` (`scandal-vx` **`19.34 ms`** beats `duckdb-pq` `20.69 ms`) and `Wide 2-col proj` (`scandal-vx` **`2.88 ms`** beats `duckdb-pq` `3.14 ms`).
- **Zero-Variant Core Combinators (`scandal::plan::combinators`)**: `ConstantLeaf` + `ConstantEvidenceSource` (`0`-I/O Hive pruning & filter elision from proven predicates), `RowIdLeaf`, `CastLeaf`, `RemapFieldSource` (`O(K)` batched).
