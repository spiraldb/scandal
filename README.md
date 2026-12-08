# ScanDAL

**Scanning Data Access Layer** — an experimental, sans-IO columnar scan engine for every query engine and every storage format.

> [!TIP]
> **New here? Start with [The ScanDAL Explainer](docs/explainer/index.html)**, a visual walkthrough of how ScanDAL plans and runs a scan, following one TPC-H query from the engine's request to the batches it returns. Clone the repo and open `docs/explainer/index.html` in a browser; once the repository is public it is served by GitHub Pages at `https://spiraldb.github.io/scandal/`.

> [!NOTE]
> **Experimental Status & Upstream Goal:** ScanDAL is an **experimental scan engine** incubated by [Spiral](https://spiraldb.com) in a standalone workspace so we can iterate rapidly across multiple query engines and storage formats without churning upstream APIs. Our explicit goal is to **fold this scan engine upstream into [`vortex-data/vortex`](https://github.com/vortex-data/vortex)** once the core `Plan` IR, scheduling runtime, and host/format trait boundaries stabilize. APIs and crate boundaries will evolve along the way.

**ScanDAL** replaces the brittle `N × M` matrix of per-engine, per-format file readers with a single shared execution core — because **it is frankly scandalous that a shared, open-source columnar scan layer like this doesn't exist already**. Plug in once, and every query engine gets cloud-native range coalescing, dynamic runtime join-filter pruning, bounded memory budgets, late materialization, and multi-query caching across Vortex, Parquet, Iceberg, `.duckdb`, ORC, and custom layouts.

### Relationship to Vortex

Most people first encounter [Vortex](https://github.com/vortex-data/vortex) as a next-generation columnar file format — and its composable encodings and extensible layouts are a big part of why Vortex files scan so fast. Beneath the `.vortex` file specification, however, Vortex is fundamentally an **extensible columnar array runtime and scan engine** that *also* defines an open file format.

ScanDAL pushes that thesis to its natural conclusion: when the scan engine (`Plan` IR, sans-IO I/O coalescing, 3VL pruning, dynamic runtime filters, bounded memory budgets, and `Scan` / `Probe` / `Merge` execution) sits cleanly above the storage layout boundary, **Vortex can serve as a universal columnar data access layer** — preserving Vortex's native layout and compressed-execution advantages while bringing the same cloud-native scan machinery to Parquet, Iceberg, `.duckdb`, ORC, and beyond.

---

## Why an N + M Scan Engine?

Today, every analytical engine re-implements the hardest parts of columnar I/O — lazy footer caching, HTTP range coalescing, 3VL statistics pruning, mid-flight dynamic runtime filters, memory-bounded prefetch, and deletion vectors — separately for every storage format.

**ScanDAL** factors the scan layer into a **pure, sans-IO Rust core** ([`crates/scandal`](crates/scandal)) with clean trait boundaries on both sides:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
  <img alt="ScanDAL (Scanning Data Access Layer) collapses N × M bespoke readers into N + M: DataFusion, DuckDB, custom hosts and planned engines (Spark, Velox, ClickHouse, Postgres) plug into one sans-IO Spiral ScanDAL core — Plan IR &amp; 3VL pruning, execution &amp; pushdowns, I/O &amp; memory runtime, with Scan, Probe and Merge — which reads Vortex, Parquet, Iceberg, .duckdb and ORC." src="docs/assets/architecture-light.svg" width="100%">
</picture>

- **For format authors**: lower your layout once into `enum Plan`, and immediately run inside DataFusion, DuckDB, and custom Rust/C++ hosts with work-stealing, coalesced cloud I/O, and dynamic filter pushdown.
- **For engine authors**: integrate one pull-based or stream-based host adapter, and read Vortex, Parquet, Iceberg, `.duckdb`, and ORC — even mixed inside a single table scan — with shared memory accounting and S3-FIFO block caching (scan-resistant 3-queue FIFO, SOSP ’23 — storage-agnostic, not AWS S3-specific).

---

## Headline Performance

Measured on Apple M5 Max against **native engine readers** (`DataFusion 56` Parquet, `DuckDB v2.0` native `.duckdb` & `read_parquet`, and `parquet-rs 60.2`). The TPC-H SF=1 Cloud S3 row uses DataFusion's default settings (`pushdown_filters = false`) and standard `1M`-row Parquet row groups; the other DataFusion rows were not re-run and predate the harness's `--parquet-rg-rows` / `--df-pushdown-filters` flags (the TPC-H rows used `122,880`-row row groups with `pushdown_filters = true`; the ClickBench example still sets `pushdown_filters = true`). The DataFusion rows install none of ScanDAL's optimizer rules. Cloud S3 uses a realistic throttled `object_store` (`50 ms` TTFB, `100 MiB/s`; ScanDAL waste-guarded `256 KiB` gap / `16 MiB` max coalescing vs `object_store` `1 MiB` gap).

### Apache DataFusion 56 (vs. Native DataFusion Parquet)

| Benchmark | Native DataFusion (Parquet) | DataFusion + ScanDAL (Parquet) | DataFusion + ScanDAL (Vortex) |
| :--- | ---: | ---: | ---: |
| **TPC-H SF=1 · NVMe** (22q) | `382.8 ms` | `339.6 ms` (**1.13×** sum / **1.29×** gm) | **`226.5 ms`** (**1.69×** sum / **1.98×** gm) |
| **TPC-H SF=1 · Cloud S3** (22q, `1M` RGs) | `21.71 s` (`432` GETs · `2.02 GiB`) | `5.31 s` (**4.09×** · `353` GETs · **5.9×** less I/O) | **`4.69 s`** (**4.63×** · `243` GETs · **5.7×** less I/O · 22/22) |
| **TPC-H SF=10 · NVMe** (22q, 86.6M) | `3,373.6 ms` | `2,713.1 ms` (**1.24×** sum / **1.39×** gm) | **`1,548.0 ms`** (**2.18×** sum / **2.89×** gm) |
| **TPC-H SF=10 · Cloud S3** (22q, 86.6M) | `125.97 s` (`18,231` GETs) | `59.95 s` (**2.10×** sum / **3.15×** gm) | **`36.52 s`** (**3.45×** sum / **4.64×** gm · **11.0×** fewer GETs) |
| **ClickBench · NVMe** (43q, 100M) | `16.67 s` (`152.7 ms` gm) | `16.84 s` (**1.07×** gm · 26/43 wins) | **`14.04 s`** (**1.19×** sum / **1.47×** gm · 30/43 wins) |

### DuckDB v2.0 · 5-Way Multi-Format Storage Suite (6M rows, NVMe & Cloud S3)

| Suite | Native DuckDB (`.duckdb`) | Native DuckDB (`read_parquet`) | DuckDB + ScanDAL (`.duckdb`) | DuckDB + ScanDAL (Parquet) | DuckDB + ScanDAL (Vortex) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **NVMe** (5 queries) | **`9.23 ms`** | `27.01 ms` | `20.66 ms` (**1.31×** vs PQ) | `22.32 ms` (**1.21×** vs PQ) | **`15.00 ms`** (**1.80×** vs PQ) |
| **Cloud S3** (50 ms RTT, 5 queries) | `753.1 ms` (`180` GETs) | `664.5 ms` (`141` GETs) | `1,429.7 ms` (`43` GETs) | **`666.5 ms`** (**`69` GETs**) | `834.5 ms` (**`17` GETs**)* |

*\*On NVMe, native `.duckdb` is fastest in-RAM; on Cloud S3, `ScanDAL Parquet` (`SharedIoPump` + surviving-zone read announcement) matches native `read_parquet` (`666.5 ms` vs `664.5 ms`) at **2.0× fewer GETs** and beats both native `.duckdb` and `read_parquet` on Q1 & Q6 (`75.4 ms` vs `100.1 ms` / `121.8 ms`), while `ScanDAL Vortex` cuts GETs by **10.6×** (`17` vs `180`, **8.3×** fewer than `read_parquet`), with remaining Vortex Q6 latency due to sequential late-materialization RTTs across `> 1 MiB` column gaps.*

### DuckDB v2.0 · Full SQL Suites (NVMe)

| Benchmark | Native DuckDB (`.duckdb`) | Native DuckDB (`read_parquet`) | DuckDB + ScanDAL (Vortex) |
| :--- | ---: | ---: | ---: |
| **TPC-H SF=1** (22q) | **`193.3 ms`** (`7.25 ms` gm) | `432.3 ms` (`17.62 ms` gm) | **`233.7 ms`** (**1.85×** vs PQ · 22/22 wins · `0.83×` of `.duckdb`) |
| **ClickBench** (43q, 100M) | `18.74 s` (`85.1 ms` gm) | `23.57 s` (`174.2 ms` gm) | **`16.17 s`** (**1.46×** sum / **1.79×** gm vs PQ · **1.16×** faster sum than `.duckdb` · 40/43 wins) |

### Specialized Access Patterns & Standalone Readers

| Capability | Headline Result |
| :--- | :--- |
| **Standalone Parquet vs `parquet-rs`** | **12×–42×** faster on NVMe, up to **35×** fewer S3 GETs (`196×` on 38-leaf shredded Variant), **14/14** wins |
| **Multi-Query `ScanRuntime` + S3-FIFO Cache** | 7 concurrent TPC-H queries on S3 (`72 MiB` storage-agnostic S3-FIFO block cache): **21×** (Parquet) / **92×** (Vortex, `0` GETs) vs native DF PQ; **3.0×** lower NVMe RSS |
| **Point Lookups (`Probe::Random`)** | **`0.50 ms` p50** on S3 (**107×** faster, `99.7%` warm hit rate on Vortex; **20×** / `98.6%` on Parquet) |
| **LSM Compaction (`Merge`)** | **1.79×–2.39×** faster than DataFusion 56 + Parquet (`15.66 ms` / **`826.5 MiB/s`** on 80%-disjoint LWW) and **3.2×–4.1×** faster than decode+re-encode via zero-decode `PassthroughZone`s (plus hybrid `vortex-row` composite keys) |

> **Full per-query tables, optimizer rule ablations, memory profiles, and reproduction commands:** see [**`docs/BENCHMARKS.md`**](docs/BENCHMARKS.md).

---

## Feature & Completeness Matrices

Every capability below links directly to its technical deep dive in [**`docs/CAPABILITIES.md`**](docs/CAPABILITIES.md).

**Legend:** 🟢 Complete (default) &nbsp;·&nbsp; 🟡 Partial / Opt-in &nbsp;·&nbsp; 🔴 Planned &nbsp;·&nbsp; ⚪ N/A

### Host Engine Matrix

| Capability | Core (`scandal`) | Apache DataFusion (`scandal-datafusion`) | DuckDB (`vortex-duckdb` / `scandal-duckdb`) | Embedded / Custom Host |
| :--- | :---: | :---: | :---: | :---: |
| **Overall Readiness** | **🟢 Complete** | **🟢 Scan path complete** (rewrites opt-in) | **🟡 Core + Pushdowns** | **🟢 Complete** |
| ***[Execution, Scheduling & Memory](docs/CAPABILITIES.md#execution-scheduling--memory)*** | *Core* | *DataFusion 56* | *DuckDB v2.0* | *Custom Host* |
| [Sans-IO driver loop & 1-Scan N-Worker work-stealing](docs/CAPABILITIES.md#sans-io-execution-core--work-stealing) | 🟢 | 🟢 | 🟢 | 🟢 |
| [Bounded memory & host pool accounting (`FairSpillPool` / `DuckDbAllocator` / Pioneer)](docs/CAPABILITIES.md#bounded-memory-budgets--host-pool-accounting) | 🟢 | 🟡 (`FairSpillPool` via opt-in `DataFusionMemoryAccountant` runtime) | 🟡 (`DuckDbAllocator`; `DuckDbMemoryAccountant` counts but is uncapped) | 🟢 (`HostMemoryAccountant`) |
| [Shared `ScanRuntime`, S3-FIFO block cache & detach-on-retain](docs/CAPABILITIES.md#shared-scanruntime-s3-fifo-block-cache--detach-on-retain) | 🟢 | 🟡 (opt-in `ScandalTableConfig::with_runtime`) | 🟢 (process-wide runtime, `S3FifoCache`) | 🟢 |
| [Bidirectional coalescing, waste guard & dedicated I/O pump / AIMD](docs/CAPABILITIES.md#bidirectional-range-coalescing-waste-guard--aimd-concurrency) | 🟢 | 🟢 (`SharedIoPump`) | 🟡 (`DuckDbVfs` / HTTP) | 🟢 |
| [Host VFS / object-store bridge (`ObjectStore` / `DuckDbVfs`)](docs/CAPABILITIES.md#host-vfs--object-store-interop) | 🟢 (`HostIoDriver`) | 🟢 (`ObjectStore` + NVMe) | 🟢 (`DuckDbVfs` + HTTP) | 🟢 |
| [GPU-direct placement & split Host/VRAM budget](docs/CAPABILITIES.md#gpu-direct-placement--split-hostvram-budget) | 🟢 (`MemoryPlacement`) | 🔴 | 🔴 | 🟢 |
| ***[Filter Pushdown, Pruning & Runtime Dynamic Filters](docs/CAPABILITIES.md#filter-pushdown-pruning--runtime-dynamic-filters)*** | *Core* | *DataFusion 56* | *DuckDB v2.0* | *Custom Host* |
| [Late materialization & adaptive EWMA conjunct ordering](docs/CAPABILITIES.md#late-materialization--adaptive-ewma-conjunct-ordering) | 🟢 | 🟢 | 🟢 | 🟢 |
| [3VL zone pruning & partial satisfaction (`ConjunctSatisfaction::All`)](docs/CAPABILITIES.md#3vl-zone-pruning--partial-satisfaction) | 🟢 | 🟢 | 🟢 | 🟢 |
| [`OR` common-conjunct factoring & pushable envelope extraction](docs/CAPABILITIES.md#or-common-conjunct-factoring--pushable-envelope-extraction) | 🟢 | 🟢 | 🟢 | 🟢 |
| [Fused native `DynamicExpression` runtime join/Top-K pruning](docs/CAPABILITIES.md#fused-native-dynamic-runtime-filters) | 🟢 | 🟢 | 🟡 (Vortex table scan) | 🟢 |
| [Dictionary-values pushdown & cross-chunk `ShareId` reuse](docs/CAPABILITIES.md#dictionary-values-filter-pushdown--cross-chunk-sharing) | 🟢 | 🟢 | 🟢 | 🟢 |
| [Cost-gated secondary index / Bloom ROI gate](docs/CAPABILITIES.md#secondary-index--bloom-filter-cost-gated-roi-gate) | 🟢 | 🟡 (Parquet SBBF pruning; index path via test-only `RuntimeBloomFilterPushdown`) | 🟡 (Parquet SBBF pruning) | 🟢 |
| ***[Projection, Encodings & Nested Pushdowns](docs/CAPABILITIES.md#projection-encodings--complex-nested-pushdowns)*** | *Core* | *DataFusion 56* | *DuckDB v2.0* | *Custom Host* |
| [Arbitrary-depth `FieldMask` sub-field & shredded Variant pruning](docs/CAPABILITIES.md#arbitrary-depth-fieldmask-dremel-levels--shredded-variant-pruning) | 🟢 | 🟢 (`NestedFieldProjectionRule`) | 🟢 | 🟢 |
| [Narrowed `ScanQuery` pushdown & two-phase list assembly](docs/CAPABILITIES.md#narrowed-scanquery-pushdown--two-phase-list-assembly) | 🟢 | 🟢 | 🟢 | 🟢 |
| [Zero-copy encoding-preserving export (`Arrow` / DuckDB `ArrayExporter`) & virtual `row_idx`](docs/CAPABILITIES.md#zero-copy-encoding-preserving-export--virtual-row_idx) | 🟢 (`ArrayRef`) | 🟢 (Arrow zero-copy) | 🟢 (C++ `ArrayExporter`) | 🟢 |
| ***[Optimizer Rewrites & Access Patterns](docs/CAPABILITIES.md#optimizer-rewrites-deletes-schema-evolution--splits)*** | *Core* | *DataFusion 56* | *DuckDB v2.0* | *Custom Host* |
| [Best-first `TopK` file & zone scheduling (`PriorityOrder`)](docs/CAPABILITIES.md#best-first-topk-file--zone-scheduling) | 🟢 | 🟡 (`TopKZoneOrderRule`) | 🔴 | 🟢 |
| [Zero-I/O metadata & compressed aggregate pushdown](docs/CAPABILITIES.md#zero-io-metadata--compressed-aggregate-pushdown) | 🟢 | 🟡 (`AggregatePushdownRule`) | 🟡 (`aggregate_fn_pushdown`) | 🟢 |
| [Compressed-domain `DISTINCT` & Dictionary `GROUP BY`](docs/CAPABILITIES.md#compressed-domain-distinct--dictionary-group-by) | 🟢 | 🟡 (`ScandalGroupByExec`, single key) | 🔴 | 🟢 |
| [`UNNEST` pushdown (`Emit::Unnest`)](docs/CAPABILITIES.md#unnest-pushdown) | 🟢 | 🟡 (`ScandalUnnestRule`) | 🟡 (`unnest_pushdown`) | 🟢 |
| [Reverse scan & zonemap sort elimination](docs/CAPABILITIES.md#reverse-scan--zonemap-sort-elimination) | 🟢 | 🟡 (`ZonemapSortEliminationRule` / `ReverseScanRule`, experimental) | 🔴 | 🟢 |
| [Exact scan statistics & cardinality (`JoinSelection`)](docs/CAPABILITIES.md#exact-scan-statistics--cardinality-reporting) | 🟢 | 🟢 | 🟢 (cardinality) | 🟢 |
| [Balanced remote splits (`Splitter`, `0` footer GETs)](docs/CAPABILITIES.md#schema-evolution-default-columns--distributed-splits) | 🟢 | 🟡 (`ScandalPartition`) | 🟡 (morsel work-stealing) | 🟢 |
| [**`Probe::Random`** (point lookups + `S3-FIFO` + `ProbeRouter`)](docs/CAPABILITIES.md#proberandom-point-lookups-vector-hydration--proberouter) | 🟢 | 🟡 (`TopKLateMaterializeProbeRule`, experimental) | 🔴 | 🟢 (`scandal-ffi`) |
| [**`Probe::Sorted`** (compressed-domain semi/anti-join)](docs/CAPABILITIES.md#probesorted-compressed-domain-semi-join--anti-join) | 🟢 | 🟡 (`SortedProbeJoinRule`, `probe` feature) | 🔴 | 🟢 |
| [**`Merge`** (zero-recompression LSM compaction)](docs/CAPABILITIES.md#merge-zero-recompression-k-way-lsm-compaction) | 🟢 | ⚪ | ⚪ | 🟢 |

### Storage & Table Format Matrix

| Capability | Vortex (`scandal-vortex`) | Parquet (`scandal-parquet`) | Iceberg (`scandal-iceberg`) | `.duckdb` (`scandal-duckdb-format`) | ORC (`scandal-orc`) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Overall Readiness** | **🟢 Complete** | **🟢 Complete** | **🟡 Table Layer** | **🟡 Experimental** | **🟡 Experimental** |
| [Zero-eager-I/O lazy 1-RTT open (`Plan::Lazy` / `ByteRead::Suffix`)](docs/CAPABILITIES.md#zero-eager-io-lazy-open--ok-struct-pruning) | 🟢 | 🟢 | 🟢 (snapshot/manifest) | 🟢 (1-RTT pipelined) | 🟢 |
| [`O(K)` lazy struct column pruning (`FieldTable`)](docs/CAPABILITIES.md#zero-eager-io-lazy-open--ok-struct-pruning) | 🟢 | 🟢 | 🟢 (delegates) | 🟢 | 🟢 |
| [Bidirectional coalescing & narrow-projection waste guard](docs/CAPABILITIES.md#bidirectional-range-coalescing-waste-guard--aimd-concurrency) | 🟢 | 🟢 | 🟢 | 🟢 | 🟢 |
| [Cross-chunk dictionary sharing & value-before-code pushdown (`Plan::Dict`)](docs/CAPABILITIES.md#dictionary-values-filter-pushdown--cross-chunk-sharing) | 🟢 | 🟢 | 🟢 (delegates) | 🟡 (dict segments) | 🔴 |
| [Nested `Struct`/`List`, Dremel levels & shredded Variant leaf pruning](docs/CAPABILITIES.md#arbitrary-depth-fieldmask-dremel-levels--shredded-variant-pruning) | 🟢 | 🟢 (Dremel + Variant) | 🟢 (delegates) | 🟡 (flat + core types) | 🟡 (flat types) |
| [3VL zone stats (`falsify` + `satisfy` interior skip + IEEE-754 float)](docs/CAPABILITIES.md#3vl-zone-pruning--partial-satisfaction) | 🟢 | 🟢 (RG + PageIndex) | 🟢 (partition + file stats) | 🟢 (row-group min/max) | 🟢 (stripe stats) |
| [Secondary index & Bloom ROI gate (`EvidenceSource::eval_index`)](docs/CAPABILITIES.md#secondary-index--bloom-filter-cost-gated-roi-gate) | 🟡 (test-only per-zone Bloom index) | 🟢 (PageIndex + SBBF) | 🟡 (reuses Parquet Bloom store) | 🔴 | 🔴 |
| [Nested element zonemap & `ScanQuery` sub-layout pushdown](docs/CAPABILITIES.md#narrowed-scanquery-pushdown--two-phase-list-assembly) | 🟢 | 🟡 (leaf Dremel pruning) | 🟢 (delegates) | 🔴 | 🔴 |
| [Zero-I/O metadata aggregate folding](docs/CAPABILITIES.md#zero-io-metadata--compressed-aggregate-pushdown) | 🟢 | 🟢 | 🟢 | 🟢 | 🟡 |
| [Best-first `PriorityOrder` extreme-stat scheduling](docs/CAPABILITIES.md#best-first-topk-file--zone-scheduling) | 🟢 | 🟢 | 🟢 (delegates) | 🟢 | 🟡 |
| [Row-level positional deletes & Roaring deletion vectors (`Plan::Deleted`)](docs/CAPABILITIES.md#positional-deletes--roaring-deletion-vectors) | 🟢 | 🟢 | 🟢 (pos deletes + Puffin DV) | 🟢 (delete vectors) | ⚪ |
| [Schema evolution & default column synthesis (`RemapFieldTable`)](docs/CAPABILITIES.md#schema-evolution-default-columns--distributed-splits) | 🟢 | 🟢 | 🟢 (field-ID evolution) | 🟡 | 🔴 |
| [**`Probe::Random`** (row-granular seek & sparse `IncludeByIndex`)](docs/CAPABILITIES.md#proberandom-point-lookups-vector-hydration--proberouter) | 🟢 | 🟢 | 🟡 | 🟢 | 🔴 |
| [**`Probe::Sorted`** (compressed-domain galloping semi/anti-join)](docs/CAPABILITIES.md#probesorted-compressed-domain-semi-join--anti-join) | 🟢 | 🟢 | 🟡 | 🟢 | 🔴 |
| [**`Merge`** (zero-recompression `PassthroughZone`)](docs/CAPABILITIES.md#merge-zero-recompression-k-way-lsm-compaction) | 🟢 | 🟡 | ⚪ | 🟢 (incl. mixed VX+DDB) | 🔴 |
| [Reverse-order encoding canonicalization](docs/CAPABILITIES.md#reverse-scan--zonemap-sort-elimination) | 🔴 | 🔴 | ⚪ | 🔴 | 🔴 |
| [GPU-direct segment placement (`MemoryPlacement::Device`)](docs/CAPABILITIES.md#gpu-direct-placement--split-hostvram-budget) | 🟢 | 🟡 (raw page buffers) | ⚪ | 🔴 | 🔴 |

---

## Roadmap: Future Hosts & Formats

The `N + M` architecture is designed to grow on both sides of the core without multiplying integration effort. Beyond DataFusion, DuckDB, and the five formats implemented today, we intend to support:

### Target Host Engines

| Host Engine | Integration Path & Key Wins |
| :--- | :--- |
| **Apache Spark** | DataSource V2 / FFI bridge (plus native accelerators such as Comet & Gluten): zero-footer-GET driver planning via `Splitter`, coalesced cloud S3 scans, and runtime join-filter pushdown across Vortex, Parquet, and Iceberg. |
| **Trino** | C ABI / FFI connector: zero-eager-I/O split scheduling, bounded memory accounting into Trino's memory pools, dynamic filter pushdown, and shared S3-FIFO block caching across workers. |
| **ClickHouse** | C++ `IInputFormat` / object-storage bridge: vectorized export (`ArrayRef` encoding preservation), `Plan::Dict` custom host-function pushdown, and range-coalesced remote reads. |
| **Velox & PostgreSQL** | Native C++ / C FFI connectors bringing shared columnar scans, deletion vectors, and late materialization to Velox-based engines and Postgres analytical extensions / FDWs. |
| **Polars & Python (Arrow C Data)** | Zero-copy Arrow streaming with S3-FIFO caching and `Probe::Random` point lookups for single-node dataframes, feature stores, and multimodal ML dataloaders. |

### Target Storage & Table Formats

| Format / Table Layer | Planned Scope |
| :--- | :--- |
| **Delta Lake & Apache Hudi** | Table-layer lowerers (alongside `scandal-iceberg`) mapping transaction logs, deletion vectors (`Plan::Deleted`), and field-ID schema evolution onto `scandal-parquet` and `scandal-vortex`. |
| **Lance & Nimble** | Columnar & AI-native layout lowerers targeting `Probe::Random` vector hydration, wide-schema `O(K)` pruning, and deep nested / multimodal encodings. |
| **CSV, JSON & Avro** | Byte-range split readers sharing the same `IoScheduler`, `SegmentBudget`, and `ScanRuntime` so mixed-format query engines account for every byte in one pool. |
| **GPU-Direct Layouts (`MemoryPlacement::Device`)** | End-to-end host-to-VRAM placement and split budgets wired from `scandal-vortex` and `scandal-parquet` into GPU-accelerated host engines. |

---

## Architecture: Three First-Class Access Patterns

Everything in [`crates/scandal`](crates/scandal) compiles into a single concrete `enum Plan` (no manual vtables, no syscalls, no hidden runtime spawns inside the core) and executes through three access patterns:

1. **`Scan`** — Unordered or ordered analytical scans with work-stealing morsels, adaptive EWMA conjunct ordering, late materialization, `Plan::Dict` value-before-code filtering, `Emit::Unnest`, and live dynamic runtime join-filter pruning.
2. **`Probe`** — `Probe::Random` for high-throughput point lookups backed by a scan-resistant S3-FIFO block cache and bounded-load consistent-hash `ProbeRouter`; `Probe::Sorted` for merge-style semi-join (`Include`) and anti-join (`Exclude`) lookups over sorted keys.
3. **`Merge`** — K-way sorted LSM compaction via a loser tree that detects non-overlapping key zones and forwards compressed segments directly as zero-decode, zero-recompression `PassthroughZone`s.

---

## Workspace Layout

| Layer | Crate | Description |
| :--- | :--- | :--- |
| **Core** | [`crates/scandal`](crates/scandal) | Sans-IO scan core (`Plan`, `Scan`, `Probe`, `Merge`, `IoScheduler`, `SegmentBudget`, `FairSpillPool`, `S3FifoCache`, `ScanRuntime`, pure `kernel/` algorithms) |
| **Formats** | [`crates/scandal-vortex`](crates/scandal-vortex) | Vortex file & layout lowerer (zone maps, `Plan::Dict`, Evidence ROI gate, `Probe`, `Merge`) |
| **Formats** | [`crates/scandal-parquet`](crates/scandal-parquet) | Parquet lowerer (PageIndex, Bloom filters, Dremel nested/Variant, `Plan::Dict`, `Probe`) |
| **Formats** | [`crates/scandal-iceberg`](crates/scandal-iceberg) | Iceberg table layer (manifest pruning, positional deletes, Puffin Roaring deletion vectors) |
| **Formats** | [`crates/scandal-duckdb-format`](crates/scandal-duckdb-format) | Pure-Rust `.duckdb` storage reader (`Scan`, `Probe`, `Merge`, deletes, 1-RTT cloud open) |
| **Formats** | [`crates/scandal-orc`](crates/scandal-orc) | Experimental ORC stripe lowerer (stripe statistics; no Bloom filters yet) |
| **Hosts** | [`crates/scandal-datafusion`](crates/scandal-datafusion) | DataFusion 56 `TableProvider`, `ScandalExec`, `ScanRuntime`, and opt-in physical optimizer rules. `register_scandal_rules` installs `ScandalOptimizerRules` (`ScandalUnnest`, `TopKZoneOrder`, `NestedFieldProjection`, `AggregatePushdown` incl. single-key `GROUP BY`/`DISTINCT` via `ScandalGroupByExec`; `SortedProbeJoin` with the `probe` feature). Experimental `register_scandal_new_rules` (`ZonemapSortElimination`/`ReverseScan`, `TopKLateMaterializeProbe`, `RuntimeBloomFilterPushdown`) is exercised by tests only. A plain `ScandalTableProvider` installs no rules |
| **Hosts** | [`crates/scandal-ffi`](crates/scandal-ffi) | Thin C ABI (`cdylib`/`staticlib`, [`include/scandal.h`](crates/scandal-ffi/include/scandal.h)) exporting `Scan`, `Probe::Random`, `Splitter`, and custom C I/O callbacks over the Arrow C Data Interface (`FFI_ArrowArrayStream`) |
| **Hosts** | [`crates/vortex-datafusion`](crates/vortex-datafusion) | Vendored DataFusion expression/statistics/pruning bridge for Vortex |
| **Hosts** | [`crates/scandal-duckdb`](crates/scandal-duckdb) | Multi-format DuckDB v2.0 table functions (`scandal_vortex`, `scandal_parquet`, `scandal_duckdb`, with `filter :=` and `row_limit :=`) registered by the library call `register_scandal_functions`, over one process-wide `ScanRuntime` and block cache; exports via native C++ `ArrayExporter` *(standalone crate; not a loadable extension)* |
| **Hosts** | [`crates/vortex-duckdb`](crates/vortex-duckdb) | Vendored DuckDB C++ bridge (`ArrayExporter`, `DuckDbAllocator`, `DuckDbVfs`, aggregate & unnest pushdowns) *(standalone crate)* |
| **Benchmarks** | [`crates/scandal-bench`](crates/scandal-bench) | Full TPC-H, ClickBench, Cloud S3, multi-query runtime, `Probe`, `Merge`, and memory-budget benchmark suite |

---

## Quickstart

### Run the Test Suite

```bash
# Core, all 5 format lowerers, DataFusion integration, and benchmark E2E tests
cargo test --workspace

# DuckDB integration & native C++ bridge tests (standalone crates)
cargo test --manifest-path crates/vortex-duckdb/Cargo.toml
cargo test --manifest-path crates/scandal-duckdb/Cargo.toml
```

### Run Headline Benchmarks

```bash
# DataFusion 56 TPC-H (SF=1 & SF=10) and ClickBench (NVMe & simulated S3)
cargo bench -p scandal-bench --bench datafusion_tpch_clickbench

# The headline TPC-H SF=1 Cloud S3 row (1M-row RGs, DataFusion default pushdown_filters=false)
cargo bench -p scandal-bench --bench datafusion_tpch_clickbench -- --store s3 --only tpch --iters 3 --parquet-rg-rows 1000000 --df-pushdown-filters false

# DuckDB v2.0 5-way storage & scan suite (NVMe & Cloud S3)
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_scandal_bench
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_s3_5way

# Standalone Parquet vs parquet-rs
cargo bench -p scandal-bench --bench parquet_vs_native
```

---

## Documentation

- [**`docs/CAPABILITIES.md`**](docs/CAPABILITIES.md) — Complete technical reference for every execution, I/O coalescing, S3-FIFO caching, 3VL pruning, nested pushdown, optimizer rule, `Probe`, and `Merge` capability in ScanDAL.
- [**`docs/BENCHMARKS.md`**](docs/BENCHMARKS.md) — Full per-query TPC-H, ClickBench, DuckDB, standalone Parquet, multi-query runtime, `Probe`, and `Merge` benchmark tables and reproduction commands.
- [**`docs/DESIGN.md`**](docs/DESIGN.md) — Architecture specification of the sans-IO `Plan` IR, scheduling, I/O coalescing, and memory budgeting.
- [**`docs/BLOG_SCAN_ENGINE_MXN.md`**](docs/BLOG_SCAN_ENGINE_MXN.md) — Deep dive on collapsing the `N × M` scan problem into `N + M`.
- [**`docs/explainer/`**](docs/explainer/index.html) — *The ScanDAL Explainer*, a multi-page visual tutorial with a TPC-H Q6 walkthrough. GitHub Pages serves it from `docs/`; open `docs/explainer/index.html` locally.

---

## License

Licensed under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0).
