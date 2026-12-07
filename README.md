# Scandal (`vortex-scan`)

**One sans-IO columnar scan engine for every query engine and every storage format.**

Built by [Spiral](https://spiraldb.com) alongside [Vortex](https://github.com/vortex-data/vortex), **Scandal** replaces the brittle `N × M` matrix of per-engine, per-format file readers with a single shared execution core. Every query engine gets cloud-native range coalescing, dynamic join-filter pruning, bounded memory budgets, late materialization, and multi-query caching — across Vortex, Parquet, Iceberg, `.duckdb`, ORC, and custom layouts.

---

## Why an M + N Scan Engine?

Today, every analytical engine re-implements the hardest parts of columnar I/O — footer caching, HTTP range coalescing, 3VL statistics pruning, dynamic runtime filters, memory-bounded prefetch, and deletion vectors — separately for every storage format.

Scandal factors the scan layer into a **pure, sans-IO Rust core** (`crates/scandal`) with clean trait boundaries for both sides:

```mermaid
flowchart LR
    subgraph Engines["Query & Compute Engines (N)"]
        direction TB
        DF["Apache DataFusion"]
        DK["DuckDB"]
        EMB["Custom / Embedded Hosts"]
        FUT["Spark · Velox · ClickHouse · Postgres (Planned)"]
    end

    subgraph Core["Spiral Scan Engine · scandal (Sans-IO Core)"]
        direction TB
        P["Plan IR & 3VL Pruning — Static · Dynamic · Evidence ROI"]
        S["Execution & Pushdowns — Late Mat · Dict · Unnest · Agg · TopK"]
        IO["I/O & Memory Runtime — Coalescing · FairSpillPool · S3-FIFO"]
    end

    subgraph Formats["Storage & Table Formats (M)"]
        direction TB
        VX["Vortex"]
        PQ["Apache Parquet"]
        ICE["Apache Iceberg"]
        DDB[".duckdb Storage"]
        ORC["Apache ORC"]
    end

    DF --> Core
    DK --> Core
    EMB --> Core
    FUT -.-> Core

    Core --> VX
    Core --> PQ
    Core --> ICE
    Core --> DDB
    Core --> ORC
```

- **For format authors**: lower your layout once into `enum Plan`, and immediately run inside DataFusion, DuckDB, and custom Rust/C++ hosts with work-stealing, coalesced S3 I/O, and dynamic filter pushdown.
- **For engine authors**: integrate one pull-based or stream-based host adapter, and read Vortex, Parquet, Iceberg, `.duckdb`, and ORC — even mixed inside a single table scan — faster than native format readers.

---

## Headline Performance

Measured on Apple M5 Max against **native engine readers** (`DataFusion 56` Parquet, `DuckDB v2.0` `read_parquet` & native `.duckdb`, and `parquet-rs 60.2`). Cloud S3 uses a realistic throttled `object_store` (`50 ms` TTFB, `100 MiB/s`, `1 MiB` coalescing).

### Apache DataFusion 56 (vs. Native DataFusion Parquet)

| Benchmark | Native DF (Parquet) | DF + Scandal (Parquet) | DF + Scandal (Vortex) |
| :--- | ---: | ---: | ---: |
| **TPC-H SF=1 · NVMe** (22q) | `382.8 ms` | `339.6 ms` (**1.13×** sum / **1.29×** gm) | **`226.5 ms`** (**1.69×** sum / **1.98×** gm) |
| **TPC-H SF=1 · Cloud S3** (22q) | `37.27 s` (`2,005` GETs) | `11.15 s` (**3.34×** · **8.6×** fewer GETs) | **`6.73 s`** (**5.54×** · **9.5×** fewer GETs · 22/22) |
| **TPC-H SF=10 · NVMe** (22q, 86.6M) | `3,373.6 ms` | `2,713.1 ms` (**1.24×** sum / **1.39×** gm) | **`1,548.0 ms`** (**2.18×** sum / **2.89×** gm) |
| **TPC-H SF=10 · Cloud S3** (22q, 86.6M) | `125.97 s` (`18,231` GETs) | `59.95 s` (**2.10×** sum / **3.15×** gm) | **`36.52 s`** (**3.45×** sum / **4.64×** gm · **11.0×** fewer GETs) |
| **ClickBench · NVMe** (43q) | `11.45 s` | — | **`6.77 s`** (**1.69×** sum / **1.79×** gm · 39/43) |

### DuckDB v2.0 (vs. Native DuckDB `read_parquet` & `.duckdb`)

| Benchmark | Native DuckDB (`read_parquet`) | DuckDB + Scandal (Parquet) | DuckDB + Scandal (`.duckdb`) | DuckDB + Scandal (Vortex) |
| :--- | ---: | ---: | ---: | ---: |
| **5-Query Storage Suite · NVMe** (6M rows) | `27.01 ms` | `22.32 ms` (**1.21×** · 5/5) | `20.66 ms` (**1.31×** vs PQ)* | **`15.00 ms`** (**1.80×** · 5/5) |
| **TPC-H SF=1 · NVMe** (22q) | `411.8 ms` | — | — | **`231.6 ms`** (**1.78×** sum / **1.82×** gm · 22/22) |
| **ClickBench · NVMe** (43q) | `11.09 s` | — | — | **`7.15 s`** (**1.55×** sum / **1.93×** gm · 40/43) |

*\*Native in-RAM DuckDB `.duckdb` runs the 5-query suite in `9.23 ms`; `scandal-db` uses pure-Rust scalar decoders and fresh `pread`s yet still beats `read_parquet` on 5/5 queries.*

### Specialized Access Patterns & Standalone Readers

| Capability | Headline Result |
| :--- | :--- |
| **Standalone Parquet vs `parquet-rs`** | **12×–42×** faster on NVMe, up to **35×** fewer S3 GETs (`196×` on 38-leaf shredded Variant), **14/14** wins |
| **Multi-Query `ScanRuntime` + `S3FifoCache`** | 7 concurrent TPC-H queries on S3 (`72 MiB` cache): **21×** (Parquet) / **92×** (Vortex, `0` GETs) vs native DF PQ; **3.0×** lower NVMe RSS |
| **Point Lookups (`Probe::Random`)** | **`0.50 ms` p50** on S3 (**107×** faster, `99.7%` warm hit rate on Vortex; **20×** / `98.6%` on Parquet) |
| **LSM Compaction (`Merge`)** | **3.2×–4.1×** faster (`746 MiB/s`) via zero-decode, zero-recompression `PassthroughZone`s |

> **Full per-query tables, optimizer rule ablations, memory profiles, and reproduction commands:** see [**`docs/BENCHMARKS.md`**](docs/BENCHMARKS.md).

---

## Feature & Completeness Matrices

**Legend:** 🟢 Complete (default) &nbsp;·&nbsp; 🟡 Partial / Opt-in &nbsp;·&nbsp; 🔴 Planned &nbsp;·&nbsp; ⚪ N/A

### Host Engine Matrix

| Capability | Core (`scandal`) | Apache DataFusion | DuckDB (`vortex-duckdb` / `scandal-duckdb`) | Embedded / Custom Host |
| :--- | :---: | :---: | :---: | :---: |
| **Overall Readiness** | **🟢 Complete** | **🟢 Production-Ready** | **🟡 Core + Pushdowns** | **🟢 Complete** |
| **Execution & Runtime** | | | | |
| Sans-IO pull/step execution core | 🟢 | 🟢 | 🟢 | 🟢 |
| Work-stealing morsel scheduler | 🟢 | 🟢 | 🟢 | 🟢 |
| Bounded memory budget (`SegmentBudget` / `FairSpillPool`) | 🟢 | 🟢 | 🟡 (`DuckDbAllocator`) | 🟢 |
| Multi-query `ScanRuntime` + `S3FifoCache` | 🟢 | 🟢 | 🔴 | 🟢 |
| Dedicated I/O pump & AIMD concurrency | 🟢 | 🟢 | 🟡 (`DuckDbVfs`) | 🟢 |
| Native zero-copy vector export | 🟢 (`ArrayRef`) | 🟢 (Arrow zero-copy) | 🟢 (C++ `ArrayExporter`) | 🟢 |
| Heterogeneous multi-format table scan | 🟢 | 🟢 (5 formats in 1 scan) | 🟡 (Vortex/PQ/`.duckdb`) | 🟢 |
| **Query Pushdowns** | | | | |
| Column & nested struct/variant projection | 🟢 | 🟢 (nested opt-in rule) | 🟢 | 🟢 |
| 3VL filter pushdown & late materialization | 🟢 | 🟢 | 🟢 | 🟢 |
| Dynamic join-filter pushdown | 🟢 | 🟢 | 🟡 (Vortex table scan) | 🟢 |
| `LIMIT` / early stop cancellation | 🟢 | 🟢 | 🟢 | 🟢 |
| `TopK` zone-ordered scan | 🟢 | 🟡 (opt-in rule) | 🔴 | 🟢 |
| Aggregate pushdown (`COUNT`/`MIN`/`MAX`/`SUM`) | 🟢 | 🟡 (opt-in rule) | 🟡 (`aggregate_fn_pushdown`) | 🟢 |
| Encoded / dictionary pushdown (`Plan::Dict`) | 🟢 | 🟢 | 🟢 | 🟢 |
| `UNNEST` pushdown (`Emit::Unnest`) | 🟢 | 🟡 (`VortexUnnestOptimizeRule`) | 🟡 (`unnest_pushdown`) | 🟢 |
| Exact scan statistics (`JoinSelection`) | 🟢 | 🟢 | 🟢 (cardinality) | 🟢 |
| **Access Patterns** | | | | |
| `Scan` (unordered & ordered) | 🟢 | 🟢 | 🟢 | 🟢 |
| `Probe::Random` & `Probe::Sorted` (semi/anti-join) | 🟢 | 🟡 (`SortedProbeRule`) | 🔴 | 🟢 |
| `Merge` (k-way zero-recompression compaction) | 🟢 | ⚪ | ⚪ | 🟢 |

### Storage & Table Format Matrix

| Capability | Vortex (`scandal-vortex`) | Parquet (`scandal-parquet`) | Iceberg (`scandal-iceberg`) | `.duckdb` (`scandal-duckdb-format`) | ORC (`scandal-orc`) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Overall Readiness** | **🟢 Complete** | **🟢 Complete** | **🟡 Table Layer** | **🟡 Experimental** | **🟡 Experimental** |
| Lazy footer / metadata open & caching | 🟢 | 🟢 | 🟢 (snapshot/manifest) | 🟢 (1-RTT pipelined) | 🟢 |
| Column & nested struct/list projection | 🟢 | 🟢 (incl. Variant) | 🟢 (delegates) | 🟡 (flat + core types) | 🟡 (flat types) |
| Coarse pruning (zones / row groups / stripes) | 🟢 | 🟢 | 🟢 (partition & stats) | 🟢 | 🟢 |
| Fine-grained pruning (page index / Bloom / ROI gate) | 🟢 (zone maps + ROI) | 🟢 (PageIndex + Bloom) | 🟢 (delegates) | 🟡 (zone min/max) | 🟡 (Bloom) |
| Encoded / dictionary evaluation (`Plan::Dict`) | 🟢 | 🟢 | 🟢 (delegates) | 🟡 (dict segments) | 🔴 |
| Exact 0-I/O metadata aggregates | 🟢 | 🟢 | 🟢 | 🟢 | 🟡 |
| Positional deletes & deletion vectors | 🟢 | 🟢 | 🟢 (pos deletes + Puffin DV) | 🟢 (delete vectors) | ⚪ |
| `Probe::Random` (point lookups + cache) | 🟢 | 🟢 | 🟡 | 🟢 | 🔴 |
| `Probe::Sorted` (semi / anti-join) | 🟢 | 🟢 | 🟡 | 🟢 | 🔴 |
| `Merge` (zero-decode `PassthroughZone`) | 🟢 | 🟡 | ⚪ | 🟢 (incl. mixed VX+DDB) | 🔴 |
| Object-store coalescing & fault recovery | 🟢 | 🟢 | 🟢 | 🟢 | 🟢 |

---

## Architecture: Three First-Class Access Patterns

Everything in `crates/scandal` compiles into a single concrete `enum Plan` (no manual vtables, no syscalls, no hidden runtime spawns inside the core) and executes through three access patterns:

1. **`Scan`** — Unordered or ordered analytical scans with work-stealing morsels, adaptive EWMA conjunct ordering, late materialization, `Plan::Dict` value-before-code filtering, `Emit::Unnest`, and live dynamic join-filter pruning.
2. **`Probe`** — `Probe::Random` for high-throughput point lookups backed by a scan-resistant `S3FifoCache` and consistent-hash `ProbeRouter`; `Probe::Sorted` for merge-style semi-join (`Include`) and anti-join (`Exclude`) lookups over sorted keys.
3. **`Merge`** — K-way sorted LSM compaction via a loser tree that detects non-overlapping key zones and forwards compressed segments directly as zero-decode, zero-recompression `PassthroughZone`s.

---

## Workspace Layout

| Layer | Crate | Description |
| :--- | :--- | :--- |
| **Core** | [`crates/scandal`](crates/scandal) | Sans-IO scan core (`Plan`, `Scan`, `Probe`, `Merge`, `IoScheduler`, `SegmentBudget`, `FairSpillPool`, `S3FifoCache`, `ScanRuntime`, pure `kernel/` algorithms) |
| **Formats** | [`crates/scandal-vortex`](crates/scandal-vortex) | Vortex file & layout lowerer (zone maps, `Plan::Dict`, Evidence ROI gate, `Probe`, `Merge`) |
| | [`crates/scandal-parquet`](crates/scandal-parquet) | Parquet lowerer (PageIndex, Bloom filters, Dremel nested/Variant, `Plan::Dict`, `Probe`) |
| | [`crates/scandal-iceberg`](crates/scandal-iceberg) | Iceberg table layer (manifest pruning, positional deletes, deletion vectors) |
| | [`crates/scandal-duckdb-format`](crates/scandal-duckdb-format) | Pure-Rust `.duckdb` storage reader (`Scan`, `Probe`, `Merge`, deletes, 1-RTT S3 open) |
| | [`crates/scandal-orc`](crates/scandal-orc) | Experimental ORC stripe & Bloom-filter lowerer |
| **Hosts** | [`crates/scandal-datafusion`](crates/scandal-datafusion) | DataFusion 56 `TableProvider`, `ScandalExec`, `ScanRuntime`, and physical optimizer rules (`NestedFieldProjection`, `TopKZoneOrder`, `AggregatePushdown`, `SortedProbe`, `Unnest`) |
| | [`crates/scandal-duckdb`](crates/scandal-duckdb) | Multi-format DuckDB v2.0 extension (`scandal_vortex`, `scandal_parquet`, `scandal_duckdb`) via native C++ `ArrayExporter` *(standalone crate)* |
| | [`crates/vortex-duckdb`](crates/vortex-duckdb) | Vendored DuckDB C++ bridge (`ArrayExporter`, `DuckDbAllocator`, `DuckDbVfs`, aggregate & unnest pushdowns) *(standalone crate)* |
| **Benchmarks** | [`crates/scandal-bench`](crates/scandal-bench) | Full TPC-H, ClickBench, S3, multi-query runtime, probe, LSM compaction, and memory-budget benchmark suite |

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

# DuckDB v2.0 5-way storage & scan suite (Parquet, Vortex, .duckdb)
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_scandal_bench

# Standalone Parquet vs parquet-rs
cargo bench -p scandal-bench --bench parquet_vs_native
```

---

## Documentation

- [**`docs/BENCHMARKS.md`**](docs/BENCHMARKS.md) — Full per-query TPC-H, ClickBench, DuckDB, standalone Parquet, multi-query runtime, `Probe`, and `Merge` benchmark tables and reproduction commands.
- [**`docs/DESIGN.md`**](docs/DESIGN.md) — Architecture specification of the sans-IO `Plan` IR, scheduling, I/O coalescing, and memory budgeting.
- [**`docs/BLOG_SCAN_ENGINE_MXN.md`**](docs/BLOG_SCAN_ENGINE_MXN.md) — Deep dive on collapsing the `M × N` scan problem.
- [**`docs/explainer/index.html`**](docs/explainer/index.html) — Interactive visual explainer and Q6 walkthrough.

---

## License

Licensed under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0).
