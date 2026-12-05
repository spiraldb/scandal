# `scandal`

**A shared, storage-physics-aware sans-IO columnar scan engine** that collapses the $M \times N$ duplication across storage formats ($M$) and query engines ($N$) into $M + N$ modular crates.

Instead of repeating I/O scheduling, coalescing, memory-bounded prefetch, two-sided predicate/dictionary pruning, dynamic join filters, nested/unnest decoding, and straggler-free work-stealing for every `(format, engine)` pair, `scandal` puts those mechanics in one sans-IO core and exposes clean, dyn-compatible traits for formats and hosts.

> **Interactive Architecture Explainer:** Open [`docs/explainer/index.html`](docs/explainer/index.html) directly in any browser (6 chapters, zero external CDN dependencies, works over `file://` and GitHub Pages).

---

## Workspace Architecture (8 Acyclic Crates)

| Crate | Role |
| :--- | :--- |
| [`scandal`](crates/scandal) | Slim sans-IO core (`Plan`, `Evidence`, `MorselRunner`, `IoScheduler`, `SegmentBudget`, `S3FifoCache`, `Probe`, `Merge`). Compiles with `--no-default-features` in `< 1s` with zero format or Arrow dependencies. |
| [`scandal-vortex`](crates/scandal-vortex) | Vortex format adapter (`LeafNode`, `LazyNode`, `ZoneSource`, `FieldTable`, `NestedNode`, `VortexLayoutLowerer`, `VortexSortedProbeExt`, `VortexMergeExt`; zero Arrow or C/C++ dependencies). |
| [`scandal-parquet`](crates/scandal-parquet) | Parquet v1/v2 adapter (direct `vortex-buffer` / `VarBinView` page decode with zero Arrow arrays on the decode hot path, `parquet` / `arrow-schema` for footer & Dremel schema interop, 1-GET RowGroup coalescing, `ShreddedPack`, `SBBF` Bloom, `S1` Variant `FieldTable`). |
| [`scandal-iceberg`](crates/scandal-iceberg) | Apache Iceberg v3 + Puffin Roaring64 deletion vectors (`DeleteSource`, `R7` pruning before delete I/O, $O(\text{runs})$ `RoaringBitmap::next_range()`; zero Arrow or C/C++ dependencies). |
| [`scandal-orc`](crates/scandal-orc) | Apache ORC adapter (`1-RTT` coalesced `StripeFooter + IndexStreams`, 10K-row `RowIndex` pruning; zero Arrow or C/C++ dependencies). |
| [`scandal-duckdb-format`](crates/scandal-duckdb-format) | Pure-Rust `#![forbid(unsafe_code)]` `.duckdb` v1.5.2 format adapter covering all 3 patterns (`Scan` + `Probe::{Sorted, Random}` + `Merge` via `DuckDbMergeExt`, `RowVersionManager` deletes; zero Arrow or C/C++ dependencies). |
| [`scandal-datafusion`](crates/scandal-datafusion) | Apache DataFusion 56 `TableProvider` & `ExecutionPlan` (`SharedIoPump`, `DynamicFilter` + `DynamicBloom` pushdown, 5-format `ScandalExec(Mixed)` via optional `iceberg`/`orc`/`duckdb` features). |
| [`scandal-bench`](crates/scandal-bench) | Divan microbenches, DataFusion 56 22/22 TPC-H & ClickBench SQL suite, `runtime_bench`, `optimizer_rules_bench`, `probe_bench`, and cross-format integration suites. |

*(Standalone host/reference crates outside the CI workspace: [`scandal-duckdb`](crates/scandal-duckdb) C-API `VTab` host and [`scandal-postgres`](crates/scandal-postgres) heap TID reference adapter.)*

---

## Three Storage Access Patterns

1. **`Scan`** — Full/filtered/projected table scans with two-sided `Evidence` (`falsify` & `satisfy`), `Plan::Dict` values-first probing, `Frontier` bisect-on-steal (`AtomicU64` CAS), `OrderBuffer` + `SpanGuard`, and fanout-bounded `ListPack` / `ShreddedPack` nested unnesting.
2. **`Probe` (`Sorted` & `Random`)** —
   - `Probe::Sorted`: Asymmetric `ZoneGallop` + compressed `ALP`/`FoR`/`FSST` in-place binary search with `MatchMode::{Include, Exclude}` (semi-join & anti-join complement).
   - `Probe::Random`: Streaming unsorted `_row_id` / composite keys with zero read-ahead (`CoalesceConfig::point_probe()`), `S3FifoCache` protecting `CacheTier::Pinned(Footer | ZoneMap | Bloom | DictValues)`, and `ProbeRouter` (Jump Consistent Hash + bounded-load spillover).
3. **`Merge`** — Multi-way sorted LSM compaction (`SliceMerger`) with 0-decode `PassthroughZone` emission and `MergePolicy::{LastWriteWins, KeepAll, Combine}` late payload skipping.

---

## Headline Results (Apple M5 Max)

- **Full 22/22 TPC-H Double Clean Sweep (`scandal-datafusion`)**:
  - **Cloud S3 (`s3_50ms`, `SF=1.0`, fair `object_store::coalesce_ranges`)**: `scandal-df-vx` (**`6.73 s`**, **`211` GETs**, `444.7 MiB`, **`5.54×` total** vs `df-parquet` at `37.27 s` / `2,005` GETs / `2,174 MiB` = **`9.50×` fewer GETs**; **`3.56×` total** vs `vortex-datafusion` at `23.96 s` / `511` GETs / `2,260 MiB` = **`5.08×` fewer MiB**, **`22/22` sweep vs BOTH baselines**); `scandal-df-pq` (**`11.15 s`**, **`234–241` GETs**, `1,115 MiB` = **`3.34×` / `8.57×` fewer GETs**).
  - **Local NVMe (`SF=1.0`, `16` Partitions)**: `scandal-df-vx(dedic)` (**`323.63 ms` total / `11.72 ms` geomean**) beats `vortex-datafusion` (`331.87 ms` / `12.05 ms`), and `scandal-df-pq(dedic)` (**`482.36 ms` total / `17.96 ms` geomean**) beats `df-parquet` (`545.86 ms` / `21.20 ms`, **`1.18×` geomean**, `17/22` wins).
  - **Local NVMe (`SF=10.0`, `60M` `lineitem`, `86.6M` rows)**: `scandal-df-vx(dedic)` (**`1,547.97 ms` sum / `37.15 ms` geomean**) beats `vortex-datafusion` (`1,924.66 ms` / `46.17 ms`, **`1.243×` faster on BOTH sum & geomean**; `2.18×` / `2.89×` vs `df-parquet`), and `scandal-df-pq(dedic)` (**`2,713.11 ms` / `76.92 ms`**) beats `df-parquet` (`3,373.64 ms` / `107.24 ms`, **`1.243×` sum / `1.394×` geomean**).
  - **Cloud S3 (`s3_50ms`, `SF=10.0`, `86.6M` rows, all `22/22` queries)**: `scandal-df-vx(dedic)` (**`36.52 s` sum / `984.99 ms` sub-second geomean**; `shared`: `36.66 s` / `988.34 ms`) beats `vortex-datafusion` (`38.97 s` / `1,111.21 ms` = **`1.13×` geomean / `1.07×` sum**, **`19/22` wins**, **`1.54×` fewer GETs** `1,665` vs `2,562`, **`-285 MiB`** `3,651.44` vs `3,936.39 MiB`, `41,843` dynamic zones pruned) and sweeps `df-parquet` (`125.97 s` / `4,572.54 ms` / `18,231` GETs / `4,502.76 MiB` = **`4.64×` geomean / `3.45×` sum / `10.95×` fewer GETs**, **`22/22` sweep**); `scandal-df-pq(shared)` (**`59.95 s` sum / `1,451.82 ms` geomean**, `5,416` GETs, `38,375` dynamic zones pruned) beats `df-parquet` **`20/22`** (**`3.15×` geomean / `2.10×` sum / `3.37×` fewer GETs**; `CoalesceConfig::object_store()` `<= 2×` waste guard cuts `Q18` **`5.93×`**, `1,641 -> 276.5 MiB`).
- **7-Query Simultaneous `ScandalRuntime` & Native `S3FifoCache` (`FairSpillPool`)**: Cold `rt-shared` achieves **`1.63×`** vs isolated PQ (`-38.1%` S3 MiB) & **`1.16×`** vs isolated VX (`-36.5%` GETs) and **`3.0×` lower NVMe OS RSS delta** (`127.8` vs `384.6 MiB`); native `64+8 MiB` `S3FifoCache` inside `ScandalRuntime` (accounted directly under DataFusion's `FairSpillPool`, `0 B` leaked) reaches **`88.39 ms`** on Vortex (**`84.4×`** vs `vortex-datafusion`, **`91.6×`** vs `df-parquet`, **`100%`** hit rate, **`0`** GETs) and **`383.66 ms`** on Parquet (**`21.1×`** vs `df-parquet`, **`84.8%`** hit rate, **`31`** GETs).
- **Pure-Rust `.duckdb` v1.5.2 All 3 Patterns (`Scan` + `Probe` + `Merge`) + 5-Format DataFusion SQL + 5-Way DuckDB Host**: Promoted `#![forbid(unsafe_code)]` `scandal-duckdb-format` (`0` Arrow or C/C++ deps) enables ONE `ScandalExec(Mixed)` to scan **`Vortex + Parquet + Iceberg(Puffin DV) + ORC + DuckDB(.duckdb)`** simultaneously in one DataFusion 56 SQL query, plus `DuckDbMergeExt` 3-way `.duckdb` compaction (`3/6` disjoint RowGroups / `248,760` rows via `0`-decode `PassthroughZone`) and 4-way heterogeneous `.duckdb` + `.vortex` compaction through one `Merge<i64>` (`KeepAll` / `LastWriteWins` / `Combine`); in DuckDB `v1.5.2`, `scandal-vx` (**`18.04 ms`**), `scandal-db` (**`21.97 ms`**, **`1.55×`**), and `scandal-pq` (**`26.03 ms`**, **`1.31×`**) all clean-sweep native `duckdb-pq` (`34.09 ms`, `5/5`); on Cloud S3 `50 ms` RTT, `.duckdb` achieves 1-RTT pipelined open (`53.3 ms`, `2` GETs), `0` data GETs on `COUNT(*)/MIN/MAX`, `48/49` RGs pruned (`-99.4%` I/O) on selective range, `38/49` (`-90.2%`) on `Q6`, `87.1 MiB/s` goodput on `Q1`, and `Probe::Sorted` `ZoneGallop` skipping `12/13` (`92.3%`) disjoint RowGroups on both `Include` & `Exclude` + `0` GETs on `S3FifoCache` `Pinned` metadata.
- **`NestedFieldProjectionRule` + Opt-In DataFusion Rules (5/5 NVMe Clean Sweep)**: `Q5_NestedProj` (`SELECT user['address']['zip']` `0`-byte sibling overlap) **`6.54×`** PQ / **`2.76×`** VX NVMe & **`27.8×` less S3 MiB**; `TopKZoneOrderRule` **`12.62×`** VX NVMe / **`6.32×`** PQ S3; `AggregatePushdownRule` **`4.50×`** PQ / **`3.30×`** VX NVMe & **`66×` less S3 MiB**; `Q3_SortedSemi` **`9.87×`** PQ (`1.19 ms`) & **`8.34×`** VX (`0.88 ms`); `Q4_SortedAnti` **`5.52×`** PQ (`8.25 ms`, `1.41×` vs default) & **`3.19×`** VX (`1.59 ms`, `2.40×` vs default).
- **Visual-First Spiral Explainer**: `docs/explainer/` (`2.1k` words, 18 interactive figures).
- **10M-Row ClickBench SQL (`s3_50ms` & NVMe)**: 5/5 Cloud S3 sweep (`CB-Q1` **`58.8×`**, `CB-Q29` **`16.07×`**, `CB-Q23` `1,501 -> 17` GETs); `DedicatedThread` `SharedIoPump` delivers **`1.19×–1.23×`** NVMe speedups on CPU-saturated joins/shuffles.
- **Standalone Format Readers**:
  - Vortex scan: **`5.49B rows/s`** (`1.09 ms` on 6M `lineitem`).
  - `scandal-parquet` (direct Vortex page decode, zero Arrow on the decode hot path) vs `parquet-rs`: **14/14 undefeated** (`12.14×–42.4×` faster on NVMe, `35.3×` fewer S3 GETs).
- **`Probe::Random` + `S3FifoCache` + `ProbeRouter` (`probe_bench`)**:
  - **`99.7%`** warm hit rate on Vortex (`0.50 ms` p50 on `s3_50ms` = **`107.1×`** faster than uncached) and **`98.6%`** on Parquet (`19.6×` faster) despite `8.4 MiB > 6 MiB` scan-pollution bursts; cached NVMe beats uncached on both Vortex (`8.37 vs 11.61 ms`) and Parquet (`48.04 vs 50.78 ms`).
- **`SF=10` (`60M`-Row) Tight-Budget & Peak RSS (`sf10_memory_bench`)**: Direct `Q6-filter` Parquet **`1.10B rows/s`** (`15.0 GiB/s`, `135 MiB` RSS) at exact `64 MiB` `SegmentBudget` (`0 B` leaked); DataFusion `SF=10` `scandal-vx(64M)` `#1` on `Q1` (`189.15 ms`, **`+0.1 MiB` RSS delta** vs `+485.7 MiB` on `vortex-datafusion`), `Q3` (`30.36 ms`), `Q5` (`52.7 ms`), `Q18` (`922.3 ms`).
- **Zero-Recompression `VortexPassthroughWriter` (`lsm_compaction_bench`)**: Up to **`3.21×`** (`KeepAll`) and **`4.08×`** (`LastWriteWins`, `746.3 MiB/s`) on 4-way Vortex LSM compaction (`10.39 MiB` spliced verbatim, `< 0.1%` size delta).
- **DuckDB `v1.5.2` Host (`crates/scandal-duckdb`)**: `scandal_vortex` beats native `read_parquet` on 7-col TPC-H `Q1` (**`19.34 vs 20.69 ms`**) and `Wide 2-col proj` (**`2.88 vs 3.14 ms`**).
- **DataFusion 56 `PhysicalOptimizerRule`s (`crates/scandal-datafusion`, `register_scandal_rules`)**: `NestedFieldProjectionRule` (`0`-byte sibling leaf I/O on nested `get_field` SQL), `AggregatePushdownRule` (`ScandalAggExec` `0`-leaf-I/O zone folding), `TopKZoneOrderRule` (`95%` zone pruning via TopK `DynamicFilter`), `SortedProbeJoinRule` (parallel multi-partition `ScandalSortedProbeExec` semi/anti-join pushdown), and `try_from_lazy_files` (`0`-GET 1,000-file lazy footer open).
- **Vortex v3 Alignment Complete (Slices 1–5)**: Core uses `FieldPath`/`FieldMask`, `BoundExpression`/`ScalarFn`, `Emit::{Project, Aggregate}`, `AggregateFnRef`/`AccumulatorRef`, `Plan::Indexed`/`EvidenceSource`, and `MemoryPlacement::{Host, Device}`; post-Slice-4 22/22 TPC-H `SF=1.0` NVMe achieves **`11.64 ms` geomean** (`scandal-df-vx`) and **`18.18 ms` geomean** (`scandal-df-pq`, `13/22` wins vs `df-parquet`).
  - 16-node `ProbeRouter` (`1.25×` bounded load) achieves **`92.7%`** warm hit rate and **`3.75×`** fewer S3 GETs vs Round-Robin.

---

## Quickstart

```bash
# Run the full 8-crate workspace test suite
cargo test --workspace

# Run slim sans-IO core tests (zero format or Arrow dependencies)
cargo test -p scandal --no-default-features

# Run DataFusion 56 integration tests (including 5-format Vortex + Parquet + Iceberg + ORC + DuckDB SQL)
cargo test -p scandal-datafusion --all-features

# Run pure-Rust .duckdb v1.5.2 format reader tests
cargo test -p scandal-duckdb-format

# Run Loom concurrency tests (Cursor, FlightTable, Waiter)
RUSTFLAGS="--cfg loom" cargo test -p scandal --features loom --lib loom_

# Run the DataFusion 56 22/22 TPC-H & ClickBench benchmark
cargo bench -p scandal-bench --bench datafusion_tpch_clickbench -- --sf 1.0
```

---

## Documentation

- [`docs/explainer/index.html`](docs/explainer/index.html) — 6-chapter interactive visual architecture explainer
- [`docs/DESIGN.md`](docs/DESIGN.md) — Core sans-IO design & invariants (`S0`–`S9`, `R1`–`R18`)
- [`docs/BLOG_SCAN_ENGINE_MXN.md`](docs/BLOG_SCAN_ENGINE_MXN.md) — Engineering economics & architecture essay
- [`docs/BLOG_NOTES.md`](docs/BLOG_NOTES.md) — Wave-by-wave engineering & benchmark notes
- [`docs/UPSTREAM_VORTEX.md`](docs/UPSTREAM_VORTEX.md) — Upstream Vortex observations & workarounds
