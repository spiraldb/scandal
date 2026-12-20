# Scandal benchmarks

<!-- benchmarks:start -->
Base `badb4406` with local changes. Xeon 2.80 GHz, warm local files, CPUs 0-7. 8 workers, 5 warm runs per reader. We divide Scandal’s median elapsed time by the native Parquet or upstream Vortex v1 median for each query, then take the geometric mean. **Below 1 favors Scandal.**

| Workload | DataFusion Parquet | DataFusion Vortex | DuckDB Parquet | DuckDB Vortex |
| --- | ---: | ---: | ---: | ---: |
| TPC-H SF1 · 22 queries | 0.839 | 0.843 | 0.999 | 0.821 |
| ClickBench 10M · 9 queries | 0.732 | 0.668 | 0.839 | 0.877 |
<!-- benchmarks:end -->

[Results by workload and integration](benchmarks.html) · [Detailed results and sample sources](results.md) · [Run the suites](../benchmarks/README.md)

## Historical studies

These earlier tables compare ScanDAL (*Scanning Data Access Layer*) with native engine and format readers on local NVMe. For simulated object storage with a 30 ms delay, see the [paired DataFusion runs](performance/overlap.md#datafusion-controls).

For a controlled comparison of physical reads, repeated decodes and first-batch latency, see [Predicate evidence and Parquet scheduling windows](performance/predicate-work.md).

For the restacked engine, real 30 ms waits, worker scaling and the four optimization trials, see [Predicate work after compute handoff](performance/predicate-locality.md).

---

## Test Environment & Methodology

| Parameter | Configuration |
| :--- | :--- |
| **Hardware** | Apple M5 Max |
| **Local Storage** | Local NVMe SSD |
| **DataFusion simulation for new runs (`s3_30ms`)** | In-process throttled `object_store` with `30 ms` time-to-first-byte (TTFB), `100 MiB/s` throughput and a `3 MiB` token bucket. ScanDAL uses a `256 KiB` coalescing gap vs `object_store` `1 MiB` gap. |
| **Native Baselines** | Apache DataFusion `56.0` built-in Parquet reader (`df-parquet`), DuckDB `v2.0.0` `read_parquet` (`duckdb-pq`) & native `.duckdb` storage (`duckdb-db`), `parquet-rs` `60.2` Arrow reader |
| **DataFusion TPC-H on NVMe** | The original runs used 122,880-row Parquet groups and `pushdown_filters = true`. The simulation example below explicitly sets both options. |
| **Correctness** | Checks vary by harness. The 43-query ClickBench examples check row counts only. |

---

## 1. Apache DataFusion 56 — TPC-H (SF=1 & SF=10)

All 22 TPC-H queries run with 16 partitions on local NVMe, comparing DataFusion's native Parquet reader against ScanDAL reading **the exact same Parquet files** (`DataFusion + ScanDAL (Parquet)`) and ScanDAL reading **Vortex files** (`DataFusion + ScanDAL (Vortex)`).

### NVMe summary across scale factors

| Workload | Native DataFusion (Parquet) | DataFusion + ScanDAL (Parquet) | DataFusion + ScanDAL (Vortex) |
| :--- | ---: | ---: | ---: |
| **TPC-H SF=1 · NVMe (22q)** | `382.8 ms` *(gm `14.4 ms`)* | `339.6 ms` (**1.13×** sum / **1.29×** gm) | `226.5 ms` (**1.69×** sum / **1.98×** gm, 21/22 wins) |
| **TPC-H SF=10 · NVMe (22q, 86.6M rows)** | `3,373.6 ms` *(gm `107.2 ms`)* | `2,713.1 ms` (**1.24×** sum / **1.39×** gm) | `1,548.0 ms` (**2.18×** sum / **2.89×** gm) |

### TPC-H SF=1 Per-Query Breakdown — Local NVMe (22 Queries, Median ms)

| Query | Native DF (Parquet) | DF + ScanDAL (Parquet) | Speedup (PQ) | DF + ScanDAL (Vortex) | Speedup (VX) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Q1** | `20.00 ms` | `22.37 ms` | `0.89×` | `20.50 ms` | `0.98×` |
| **Q2** | `11.59 ms` | `11.82 ms` | `0.98×` | `8.80 ms` | **1.32×** |
| **Q3** | `10.05 ms` | `6.84 ms` | **1.47×** | `4.80 ms` | **2.09×** |
| **Q4** | `4.76 ms` | `2.65 ms` | **1.80×** | `2.58 ms` | **1.84×** |
| **Q5** | `11.37 ms` | `6.58 ms` | **1.73×** | `5.44 ms` | **2.09×** |
| **Q6** | `7.39 ms` | `4.88 ms` | **1.51×** | `1.67 ms` | **4.43×** |
| **Q7** | `19.19 ms` | `17.24 ms` | **1.11×** | `11.09 ms` | **1.73×** |
| **Q8** | `21.73 ms` | `14.87 ms` | **1.46×** | `10.32 ms` | **2.11×** |
| **Q9** | `34.79 ms` | `36.07 ms` | `0.96×` | `19.40 ms` | **1.79×** |
| **Q10** | `23.48 ms` | `10.09 ms` | **2.33×** | `10.62 ms` | **2.21×** |
| **Q11** | `7.76 ms` | `8.36 ms` | `0.93×` | `5.40 ms` | **1.44×** |
| **Q12** | `10.46 ms` | `8.57 ms` | **1.22×** | `4.82 ms` | **2.17×** |
| **Q13** | `10.61 ms` | `8.48 ms` | **1.25×** | `6.83 ms` | **1.55×** |
| **Q14** | `10.16 ms` | `3.57 ms` | **2.85×** | `2.27 ms` | **4.48×** |
| **Q15** | `14.29 ms` | `7.38 ms` | **1.94×** | `4.69 ms` | **3.05×** |
| **Q16** | `9.31 ms` | `6.64 ms` | **1.40×** | `5.90 ms` | **1.58×** |
| **Q17** | `24.26 ms` | `26.98 ms` | `0.90×` | `10.62 ms` | **2.28×** |
| **Q18** | `64.15 ms` | `67.57 ms` | `0.95×` | `56.83 ms` | **1.13×** |
| **Q19** | `20.48 ms` | `25.85 ms` | `0.79×` | `6.87 ms` | **2.98×** |
| **Q20** | `13.79 ms` | `10.10 ms` | **1.37×** | `6.32 ms` | **2.18×** |
| **Q21** | `25.83 ms` | `26.93 ms` | `0.96×` | `16.61 ms` | **1.56×** |
| **Q22** | `7.35 ms` | `5.79 ms` | **1.27×** | `4.16 ms` | **1.77×** |
| **Total (Sum)** | **`382.80 ms`** | **`339.63 ms`** | **1.13×** | **`226.54 ms`** | **1.69×** |
| **Geomean** | **`14.41 ms`** | **`11.17 ms`** | **1.29×** | **`7.29 ms`** | **1.98×** |

---

## 2. Apache DataFusion 56 — ClickBench & Opt-In Optimizer Rules

### Full 43-Query ClickBench Suite (100M Rows, NVMe)

Measured across 100 partitioned Parquet and Vortex files (16 partitions, 3 iterations, 43/43 exact result parity):

| Engine | Total Time (43q) | Geomean | Speedup vs Native PQ | Wins vs Native PQ |
| :--- | ---: | ---: | ---: | :--- |
| **Native DataFusion (Parquet)** | `16,673.5 ms` (`16.67 s`) | `152.66 ms` | `1.00×` | baseline |
| **DataFusion + ScanDAL (Parquet)** | `16,842.3 ms` (`16.84 s`) | `142.95 ms` | `0.99×` sum / **1.07×** gm | **26 / 43** wins (up to `25.5×` on Q0, `3.14×` on Q39) |
| **DataFusion + ScanDAL (Vortex)** | **`14,040.7 ms`** (`14.04 s`) | **`103.96 ms`** | **1.19×** sum / **1.47×** gm | **30 / 43** wins (up to `30.3×` on Q0, `6.00×` on Q22, `5.26×` on Q38) |

### 3-Way ClickBench Comparison (1M Rows, NVMe, 5 Representative Queries)

| Query | Native DF (Parquet) | DF + ScanDAL (Parquet) | DF + ScanDAL (Vortex) |
| :--- | ---: | ---: | ---: |
| **CB-Q0** (`COUNT(*)`) | `0.18 ms` | `0.05 ms` (**3.60×**) | `0.05 ms` (**3.60×**) |
| **CB-Q1** (Selective filter) | `0.66 ms` | `0.93 ms` (`0.71×`) | `0.45 ms` (**1.47×**) |
| **CB-Q20** (Substring scan) | `3.56 ms` | `3.07 ms` (**1.16×**) | `1.43 ms` (**2.49×**) |
| **CB-Q23** (`URL LIKE` + `GROUP BY`) | `4.65 ms` | `3.90 ms` (**1.19×**) | `2.52 ms` (**1.85×**) |
| **CB-Q29** (`GROUP BY UserID`) | `4.16 ms` | `3.44 ms` (**1.21×**) | `3.00 ms` (**1.39×**) |
| **Total (5q)** | **`13.21 ms`** | **`11.39 ms`** (**1.16×** sum / **1.34×** gm) | **`7.45 ms`** (**1.77×** sum / **2.02×** gm) |

### Opt-In DataFusion Physical Optimizer Rules (`optimizer_rules_bench`)

The table compares ScanDAL’s opt-in DataFusion physical optimizer rules with default scan execution on NVMe. A dash means no local timing was reported.

| Optimizer Rule | Query Pattern | ScanDAL (Parquet) | ScanDAL (Vortex) | Effect |
| :--- | :--- | ---: | ---: | :--- |
| **`NestedFieldProjectionRule`** | `SELECT user['address']['zip']` (200K nested rows) | **6.54×** NVMe | **2.76×** NVMe | Skips sibling columns |
| **`TopKZoneOrderRule`** | `ORDER BY l_orderkey DESC LIMIT 20` (6M rows) | — | **12.62×** NVMe | `95%+` zones pruned before I/O |
| **`AggregatePushdownRule`** | `COUNT`/`MIN`/`MAX`/`SUM` (6M rows) | **4.50×** NVMe | **3.30×** NVMe | Uses exact partials where available |
| **`SortedProbeJoinRule` (Semi-join)** | Sorted semi-join (6M rows) | **9.87×** NVMe (`1.19 ms`) | **8.34×** NVMe (`0.88 ms`) | Skips non-matching key zones |
| **`SortedProbeJoinRule` (Anti-join)** | Sorted anti-join (6M rows) | **1.41×** NVMe (`8.25 ms`) | **2.40×** NVMe (`1.59 ms`) | `99.2%` key blocks skipped at `0.01%` keys |

---

## 3. DuckDB v2.0 — Multi-Format Storage, TPC-H, & ClickBench

`scandal-duckdb` integrates ScanDAL directly into DuckDB v2.0.0 using its native C++ `ArrayExporter` (zero Arrow detour) to scan Vortex, Parquet, and `.duckdb` files through a single scan engine.

### 5-Way Storage & Scan Suite — Local NVMe (6M-Row `lineitem`, DuckDB v2.0.0, 16 Threads)

| Query | Native DuckDB (`.duckdb`)* | Native DuckDB (`read_parquet`) | DuckDB + ScanDAL (`.duckdb`) | DuckDB + ScanDAL (Parquet) | DuckDB + ScanDAL (Vortex) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Q1** (7-col aggregate) | `5.01 ms` | `15.04 ms` | `12.85 ms` | `12.56 ms` | **`8.61 ms`** |
| **Q6** (1.9% selective filter) | `1.07 ms` | `4.18 ms` | `3.17 ms` | `3.85 ms` | **`2.54 ms`** |
| **Range** (`l_orderkey`) | `0.35 ms` | `1.31 ms` | `0.72 ms` | `0.54 ms` | **`0.50 ms`** |
| **Wide 2-col projection** | `0.35 ms` | `1.61 ms` | `0.75 ms` | `0.72 ms` | **`0.55 ms`** |
| **Q14** (`lineitem ⋈ part`) | `2.45 ms` | `4.88 ms` | `3.18 ms` | `4.65 ms` | **`2.79 ms`** |
| **Total (Median)** | **`9.23 ms`** | **`27.01 ms`** | **`20.66 ms`** (**1.31×** vs PQ) | **`22.32 ms`** (**1.21×** vs PQ, 5/5) | **`15.00 ms`** (**1.80×** vs PQ, 5/5) |

*\*Note: On local NVMe, native `.duckdb` keeps the 79 MiB table pinned inside DuckDB's in-process `BufferManager` with SIMD C++ codecs, whereas `scandal-db` uses scalar pure-Rust `.duckdb` decoders and issues fresh `pread` syscalls per query. Even so, all three ScanDAL formats beat DuckDB v2.0's built-in `read_parquet` on 5/5 queries.*

### DuckDB Full SQL Suites (NVMe)

| Suite | Native DuckDB (`.duckdb`) | Native DuckDB (`read_parquet`) | DuckDB + ScanDAL (Vortex) |
| :--- | ---: | ---: | :--- |
| **TPC-H SF=1 (22 queries)** | **`193.3 ms`** (`7.25 ms` gm) | `432.3 ms` (`17.62 ms` gm) | **`233.7 ms`** (`9.49 ms` gm · **1.85×** sum / **1.86×** gm vs `read_parquet`, **22/22** wins vs PQ, `0.83×` of native `.duckdb`, beating `.duckdb` on Q10/Q13/Q19/Q22) |
| **ClickBench (43 queries, 100M rows)** | `18.74 s` (`85.1 ms` gm) | `23.57 s` (`174.2 ms` gm) | **`16.17 s`** (`97.3 ms` gm · **1.46×** sum / **1.79×** gm vs `read_parquet`, **1.16×** faster total sum than native `.duckdb`, **40/43** wins vs PQ) |

---

## 4. Standalone Parquet Reader (`scandal-parquet` vs `parquet-rs`)

The standalone comparison uses `scandal-parquet` and the `parquet-rs` `ArrowReader` on local NVMe.

| Workload | NVMe (`parquet-rs`) | NVMe (`scandal-parquet`) | NVMe Speedup |
| :--- | ---: | ---: | ---: |
| **TPC-H SF=1 selective filter** (6M rows) | `20.78 ms` | **`0.49 ms`** | **42.4×** |
| **Nested `List<i32>`** (5K × 4K) | `30.58 ms` | **`0.81 ms`** | **37.8×** |
| **ClickBench URL `LIKE`** (10M rows) | `247.95 ms` | **`16.65 ms`** | **14.9×** |
| **ClickBench projection (10M rows)** | `127.44 ms` | **`10.50 ms`** | **12.1×** |
| **Shredded Variant** (200K rows, 38 leaves) | `13.76 ms` | **`6.19 ms`** | **2.2×** |

Additional standalone milestones:
- **1,000-file lazy table open**: **0 eager metadata GETs** until files are actually visited.
- **Standalone Vortex scan (6M `lineitem`, 16T NVMe)**: **`5.49B rows/s`** (`1.09 ms`).

---

## 5. Multi-Query Runtime, Memory Budgets, probes, `Merge`, & Resilience

### 7-Query Simultaneous `ScanRuntime` + `S3FifoCache` (`runtime_bench`)

Seven concurrent TPC-H SF=1 queries (`Q1, Q3, Q5, Q6, Q12, Q14, Q18`) shared one `ScanRuntime` with a `72 MiB` (`64 MiB` data + `8 MiB` pinned) native **S3-FIFO** cache *(Yang et al., SOSP ’23 — storage-agnostic 3-queue scan-resistant FIFO cache, not AWS S3-specific)* inside `FairSpillPool`.

| Configuration | NVMe memory observations |
| :--- | ---: |
| **Native DataFusion (Parquet)** | `384.6 MiB` RSS delta |
| **ScanDAL (Parquet) · Cold shared runtime** | **`127.8 MiB`** RSS delta (**3.0×** lower) |
| **ScanDAL (Parquet) · Warm `S3FifoCache`** | `0 B` pool leak |
| **ScanDAL (Vortex) · Cold shared runtime** | `0 B` pool leak |
| **ScanDAL (Vortex) · Warm `S3FifoCache`** | `0 B` pool leak |

### Tight Memory Budgets (`sf10_memory_bench`)

- **TPC-H SF=10 Q6 filter (Parquet, NVMe, `64 MiB` `SegmentBudget`)**: **`1.10B rows/s`** (`15.0 GiB/s` logical) at `135 MiB` total process RSS.
- **TPC-H SF=10 Q1 aggregate (DataFusion, NVMe, `64 MiB` `SegmentBudget`)**: `189.15 ms` with **`+0.1 MiB` RSS delta**.

### Point lookups and sorted semi/anti-joins

`scandal::operator::probe` provides `RandomProbe` for row addresses and unsorted keys and `SortedProbe` for ordered keys. Both accept `push_input` and return `NeedInput` when they need more. After `finish_input`, the host keeps stepping until `Done` to collect buffered matches or an unmatched anti-join tail.

| Pattern | Setup | Result |
| :--- | :--- | :--- |
| **`SortedProbe` (Semi-join)** | 0.01% keys, 6M-row Vortex `lineitem`, 8T NVMe | **19.0×** faster NVMe (`0.63 ms`) (`727/733` zones skipped) |
| **`SortedProbe` (Anti-join / `Exclude`)** | 0.01% keys, 6M rows | Skips **`99.2%`** of key blocks |

### `scandal::operator::merge::Merge` (Zero-Recompression LSM Compaction)

| Pattern | Setup | Result |
| :--- | :--- | :--- |
| **4-Way LSM Compaction vs. DataFusion 56 + Parquet (`LastWriteWins`, single-key `i64`)** | 524K rows (64 zones × 8K), 50% / 80% disjoint, NVMe | `50%` disjoint: DF+PQ `21.91 ms` vs ScanDAL **`17.07 ms`** (**1.28×**, `762.5 MiB/s`); `80%` disjoint: DF+PQ `28.00 ms` vs ScanDAL **`15.66 ms`** (**1.79×–2.39×**, **`826.5 MiB/s`**, `52` `PassthroughZone`s) |
| **4-Way LSM Compaction vs. DataFusion 56 + Parquet (`KeepAll`, single-key `i64`)** | 524K rows, 80% disjoint, NVMe | DF+PQ `28.96 ms` vs ScanDAL **`22.74 ms`** (**1.27×–1.34×**, `569.4 MiB/s`, `10.39 MiB` zero-decode spliced) |
| **4-Way Vortex LSM Compaction (`KeepAll` / `LastWriteWins`)** | 524K rows, NVMe | **3.21×** (`KeepAll`) / **4.08×** (`LastWriteWins`, **`746.3 MiB/s`**) faster than decode+re-encode compaction via `PassthroughZone`s |
| **8-Way Sorted Merge (`LastWriteWins`)** | 1.05M rows, NVMe | `3.26 ms` vs `17.36 ms` 20-thread naive merge (`68%` `PassthroughZone`s) |

*Note on composite `(tenant_id: Utf8 ASC, ts: i64 DESC)` keys (`Merge<RowKey>` via `vortex-row`): all 6 overlap/policy cells pass 100% bit-exact `RowDigest` parity with exact `12`/`32`/`52` zero-decode passthrough zones, while `VortexPassthroughWriter`'s dictionary/string-view buffer compaction on re-encoded slots remains a known follow-up optimization (`lsm_df_parquet_bench`).*

### Fault Tolerance & Mid-Scan Adaptivity

- **Loopback HTTP fault injection** (mid-stream TCP resets every 7th request across 580 requests): **82 / 82** resets recovered cleanly with `0` hangs and **10.7×–16×** fewer total retries than `parquet-rs`.
- **Dynamic mid-scan filter** (6M Vortex `lineitem`, 0.1% join, 8T NVMe): **16.5×** faster, **70×** fewer bytes (`725 / 733` zones pruned mid-flight).
- **Early stop (`LIMIT 100`)** (6M Vortex `lineitem`, NVMe): **35.6×** faster, **222×** fewer bytes.
- **Deletion vectors (`DeleteSource`)** (6M rows, NVMe): `+0.03 ms` (`1.02×`) overhead at 1% deletes; `0.98 ms` at 50% deletes; `0.37 ms` at 99% deletes.

---

## Isolating remote read costs

Use the first-batch runner to compare dense scans (Q6), a selective second pass
(Q18), and multiple references to one table (Q21). Each iteration gets a fresh
shared token bucket with one bandwidth-delay product of credit. The engines
keep their normal planning hints. The simulator delays whole responses from
local files, so its results do not measure a real network or streaming bodies.

```bash
cargo bench -p scandal-bench --bench datafusion_tpch_clickbench -- \
  --first-batch --store s3 --sf 10 --query Q6,Q18,Q21 --iters 3 \
  --engine df-parquet,vortex-datafusion,scandal-df-pq,scandal-df-vx \
  --df-pushdown-filters true --s3-ttfb-ms 30 --s3-mib-s 100 --track-ranges
```

- Repeat with `--scandal-max-gap-bytes 0` to limit Scandal to adjacent and
  overlapping ranges. The cap can also shrink footer reads during discovery.
  Compare warm iterations separately from registration and fresh sessions.
- Vary one link parameter at a time. Try higher throughput at fixed latency,
  then lower latency at that throughput. Repeat at different partition counts
  to see whether more requests add an exposed round trip.
- `bytes - unique_bytes` counts repeated transfer of the same file offsets.
  Distinct bytes include gaps and speculative reads. Counting ranges costs
  memory proportional to GET count. The benchmark computes each object's
  range union after timing. Omit `--track-ranges` for final timing runs.
- Compare GET count and peak concurrency alongside first and final latency.
  A lower byte count can lose when requests have to wait on each other.

## Separating Linux page cache hits from storage reads

Use the same query and partition count for both runs. First record storage
reads with normal caching.

```bash
cargo bench -p scandal-bench --bench datafusion_tpch_clickbench -- \
  --first-batch --store nvme --sf 10 --query Q6,Q14,Q18 --iters 3 \
  --engine df-parquet,vortex-datafusion,scandal-df-pq,scandal-df-vx \
  --df-pushdown-filters true --partitions 8 --track-disk
```

Repeat on an **isolated copy** with `--evict-files` in place of `--track-disk`.
These runs carry the label `NVMe_evict`. The runner syncs the input files once
before the first sample of each series. Before each timed iteration it asks
Linux to discard cached pages
for the current suite and file format with `POSIX_FADV_DONTNEED`. This affects
other processes using those files. Dirty, mapped or concurrently accessed
pages may remain resident. A warm session keeps its engine state and may
still benefit from repeated reads within the query.

Both options report `disk_read_bytes`, the change in the process-wide
`read_bytes` counter from `/proc/self/io` during SQL execution, including
planning, readahead and other activity in the process. Compare it with first
and final latency. A small delta can indicate cache reuse. A large one can
include pages the query never requested. Neither option enables direct I/O.

## Reproducing These Benchmarks

Run the examples from the repository root. The simulated object-store examples use a 30 ms first-byte delay. The tables above report local measurements.

```bash
# DataFusion 56 TPC-H SF=1 on NVMe with the original row-group and pushdown settings
cargo bench -p scandal-bench --bench datafusion_tpch_clickbench -- --store nvme --only tpch --iters 3 --parquet-rg-rows 122880 --df-pushdown-filters true

# DataFusion 56 TPC-H SF=1 on simulated S3 (30 ms TTFB, 1M Parquet RGs, DF default pushdown_filters=false)
cargo bench -p scandal-bench --bench datafusion_tpch_clickbench -- --store s3_30ms --only tpch --iters 3 --parquet-rg-rows 1000000 --df-pushdown-filters false

# DataFusion 56 3-way 43-query ClickBench suite (100M rows, NVMe)
cargo run -p scandal-bench --release --example clickbench_43q

# Opt-in DataFusion physical optimizer rules (NestedProj, TopK, AggPushdown, SortedProbe)
cargo bench -p scandal-bench --bench optimizer_rules_bench

# 7-query simultaneous ScanRuntime + native S3FifoCache
cargo bench -p scandal-bench --bench runtime_bench

# Pluggable KvCache (Tier 1/2, out-of-band 100ms slow writer, SecondHitPolicy) over Cloud S3
cargo bench -p scandal-bench --bench kv_cache_bench -- --iters 3

# Standalone Parquet vs parquet-rs
cargo bench -p scandal-bench --bench parquet_vs_native

# Nested List & List<Struct<List>> over simulated Cloud S3 (30 ms TTFB, 100 MiB/s)
cargo bench -p scandal-bench --bench nested_s3_bench -- --iters 3

# Point lookups (RandomProbe), S3FifoCache and SortedProbe
cargo bench -p scandal-bench --bench probe_bench

# Zero-recompression LSM compaction (Merge) & DataFusion 56 + Parquet head-to-head
cargo bench -p scandal-bench --bench lsm_compaction_bench
cargo bench -p scandal-bench --bench lsm_df_parquet_bench -- --iters 3

# SF=10 64 MiB tight memory budget
cargo bench -p scandal-bench --bench sf10_memory_bench

# DuckDB v2.0 5-way storage & scan benchmark on local NVMe (standalone crate)
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_scandal_bench

# DuckDB v2.0 5-way storage & scan benchmark over simulated Cloud S3 (30 ms TTFB, 100 MiB/s)
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_s3_5way

# DuckDB v2.0 full SQL suites (TPC-H SF=1 22q & ClickBench 43q, NVMe)
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_native_suites

# Pure-Rust .duckdb reader over simulated Cloud S3
cargo run -p scandal-duckdb-format --release --example duckdb_s3_bench
```
