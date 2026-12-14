# ScanDAL Benchmarks

Comprehensive benchmark results comparing **ScanDAL** (*Scanning Data Access Layer*) integrations directly against native query engine and format readers across local NVMe and simulated cloud object storage.

For a controlled comparison of physical reads, repeated decodes and first-batch latency, see [Predicate evidence and Parquet scheduling windows](performance/predicate-work.md).

For the restacked engine, real 30 ms waits, worker scaling and the four optimization trials, see [Predicate work after compute handoff](performance/predicate-locality.md).

---

## Test Environment & Methodology

| Parameter | Configuration |
| :--- | :--- |
| **Hardware** | Apple M5 Max |
| **Local Storage** | Local NVMe SSD |
| **Simulated Cloud Object Storage (`s3_50ms`)** | In-process throttled `object_store` / HTTP Range server: `50 ms` time-to-first-byte (TTFB), `100 MiB/s` throughput, `5 MiB` token bucket; ScanDAL waste-guarded `256 KiB` gap / `16 MiB` max coalescing vs `object_store` `1 MiB` gap |
| **Native Baselines** | Apache DataFusion `56.0` built-in Parquet reader (`df-parquet`, default `pushdown_filters = false`; `1M`-row and `122K`-row Parquet RGs both reported below), DuckDB `v2.0.0` `read_parquet` (`duckdb-pq`) & native `.duckdb` storage (`duckdb-db`), `parquet-rs` `60.2` Arrow reader |
| **GET Counting** | Steady-state data HTTP GETs; an untimed warmup caches footers/catalog metadata for every engine and counters reset before timed iterations |
| **Correctness** | Every SQL query asserts row-count and value parity against the native baseline |

---

## 1. Apache DataFusion 56 — TPC-H (SF=1 & SF=10)

All 22 TPC-H queries run with 16 partitions on both local NVMe and simulated Cloud S3 (`s3_50ms`), comparing DataFusion's native Parquet reader against ScanDAL reading **the exact same Parquet files** (`DataFusion + ScanDAL (Parquet)`) and ScanDAL reading **Vortex files** (`DataFusion + ScanDAL (Vortex)`).

### Summary Across Scale Factors & Storage Tiers

| Workload | Native DataFusion (Parquet) | DataFusion + ScanDAL (Parquet) | DataFusion + ScanDAL (Vortex) |
| :--- | ---: | ---: | ---: |
| **TPC-H SF=1 · NVMe (22q)** | `382.8 ms` *(gm `14.4 ms`)* | `339.6 ms` (**1.13×** sum / **1.29×** gm) | `226.5 ms` (**1.69×** sum / **1.98×** gm, 21/22 wins) |
| **TPC-H SF=1 · Cloud S3 (22q, `1M` RGs, DF default)** | `21.71 s` · `432` GETs · `2,018 MiB` | `5.31 s` (**4.09×**) · `353` GETs · `343 MiB` (**5.9×** less) | **`4.69 s`** (**4.63×**, 22/22 wins) · `243` GETs (**1.8×** fewer) · `356 MiB` (**5.7×** less) |
| **TPC-H SF=1 · Cloud S3 (22q, `122K` RGs, DF default)**\* | `26.13 s` · `872` GETs · `2,370 MiB` | `8.47 s` (**3.09×**) · `926` GETs · `430 MiB` (**5.5×** less) | `7.75 s` (**3.37×**) · `243` GETs (**3.6×** fewer) · `356 MiB` (**6.7×** less) |
| **TPC-H SF=10 · NVMe (22q, 86.6M rows)** | `3,373.6 ms` *(gm `107.2 ms`)* | `2,713.1 ms` (**1.24×** sum / **1.39×** gm) | `1,548.0 ms` (**2.18×** sum / **2.89×** gm) |
| **TPC-H SF=10 · Cloud S3 (22q, 86.6M rows)** | `125.97 s` · `18,231` GETs | `59.95 s` (**2.10×** sum / **3.15×** gm, 20/22 wins) · `5,416` GETs (**3.4×** fewer) | `36.52 s` (**3.45×** sum / **4.64×** gm, 22/22 wins) · `1,665` GETs (**11.0×** fewer) |

*\*Parquet row-group & filter-pushdown audit note: DataFusion 56's default is `pushdown_filters = false`. Enabling non-default `pushdown_filters = true` on `122K`-row Parquet RGs splits each row group into 3–5 sequential `RowFilter` + payload fetches (`36.94 s`, `2,005` GETs, `2,174 MiB` on SF=1 S3). Using DataFusion's fair default (`pushdown_filters = false`) and standard `1M`-row RGs drops Native DataFusion to `21.71 s` / `432` GETs / `2,018 MiB`, where ScanDAL with adaptive 1-RTT vs. 2-RTT late materialization (`LateMatCostGate`) still wins **4.09×** on Parquet (`5.31 s`) and **4.63×** on Vortex (`4.69 s`, 22/22 wins).*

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

### TPC-H SF=1 Per-Query Breakdown — Simulated Cloud S3 (`s3_50ms`, `1M` Parquet RGs, DF Default `pushdown_filters = false`, 22 Queries)

| Query | Native DF (Parquet) | DF + ScanDAL (Parquet) | DF + ScanDAL (Vortex) | Best Speedup vs Native PQ |
| :--- | ---: | ---: | ---: | ---: |
| **Q1** | `940.0 ms` (`8` GETs) | `274.3 ms` (`7` GETs) | `245.5 ms` (`6` GETs) | **3.83×** |
| **Q2** | `517.2 ms` (`35` GETs) | `171.9 ms` (`9` GETs) | `165.0 ms` (`13` GETs) | **3.13×** |
| **Q3** | `892.6 ms` (`11` GETs) | `183.4 ms` (`12` GETs) | `163.3 ms` (`10` GETs) | **5.47×** |
| **Q4** | `798.6 ms` (`6` GETs) | `110.0 ms` (`9` GETs) | `107.9 ms` (`7` GETs) | **7.40×** |
| **Q5** | `931.2 ms` (`21` GETs) | `180.8 ms` (`25` GETs) | `162.9 ms` (`15` GETs) | **5.72×** |
| **Q6** | `707.6 ms` (`4` GETs) | `67.5 ms` (`8` GETs) | `54.3 ms` (`6` GETs) | **13.03×** |
| **Q7** | `959.8 ms` (`23` GETs) | `302.8 ms` (`27` GETs) | `251.2 ms` (`16` GETs) | **3.82×** |
| **Q8** | `1,090.5 ms` (`33` GETs) | `216.0 ms` (`31` GETs) | `169.6 ms` (`21` GETs) | **6.43×** |
| **Q9** | `1,392.9 ms` (`31` GETs) | `574.1 ms` (`17` GETs) | `507.6 ms` (`13` GETs) | **2.74×** |
| **Q10** | `887.6 ms` (`13` GETs) | `237.9 ms` (`14` GETs) | `225.3 ms` (`10` GETs) | **3.94×** |
| **Q11** | `462.7 ms` (`26` GETs) | `217.6 ms` (`6` GETs) | `217.4 ms` (`8` GETs) | **2.13×** |
| **Q12** | `812.8 ms` (`8` GETs) | `128.1 ms` (`12` GETs) | `112.2 ms` (`11` GETs) | **7.24×** |
| **Q13** | `195.2 ms` (`8` GETs) | `134.4 ms` (`6` GETs) | `113.1 ms` (`3` GETs) | **1.73×** |
| **Q14** | `906.1 ms` (`9` GETs) | `115.4 ms` (`8` GETs) | `108.7 ms` (`7` GETs) | **8.33×** |
| **Q15** | `1,485.3 ms` (`8` GETs) | `182.3 ms` (`17` GETs) | `163.2 ms` (`11` GETs) | **9.10×** |
| **Q16** | `319.7 ms` (`16` GETs) | `118.0 ms` (`11` GETs) | `111.1 ms` (`5` GETs) | **2.88×** |
| **Q17** | `1,876.4 ms` (`33` GETs) | `512.3 ms` (`27` GETs) | `418.6 ms` (`18` GETs) | **4.48×** |
| **Q18** | `1,670.1 ms` (`35` GETs) | `319.1 ms` (`30` GETs) | `333.9 ms` (`14` GETs) | **5.23×** |
| **Q19** | `1,062.6 ms` (`25` GETs) | `372.0 ms` (`19` GETs) | `306.1 ms` (`11` GETs) | **3.47×** |
| **Q20** | `1,036.9 ms` (`24` GETs) | `180.0 ms` (`23` GETs) | `164.4 ms` (`11` GETs) | **6.31×** |
| **Q21** | `2,459.1 ms` (`44` GETs) | `507.4 ms` (`28` GETs) | `418.1 ms` (`23` GETs) | **5.88×** |
| **Q22** | `306.7 ms` (`11` GETs) | `201.3 ms` (`7` GETs) | `168.2 ms` (`4` GETs) | **1.82×** |
| **Total (22q)** | **`21.71 s`** (`432` GETs · `2,018 MiB`) | **`5.31 s`** (`353` GETs · `343 MiB` · **4.09×**) | **`4.69 s`** (`243` GETs · `356 MiB` · **4.63×**) | **22/22 wins** |

Across SF=1 S3 (`1M` RGs), dynamic join-filter pushdown pruned **4,185** Vortex zones and **3,408** Parquet page-index zones mid-flight (e.g., Q21 dynamically pruned 1,131 Vortex zones and 1,102 Parquet zones), and `LateMatCostGate` collapsed selective single-file scans like Q6 (`54.3 ms`) into a single S3 RTT.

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

On **10M-row ClickBench over Cloud S3 (`s3_50ms`)**:
- **CB-Q0 (`COUNT(*)`)**: `0.56 ms` (`0` data GETs via exact statistics) vs `1,558.0 ms` on native DataFusion Parquet.
- **CB-Q23 (`URL LIKE` + `GROUP BY`, Parquet)**: `1,549.7 ms` (**17 GETs**) vs `2,374.1 ms` (**1,501 GETs**) on native DataFusion Parquet (**88×** fewer HTTP GETs, **1.53×** faster).
- **CB-Q20 (Substring scan)**: `1,461.9 ms` (`48` GETs) vs `2,217.2 ms` (`101` GETs) on native DataFusion Parquet (**1.52×** faster).

### Opt-In DataFusion Physical Optimizer Rules (`optimizer_rules_bench`)

Comparing default scan execution against ScanDAL's opt-in DataFusion physical optimizer rules (5/5 wins on NVMe & S3):

| Optimizer Rule | Query Pattern | ScanDAL (Parquet) | ScanDAL (Vortex) | Cloud S3 I/O Impact |
| :--- | :--- | ---: | ---: | :--- |
| **`NestedFieldProjectionRule`** | `SELECT user['address']['zip']` (200K nested rows) | **6.54×** NVMe | **2.76×** NVMe | **27.8×** less S3 MiB (`0 B` sibling column I/O) |
| **`TopKZoneOrderRule`** | `ORDER BY l_orderkey DESC LIMIT 20` (6M rows) | **6.32×** S3 | **12.62×** NVMe | `95%+` zones pruned before I/O |
| **`AggregatePushdownRule`** | `COUNT`/`MIN`/`MAX`/`SUM` (6M rows) | **4.50×** NVMe | **3.30×** NVMe | **66×** less S3 MiB |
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

### 5-Way Storage & Scan Suite — Simulated Cloud S3 (`50 ms` TTFB, `100 MiB/s`, Cold Data / Warm Catalog, 3 Iterations)

| Query | Native DuckDB (`.duckdb`) | Native DuckDB (`read_parquet`) | DuckDB + ScanDAL (`.duckdb`) | DuckDB + ScanDAL (Parquet) | DuckDB + ScanDAL (Vortex) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Q1** (7-col aggregate) | `424.1 ms` (`135` GETs) | `308.6 ms` (`98` GETs) | `632.1 ms` (`12` GETs) | **`259.2 ms`** (`49` GETs) | **`233.8 ms`** (**`5` GETs**) |
| **Q6** (1.9% selective filter) | `100.1 ms` (`28` GETs) | `121.8 ms` (`33` GETs) | `195.8 ms` (`14` GETs) | **`75.4 ms`** (`11` GETs) | `244.6 ms` (**`6` GETs**) |
| **Range** (`l_orderkey`) | `54.3 ms` (`1` GET) | `55.2 ms` (`1` GET) | `108.9 ms` (`2` GETs) | `59.7 ms` (`1` GET) | `55.5 ms` (`1` GET) |
| **Wide 2-col projection** | `58.1 ms` (`2` GETs) | `56.7 ms` (`1` GET) | `211.7 ms` (`3` GETs) | `71.6 ms` (`1` GET) | `110.3 ms` (`2` GETs) |
| **Q14** (`lineitem ⋈ part`) | `116.5 ms` (`14` GETs) | `122.2 ms` (`8` GETs) | `281.2 ms` (`12` GETs) | `200.6 ms` (`7` GETs) | `190.3 ms` (**`3` GETs**) |
| **Total** | `753.1 ms` (`180` GETs) | `664.5 ms` (`141` GETs) | `1,429.7 ms` (`43` GETs) | **`666.5 ms`** (**`69` GETs**) | `834.5 ms` (**`17` GETs**) |

*Architectural note: Over Cloud S3 with `SharedIoPump` on a dedicated thread + surviving-zone read announcement wired into `scandal-duckdb`, `ScanDAL (Parquet)` now matches native `read_parquet` (`666.5 ms` vs `664.5 ms`) at **2.0× fewer GETs** (`69` vs `141`) and beats both native `.duckdb` and `read_parquet` on Q1 (`259.2 ms` vs `424.1 ms` / `308.6 ms`) and Q6 (`75.4 ms` vs `100.1 ms` / `121.8 ms`). `ScanDAL (Vortex)` cuts total HTTP GETs by **10.6×** vs native `.duckdb` (`17` vs `180`) and **8.3×** vs `read_parquet` (`17` vs `141`) and wins Q1 outright (`233.8 ms` / `5` GETs), while remaining Vortex Q6 latency (`244.6 ms` / `6` GETs) reflects sequential late-materialization RTTs across `> 1 MiB` column-major gaps.*

### DuckDB Full SQL Suites (NVMe)

| Suite | Native DuckDB (`.duckdb`) | Native DuckDB (`read_parquet`) | DuckDB + ScanDAL (Vortex) |
| :--- | ---: | ---: | :--- |
| **TPC-H SF=1 (22 queries)** | **`193.3 ms`** (`7.25 ms` gm) | `432.3 ms` (`17.62 ms` gm) | **`233.7 ms`** (`9.49 ms` gm · **1.85×** sum / **1.86×** gm vs `read_parquet`, **22/22** wins vs PQ, `0.83×` of native `.duckdb`, beating `.duckdb` on Q10/Q13/Q19/Q22) |
| **ClickBench (43 queries, 100M rows)** | `18.74 s` (`85.1 ms` gm) | `23.57 s` (`174.2 ms` gm) | **`16.17 s`** (`97.3 ms` gm · **1.46×** sum / **1.79×** gm vs `read_parquet`, **1.16×** faster total sum than native `.duckdb`, **40/43** wins vs PQ) |

### Pure-Rust `.duckdb` Format Reader on Cloud S3 (`s3_50ms`)

Using `scandal-duckdb-format` to read remote `.duckdb` files directly over object storage without C++ DuckDB:
- **Pipelined 1-RTT open**: `53.3 ms` (`2` GETs, `262 KiB`) on 6M-row `tpch_sf1.duckdb`.
- **Metadata aggregates (`COUNT(*)`, `MIN`, `MAX`)**: `0` data GETs.
- **Range pruning (`l_orderkey 100K..120K`)**: `48 / 49` row groups pruned (`-99.4%` data I/O).
- **Q6 pruning**: `38 / 49` row groups pruned (`-90.2%` data I/O).
- **Q1 7-column scan throughput**: `87.1 MiB/s` goodput on a `100 MiB/s` link.

---

## 4. Standalone Parquet Reader (`scandal-parquet` vs `parquet-rs`)

Direct comparison of `scandal-parquet` against `parquet-rs`'s `ArrowReader` across 5 workloads on NVMe and simulated Cloud S3 (14/14 wins across the full matrix):

| Workload | NVMe (`parquet-rs`) | NVMe (`scandal-parquet`) | NVMe Speedup | S3 (`parquet-rs`) | S3 (`scandal-parquet`) | S3 GETs |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **TPC-H SF=1 selective filter** (6M rows) | `20.78 ms` | **`0.49 ms`** | **42.4×** | `845.4 ms` | **`108.0 ms`** (**7.8×**) | `43 → 2` |
| **Nested `List<i32>`** (5K × 4K) | `30.58 ms` | **`0.81 ms`** | **37.8×** | `246.2 ms` | **`118.3 ms`** (**2.1×**) | `4 → 2` |
| **ClickBench URL `LIKE`** (10M NVMe / 1M S3) | `247.95 ms` | **`16.65 ms`** | **14.9×** | `360.3 ms` | **`169.7 ms`** (**2.1×**) | `106 → 3` (**35.3×**) |
| **ClickBench / SF=1 projection** | `127.44 ms` | **`10.50 ms`** | **12.1×** | `715.9 ms` | **`112.3 ms`** (**6.4×**) | `33 → 2` |
| **Shredded Variant** (200K rows, 38 leaves) | `13.76 ms` | **`6.19 ms`** | **2.2×** | `720.6 ms` | **`122.9 ms`** (**5.9×**) | `393 → 2` (**196.5×**) |

### Nested `List` & `List<Struct<List>>` over Cloud S3 (`nested_s3_bench`)

Comparing ScanDAL's cost-gated 1-RTT speculative nested element prefetch (`LateMaterializationMode::Adaptive`, default) against strict sequential `offsets → elements` late materialization (`AlwaysLate`), `scandal-parquet` shredded Dremel (`ShreddedPack`), and `parquet-rs` over simulated Cloud S3 (`s3_50ms`: `50 ms` TTFB, `100 MiB/s`, 3 iterations, exact row parity):

| Workload | `scandal-vx` (AlwaysLate) | `scandal-vx` (Adaptive) | `scandal-pq` (Shredded) | `parquet-rs` | Adaptive Speedup |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **`list_i32_full`** (`10K × 64 i32`, full) | `105.54 ms` (`2` GETs) | **`54.15 ms`** (`1` GET · `0.01 MiB`) | `55.29 ms` (`1` GET · `2.15 MiB`) | `56.68 ms` (`1` GET · `2.15 MiB`) | **1.95×** vs AlwaysLate · **1.05×** vs `parquet-rs` |
| **`list_i32_flt2pct`** (`tag < 200`, 2%) | `157.43 ms` (`3` GETs) | **`53.06 ms`** (`1` GET · `0.01 MiB`) | `56.44 ms` (`1` GET · `2.19 MiB`) | `105.25 ms` (`2` GETs · `1.21 MiB`) | **2.97×** vs AlwaysLate · **1.98×** vs `parquet-rs` |
| **`doubly_nested_full`** (`List<Struct<List<i64>>>`, 4K) | `157.80 ms` (`4` GETs) | **`53.22 ms`** (`1` GET · `0.60 MiB`) | `56.11 ms` (`1` GET · `0.70 MiB`) | `55.67 ms` (`1` GET · `0.70 MiB`) | **2.97×** vs AlwaysLate · **1.05×** vs `parquet-rs` |
| **`large_payload_flt1pct`** (`List<Binary>`, 16 MiB, 1%) | `157.00 ms` (`3` GETs · `4.00 MiB`) | **`105.19 ms`** (`3` GETs · `4.00 MiB`) | `157.20 ms` (`3` GETs · `1.02 MiB`) | `104.55 ms` (`2` GETs · `1.02 MiB`) | **1.49×** vs AlwaysLate · defers 16 MiB elements (`12 MiB` saved) |

Additional standalone milestones:
- **1,000-column wide table (5 projected, S3)**: `54.35 ms` in **1 HTTP GET** (`734 KiB`).
- **1,000-file lazy table open**: **0 eager metadata GETs** until files are actually visited.
- **Standalone Vortex scan (6M `lineitem`, 16T NVMe)**: **`5.49B rows/s`** (`1.09 ms`).

---

## 5. Multi-Query Runtime, Memory Budgets, probes, `Merge`, & Resilience

### 7-Query Simultaneous `ScanRuntime` + `S3FifoCache` (`runtime_bench`)

Seven concurrent TPC-H SF=1 queries (`Q1, Q3, Q5, Q6, Q12, Q14, Q18`) sharing one `ScanRuntime` with a `72 MiB` (`64 MiB` data + `8 MiB` pinned) native **S3-FIFO** cache *(Yang et al., SOSP ’23 — storage-agnostic 3-queue scan-resistant FIFO cache, not AWS S3-specific)* inside `FairSpillPool`:

| Configuration | Wall Time (`s3_50ms`) | Speedup vs Native DF PQ | S3 GETs / Cache Hit | NVMe RSS Delta |
| :--- | ---: | ---: | :--- | ---: |
| **Native DataFusion (Parquet)** | `8,097.5 ms` | `1.0×` | uncached (baseline) | `384.6 MiB` |
| **ScanDAL (Parquet) · Cold shared runtime** | `1,440.4 ms` | **5.6×** | `-38.1%` MiB vs isolated | **`127.8 MiB`** (**3.0×** lower) |
| **ScanDAL (Parquet) · Warm `S3FifoCache`** | **`383.7 ms`** | **21.1×** | `31` GETs (`84.8%` hit) | `0 B` pool leak |
| **ScanDAL (Vortex) · Cold shared runtime** | `787.4 ms` | **10.3×** | `-36.5%` GETs vs isolated | `0 B` pool leak |
| **ScanDAL (Vortex) · Warm `S3FifoCache`** | **`88.4 ms`** | **91.6×** | **`0` GETs (`100%` hit)** | `0 B` pool leak |

### Pluggable `KvCache` Tiers & Out-of-Band Writes (`kv_cache_bench`)

Simulated Cloud S3 (`50 ms` TTFB, `100 MiB/s`, `100K` rows, 3 iterations) across real Vortex and Parquet files using ScanDAL's pluggable `KvCache`, `CachePolicy` (`AlwaysStorePolicy`, `CostBenefitPolicy`, `SecondHitPolicy`), and non-blocking out-of-band `CacheWriteSink`:

| Workload | Format | Cold (No KV) | Cold (`100 ms` Slow Writer) | Warm KV Hit | Speedup / I/O Impact |
| :--- | :--- | ---: | ---: | ---: | :--- |
| **Tier-2 split result** (`WHERE tag < 2000`) | Vortex | `52.50 ms` (`1` GET) | **`53.82 ms`** (`0 ms` write stall) | **`0.03 ms`** (`0` GETs) | **1,750×** faster · `0` S3 GETs |
| **Tier-2 split result** (`WHERE tag < 2000`) | Parquet | `53.87 ms` (`1` GET) | **`52.79 ms`** (`0 ms` write stall) | **`0.07 ms`** (`0` GETs) | **770×** faster · `0` S3 GETs |
| **Tier-2 aggregate** (`COUNT`, `SUM`) | Vortex | `53.24 ms` (`1` GET) | — | **`0.03 ms`** (`0` GETs) | **1,775×** faster · `0` S3 GETs |
| **Tier-2 aggregate** (`COUNT`, `SUM`) | Parquet | `53.84 ms` (`1` GET) | — | **`0.07 ms`** (`0` GETs) | **769×** faster · `0` S3 GETs |
| **Tier-1 cross-query conjunct** (`col_b` after `col_a`) | Parquet | `53.99 ms` (`0.182 MiB`) | — | **`53.59 ms`** (`0.036 MiB`) | **5.1×** fewer S3 bytes (skips filter col) |
| **`SecondHitPolicy`** (Run 1 → Run 2 → Run 3) | Vortex / Parquet | `53.75 ms` / `52.90 ms` (`0` writes) | `53.52 ms` / `53.83 ms` (admitted) | **`0.06 ms` / `0.19 ms`** (`0` GETs) | Zero cache pollution on 1-shot queries |

### Tight Memory Budgets (`sf10_memory_bench`)

- **TPC-H SF=10 Q6 filter (Parquet, NVMe, `64 MiB` `SegmentBudget`)**: **`1.10B rows/s`** (`15.0 GiB/s` logical) at `135 MiB` total process RSS.
- **TPC-H SF=10 Q1 aggregate (DataFusion, NVMe, `64 MiB` `SegmentBudget`)**: `189.15 ms` with **`+0.1 MiB` RSS delta**.

### Point lookups and sorted semi/anti-joins

`scandal::operator::probe` provides `RandomProbe` for row addresses and unsorted keys and `SortedProbe` for ordered keys. Both accept `push_input` and return `NeedInput` when they need more. After `finish_input`, the host keeps stepping until `Done` to collect buffered matches or an unmatched anti-join tail.

| Pattern | Setup | Result |
| :--- | :--- | :--- |
| **`RandomProbe` + `S3FifoCache` (Vortex)** | 1,000 row IDs/batch, 6M rows, `s3_50ms` + scan pollution | **`0.50 ms` p50** (**107.1×** faster than uncached), **`99.7%`** hit rate |
| **`RandomProbe` + `S3FifoCache` (Parquet)** | 1,000 row IDs/batch, 6M rows, `s3_50ms` + scan pollution | **`2.83 ms` p50** (**19.6×** faster than uncached), **`98.6%`** hit rate |
| **16-node bounded-load routing** (historical experiment) | 18% hot-key skew across 16 nodes | Caps max load at **`1.25×`** (vs `3.64×` strict JumpHash), **`92.7%`** hit rate, **3.75×** fewer S3 GETs vs round-robin |
| **`SortedProbe` (Semi-join)** | 0.01% keys, 6M-row Vortex `lineitem`, 8T NVMe / S3 | **19.0×** faster NVMe (`0.63 ms`), **65.0×** fewer S3 bytes (`727/733` zones skipped) |
| **`SortedProbe` (Anti-join / `Exclude`)** | 0.01% keys, 6M rows | Skips **`99.2%`** of key blocks |

### `scandal::operator::merge::Merge` (Zero-Recompression LSM Compaction)

| Pattern | Setup | Result |
| :--- | :--- | :--- |
| **4-Way LSM Compaction vs. DataFusion 56 + Parquet (`LastWriteWins`, single-key `i64`)** | 524K rows (64 zones × 8K), 50% / 80% disjoint, NVMe | `50%` disjoint: DF+PQ `21.91 ms` vs ScanDAL **`17.07 ms`** (**1.28×**, `762.5 MiB/s`); `80%` disjoint: DF+PQ `28.00 ms` vs ScanDAL **`15.66 ms`** (**1.79×–2.39×**, **`826.5 MiB/s`**, `52` `PassthroughZone`s) |
| **4-Way LSM Compaction vs. DataFusion 56 + Parquet (`KeepAll`, single-key `i64`)** | 524K rows, 80% disjoint, NVMe | DF+PQ `28.96 ms` vs ScanDAL **`22.74 ms`** (**1.27×–1.34×**, `569.4 MiB/s`, `10.39 MiB` zero-decode spliced) |
| **4-Way Vortex LSM Compaction (`KeepAll` / `LastWriteWins`)** | 524K rows, NVMe | **3.21×** (`KeepAll`) / **4.08×** (`LastWriteWins`, **`746.3 MiB/s`**) faster than decode+re-encode compaction via `PassthroughZone`s |
| **8-Way Sorted Merge (`LastWriteWins`)** | 1.05M rows, NVMe / S3 | `3.26 ms` vs `17.36 ms` 20-thread naive merge (`68%` `PassthroughZone`s) |

*Note on composite `(tenant_id: Utf8 ASC, ts: i64 DESC)` keys (`Merge<RowKey>` via `vortex-row`): all 6 overlap/policy cells pass 100% bit-exact `RowDigest` parity with exact `12`/`32`/`52` zero-decode passthrough zones, while `VortexPassthroughWriter`'s dictionary/string-view buffer compaction on re-encoded slots remains a known follow-up optimization (`lsm_df_parquet_bench`).*

### Fault Tolerance & Mid-Scan Adaptivity

- **Loopback HTTP fault injection** (mid-stream TCP resets every 7th request across 580 requests): **82 / 82** resets recovered cleanly with `0` hangs and **10.7×–16×** fewer total retries than `parquet-rs`.
- **Dynamic mid-scan filter** (6M Vortex `lineitem`, 0.1% join, 8T NVMe): **16.5×** faster, **70×** fewer bytes (`725 / 733` zones pruned mid-flight).
- **Early stop (`LIMIT 100`)** (6M Vortex `lineitem`, NVMe): **35.6×** faster, **222×** fewer bytes.
- **Deletion vectors (`DeleteSource`)** (6M rows, NVMe): `+0.03 ms` (`1.02×`) overhead at 1% deletes; `0.98 ms` at 50% deletes; `0.37 ms` at 99% deletes; **`0` delete GETs** on pruned S3 files.

---

## Reproducing These Benchmarks

All workspace benchmarks compile and run directly from the repository root:

```bash
# DataFusion 56 TPC-H SF=1 on simulated S3 (headline: 1M Parquet RGs, DF default pushdown_filters=false)
cargo bench -p scandal-bench --bench datafusion_tpch_clickbench -- --store s3 --only tpch --iters 3 --parquet-rg-rows 1000000 --df-pushdown-filters false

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

# Nested List & List<Struct<List>> over simulated Cloud S3 (50 ms TTFB, 100 MiB/s)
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

# DuckDB v2.0 5-way storage & scan benchmark over simulated Cloud S3 (50 ms TTFB, 100 MiB/s)
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_s3_5way

# DuckDB v2.0 full SQL suites (TPC-H SF=1 22q & ClickBench 43q, NVMe)
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release --example duckdb_native_suites

# Pure-Rust .duckdb reader over simulated Cloud S3
cargo run -p scandal-duckdb-format --release --example duckdb_s3_bench
```
