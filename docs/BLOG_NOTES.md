# `vortex-scandal` Engineering & Architecture Blog Notes

Running collection of architectural insights, unique capabilities, war stories with before/after numbers, and benchmark highlights for `vortex-scandal`.

---

## 1. One Shared Core (~85%) for 3 Access Patterns

Formats describe physical data with `scandal::plan::Plan`. The first 6 traits below cover decoding, layout, pruning and deletes. Two more support partition discovery and secondary indexes.
- `LeafNode` — synchronous decode of an already-fetched leaf chunk
- `LazyNode` — async metadata/layout expansion
- `ZoneSource` — zone-map / page-index statistics & pruning
- `FieldSource` — $O(1)$ lazy projected column lookup
- `NestedNode` — nested/shredded struct & list lowering
- `DeleteSource` — load stored deletes after pruning
- `PartitionSource` — materialize a child with its local `SubtreeDemand`
- `SecondaryIndex` — supply auxiliary evidence for `Plan::Indexed`

A host builds a `ScanRequest` in `scandal::operator::scan`. It passes that request to `Scan::open` for a direct scan or to `DirectorySnapshot::prepare` for a reusable `PreparedScan`. Each `PreparedScan::start` creates a fresh `Scan`. The host calls `Scan::worker` and drives each `ScanWorker` with `step` or `drive`.

The same physical plan supports `scandal::operator::probe::{SortedProbe, RandomProbe}` and `scandal::operator::merge::Merge`. Hosts step those operators directly. Both probes take `push_input` and drain after `finish_input`. A merge writer can copy a verified source range on `MergeProgress::PassthroughZone`.

- **Custom Vortex Layouts**: A `VortexLayoutLowerer` registry allows host engines and custom Vortex encodings to plug in without modifying core drivers.
- **Fn-Property-Driven Rules**: Rather than matching hardcoded built-in function IDs, `scandal`'s dictionary pushdown, stat pruning, and 0-I/O aggregate summaries dispatch on semantic function properties (strictness, fallibility, float ordering, overflow, NaN and empty-input semantics), so host-defined functions can participate when they supply the required guarantees.

---

## 2. Unique Capabilities Other Format Readers Don't / Can't Implement

- **Cross-RG / Cross-File `ReadHint::Announce` + `DemandEntryState::Held` + Detach-on-Retain**:
  - Stage 1 filter and metadata reads can announce sibling projection columns in the same coalesced GET.
  - `sim_s3_coalesced_64cols`: **64 GETs → 1 GET (55.8× faster)** on simulated S3 (`3202.50 ms → 57.42 ms`).
  - `sim_s3_announce_piggyback_9cols`: 8 sibling columns piggyback into 1 `FetchPriority::Pioneer` GET. A stage 2 `IoIntent::Fetch` hits `DemandEntryState::Held` in **0 extra GETs**.
  - **Detach-on-Retain**: Small retained slices detach from large coalesced parent buffers (`slice_len * 4 < parent_len`), preventing 4,000× (e.g. 16 MiB) slice pinning (`S9`).
- **100% float pruning without `NanCount` in the Parquet and synthetic stripe tests**:
  - Upstream `vortex-expr` `with_non_nan_guards` blocks float pruning whenever `nan_count` is missing.
  - `scandal` distinguishes floating-point comparison (IEEE-754 `==, <, <=, >, >=` against non-NaN literals with `±0.0` widening, sound even without `nan_count`) from an exact constant used to prove a predicate true.
- **Native Parquet-to-Vortex Page Decoding & Skipped Decoding (Zero Arrow Intermediate)**:
  - Decodes Parquet pages directly into Vortex `PrimitiveArray`, `VarBinViewArray` (single decompressed `ByteBuffer` + `Buffer<BinaryView>`), `DictArray`, and `BoolArray`.
  - **Lazy UTF-8 validation**: dictionary string columns validate UTF-8 *only* on dictionary entries referenced by surviving non-null codes.
  - **Skipped decoding**: Driven by `RowSet` / `Mask`, skips untouched pages via `OffsetIndex` and skips non-selected rows inside `PLAIN`, `RLE_DICTIONARY`, `DELTA_BINARY_PACKED`, and `BYTE_STREAM_SPLIT`.
  - **3-tier pruning waterfall**: Bloom filters before `PageIndex`, `u32 as i32` / `u64 as i64` Bloom bit handling, `Alignment::none()` on compressed bytes, and hostile footer guards.
- **5,000-Column Ultra-Wide $O(K)$ Scaling & $O(1)$ Wake**:
  - `ReadBatch` inline `CompletionSink::Batch`: **`1,677 → 9` allocations (186× fewer)**, **`2.21 ms → 302 µs` (7.3× faster)**, and **1 wake total**.
- **True Sans-IO Core + Built-In Utilization Telemetry**:
  - `ScanWorker::step` takes no timestamp. The host reports transfer timing through `IoScheduler::observe_transfer_sample_ns`. The core makes zero syscalls, zero `Instant::now()` calls and zero runtime spawns.
  - Loom-verified single-`AtomicU64` `Cursor` Bisect-on-Steal, Dekker `SeqCst` zero-waiter fast path, `FlightTable` initiator-abort, RAII `OrderedSpanCompletion` (`ScanOrder::RowOrdered` with `LIMIT 100` in **1 GET** across 20 morsels), and local-NVMe inline `pread <= 128 KiB` (local benchmark runner).
- **Iceberg, synthetic stripes & Host-Engine Aggregates**:
  - **Iceberg**: Metadata-first `DELETES` (0 delete I/O on pruned files) + direct Puffin DV `RoaringTreemap` $O(D+R)$ difference.
  - **Synthetic stripe fixture**: 1-RTT stripe footer and index reads + detached 256 KiB block cache.
  - **Parameterizable Aggregates**: Host-engine semantics (`DuckDB`, `Spark ANSI`, `ClickHouse`, `Postgres`) modeled cleanly without duplicating drivers.

---

## 3. War Stories & Real Hotspot Wins (Before / After)

| Component / Bug | Before / Symptom | After / Fix | Impact |
|---|---|---|---|
| `IoScheduler` hot path | `6.89 µs` | `526 ns` | **13× faster** |
| `ReadBatch` (`CompletionSink::Batch`) | `1,677` allocs, `2.21 ms` | `9` allocs, `302 µs`, 1 wake | **186× fewer allocs, 7.3× faster** |
| `SegmentBudget` admission | — | `9.5 ns` | **0-alloc** |
| Read coalescing (5,000 candidates) | — | `251 ns` | **0-alloc** |
| `RowSet` 4K-run skip | — | `8.8 ns` | **0-alloc** |
| Multi-worker `Plan::Concat` deadlock with `ScanOrder::RowOrdered` | A steal split `runs[0]` before chunk `0` was owned. The worker returned `ScanWorkerProgress::Blocked` while the frontier still had work | The worker claims chunk `0` first and returns `ScanWorkerProgress::Yield` while the frontier or the local run has work | **0 deadlocks**, exact `LIMIT 100` TTFB preserved |
| `vortex-buffer::slice_ref_with_alignment` panic | Panicked when `parent` came from `Bytes` (`align == 1`) and `requested_alignment > 1`, even when pointer was aligned | Added `\|\| parent.alignment() < alignment` in `DetachPolicy::slice_host` + logged upstream | **0 panics** on `Bytes`-backed segments |
| `StructLayout` `slot(0)` validity off-by-1 | `slot(i)` vs `slot(i + 1)` confusion on nullable `StructLayout`s | Fixed to `layout.slot(field_idx + 1)` + logged typed `field_slot(i)` request upstream | Eliminated silent field/validity misalignment |

---

## 4. Head-to-Head Standalone Benchmarks (`scandal-vortex` vs `vortex-v1` & `parquet-rs`, M5 Max)

### `scandal-vortex` Head-to-Head (Full Arrow `RecordBatch` Materialization)

| Dataset | Engine | Store | Wall (ms) | Rows/s | GETs | Bytes Read | Max In-Flight | Speedup (`scandal-vortex`) |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **`lineitem_sf01`** (600K, 3 cols) | `parquet-rs` | `nvme` | 1.61 | 372.9M | — | — | — | **3.35× faster** |
| `lineitem_sf01` | `vortex-v1` | `nvme` | 0.76 | 790.4M | — | — | — | **1.58× faster** |
| **`lineitem_sf01`** | **`scandal-vortex`** | **`nvme`** | **0.48** | **1.24B** | — | — | — | **1.00× (winner)** |
| `lineitem_sf01` | `parquet-rs` | `s3_50ms` | 161.11 | 3.72M | 5 | 78 KB | 3 | **1.48× faster (2.5× fewer GETs)** |
| `lineitem_sf01` | `vortex-v1` | `s3_50ms` | 106.96 | 5.61M | 2 | 2.69 MB | 1 | ~1.01× parity (fewer bytes) |
| **`lineitem_sf01`** | **`scandal-vortex`** | **`s3_50ms`** | **108.49** | **5.53M** | **2** | **2.61 MB** | **1** | **2-GET 2-RTT floor** |
| **`clickbench_1m`** (1M, `EventTime`+`URL`) | `parquet-rs` | `nvme` | 13.20 | 75.7M | — | — | — | **15.0× faster** |
| `clickbench_1m` | `vortex-v1` | `nvme` | 1.12 | 895.3M | — | — | — | **1.27× faster** |
| **`clickbench_1m`** | **`scandal-vortex`** | **`nvme`** | **0.88** | **1.14B** | — | — | — | **1.00× (winner)** |
| `clickbench_1m` | `parquet-rs` | `s3_50ms` | 183.94 | 5.44M | 4 | 1.56 MB | 2 | **1.69× faster** |
| `clickbench_1m` | `vortex-v1` | `s3_50ms` | 107.15 | 9.33M | 2 | 15.13 MB | 1 | **2.93× fewer S3 bytes read!** |
| **`clickbench_1m`** | **`scandal-vortex`** | **`s3_50ms`** | **108.75** | **9.20M** | **3** | **5.16 MB** | **2** | **2 RTTs (`max_if=2`), skips 10 MB gap** |
| **`statpopgen_5k`** (5K × 4,000 `List<i32>`) | `parquet-rs` | `nvme` | 27.78 | 180.0K | — | — | — | **28.1× faster (34.3× @ 8T)** |
| `statpopgen_5k` | `vortex-v1` | `nvme` | 2.48 | 2.02M | — | — | — | **2.51× faster (3.06× @ 8T)** |
| **`statpopgen_5k`** | **`scandal-vortex`** | **`nvme`** | **0.99** | **5.07M** | — | — | — | **1.00× (winner; `0.81 ms` @ 8T)** |
| `statpopgen_5k` | `parquet-rs` | `s3_50ms` | 203.41 | 24.6K | 3 | 107 KB | 1 | **1.87× faster** |
| `statpopgen_5k` | `vortex-v1` | `s3_50ms` | 112.74 | 44.3K | 2 | 5.07 MB | 1 | **1.04× faster** |
| **`statpopgen_5k`** | **`scandal-vortex`** | **`s3_50ms`** | **108.64** | **46.0K** | **2** | **6.05 MB** | **1** | **1.00× (winner, 2 GETs)** |
| **`wide_1k`** (1,000 cols, $K=5$ proj) | `parquet-rs` | `nvme` | 1.49 | 6.73M | — | — | — | **1.03× cold / 2.40× warm (`0.62 ms`)** |
| `wide_1k` | `vortex-v1` | `nvme` | 1.63 | 6.13M | — | — | — | **1.13× cold / 2.63× warm (`0.62 ms`)** |
| **`wide_1k`** | **`scandal-vortex`** | **`nvme`** | **1.44** | **6.94M** | — | — | — | **1.00× (winner; `0.62 ms` warm)** |
| `wide_1k` | `parquet-rs` | `s3_50ms` | 161.04 | 62.1K | 7 | 388 KB | 5 | **2.92× faster (7× fewer GETs)** |
| `wide_1k` | `vortex-v1` | `s3_50ms` | 108.26 | 92.4K | 2 | 799 KB | 1 | **1.96× faster (2× fewer GETs)** |
| **`wide_1k`** | **`scandal-vortex`** | **`s3_50ms`** | **55.22** | **181.1K** | **1** | **734 KB** | **1** | **1-GET 1-RTT tail preload winner!** |

### `scandal-vortex` NVMe Thread Scaling (`1 / 2 / 4 / 8 / 16` Workers)

| Dataset | 1T | 2T | 4T | 8T | 16T | Peak Scaling & Worker Telemetry |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **`lineitem_sf01`** (600K) | 1.78 ms (337M/s) | 1.20 ms (501M/s) | 0.77 ms (778M/s) | **0.63 ms (959M/s)** | 0.71 ms (844M/s) | **2.83×** (`89.4% -> 77.5%` CPU, `8.5%` I/O wait) |
| **`clickbench_1m`** (1M) | 4.34 ms (230M/s) | 2.33 ms (429M/s) | 1.30 ms (771M/s) | 0.96 ms (1.04B/s) | **0.89 ms (1.12B/s)** | **4.88×** (`93.9% -> 83.5%` CPU, `<8.5%` I/O wait) |
| **`statpopgen_5k`** (20M list vals) | 2.26 ms (2.21M/s) | 1.32 ms (3.77M/s) | 0.99 ms (5.05M/s) | **0.81 ms (6.19M/s)** | 0.98 ms (5.12M/s) | **2.79×** (`93.4% -> 64.6%` CPU across 20 list morsels) |
| **`wide_1k`** (1,000 cols, 1 morsel) | **0.62 ms (16.2M/s)** | 0.64 ms (15.6M/s) | **0.62 ms (16.1M/s)** | **0.62 ms (16.2M/s)** | 0.70 ms (14.2M/s) | $O(K=5)$ lazy `VortexFieldSource` (`0.62 ms` sub-ms!) |

**Key Takeaways**:
- **Wins all 4 NVMe workloads against both `vortex-v1` and `parquet-rs`** (`1.24B rows/s` on `lineitem_sf01`, `1.14B rows/s` on `clickbench_1m`, `6.19M rows/s` / `124B` list vals/s equiv on `statpopgen_5k`, `0.62 ms` warm on `wide_1k`).
- **1-RTT sub-MiB S3 open + `ReadHint::Announce` gap-skipping coalescing**: `wide_1k` (`s3_50ms`) resolves footer + all 5 projected columns in **1 single GET (`55.22 ms`, `1.96×` faster than `vortex-v1`, `2.92×` faster than `parquet-rs`)**; `clickbench_1m` (`s3_50ms`) finishes in **2 RTTs (`108.75 ms`) while transferring `2.93×` fewer bytes (`5.16 MB` vs `15.13 MB`)** than `vortex-v1`.

| **`clickbench_like`** (`1M -> 50K`, `LIKE '%vortex%'`) | **`scandal-pq`** | **`nvme`** | **17.72** | **2.82M** | — | — | — | **1.83× faster (`0.0%` I/O wait vs `parquet-rs` `32.42 ms`)** |
| **`clickbench_like`** (`1M -> 50K`, `LIKE '%vortex%'`) | **`scandal-pq`** | **`s3_50ms`** | **185.97** | **268.9K** | **3** | **1.63 MB** | **1** | **2.06× faster & `35.3×` fewer GETs (`106 -> 3`, `parquet-rs` `383.08 ms`)** |
| **`cb10m_proj`** (`10M` rows, 16T NVMe) | **`scandal-pq`** | **`nvme`** | **26.77** | **373.5M** | — | — | — | **7.87× faster (`parquet-rs` `227.74 ms`), `12.99×` 1T->16T scaling (`0.0%–0.7%` I/O wait)** |

*(S3 war story: `parquet-rs` `RowFilter` fragments `clickbench_like` into **106 separate GETs (`max_if=51`)**, whereas `scandal-pq`'s `ReadHint::Announce` + `CoalesceConfig::object_store()` coalesces the entire filtered scan into **3 GETs**!)*

### `scandal-parquet` Head-to-Head (`parquet-rs` vs `scandal-parquet`, Full Arrow `RecordBatch` Output, M5 Max)

**Clean-sweeps `parquet-rs` 10 out of 10 across all 5 queries on BOTH NVMe and `s3_50ms`:**

| Query | Engine | Store | Wall (ms) | Rows/s | GETs | Bytes Read | Max In-Flight | Speedup (`scandal-pq` vs `parquet-rs`) |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **`lineitem_sf01`** (600K, 3 cols) | `parquet-rs` | `nvme` | 1.25 | 481.4M | — | — | — | — |
| **`lineitem_sf01`** | **`scandal-pq`** | **`nvme`** | **1.07** *(0.56 @ 4T)* | **560.1M** *(1.07B @ 4T)* | — | — | — | **1.17× @ 16T / 2.23× @ 4T (`1.07B rows/s`!)** |
| `lineitem_sf01` | `parquet-rs` | `s3_50ms` | 214.81 | 2.79M | 6 | 85.0 KB | 3 | — |
| **`lineitem_sf01`** | **`scandal-pq`** | **`s3_50ms`** | **106.37** | **5.64M** | **2** | **142.0 KB** | **1** | **2.02× faster (`6 -> 2 GETs`, 2-RTT floor!)** |
| **`lineitem_flt`** (`shipdate>=10400 & disc<0.03`) | `parquet-rs` | `nvme` | 4.71 | 1.43M | — | — | — | — |
| **`lineitem_flt`** | **`scandal-pq`** | **`nvme`** | **2.04** *(1.45 @ 1T)* | **3.31M** *(4.66M @ 1T)* | — | — | — | **2.31× @ 16T / 3.25× @ 1T (IEEE-754 float prune w/o `NanCount`!)** |
| `lineitem_flt` | `parquet-rs` | `s3_50ms` | 321.58 | 21.0K | 10 | 73.0 KB | 3 | — |
| **`lineitem_flt`** | **`scandal-pq`** | **`s3_50ms`** | **108.62** | **62.1K** | **2** | **142.0 KB** | **1** | **2.96× faster (`10 -> 2 GETs` = 5× fewer GETs!)** |
| **`clickbench_1m`** (1M, `EventTime`+`URL`) | `parquet-rs` | `nvme` | 12.96 | 77.1M | — | — | — | — |
| **`clickbench_1m`** | **`scandal-pq`** | **`nvme`** | **2.07** | **483.6M** | — | — | — | **6.26× faster (`10.56×` 1T->16T scaling!)** |
| `clickbench_1m` | `parquet-rs` | `s3_50ms` | 228.93 | 4.37M | 5 | 1.58 MB | 2 | — |
| **`clickbench_1m`** | **`scandal-pq`** | **`s3_50ms`** | **111.09** | **9.00M** | **3** | **1.63 MB** | **2** | **2.06× faster (`5 -> 3 GETs`, 2 RTTs, skips 8.4 MB gap)** |
| **`statpopgen_5k`** (5K × 4,000 `List<i32>`) | `parquet-rs` | `nvme` | 29.14 | 171.6K | — | — | — | — |
| **`statpopgen_5k`** | **`scandal-pq`** | **`nvme`** | **6.27** | **797.4K** | — | — | — | **4.65× @ 16T / 5.53× @ 8T (`0.6%` I/O wait)** |
| **`wide_1k`** (1,000 cols, $K=5$ proj) | **`scandal-pq`** | **`nvme`** | **0.54** *(warm)* | — | — | — | — | **2.54× faster (`1.37 ms -> 0.54 ms`)** |
| **`wide_1k`** | **`scandal-pq`** | **`s3_50ms`** | **107.65** | — | — | — | — | **1.96×–1.97× faster (`210.72 ms -> 107.65 ms`)** |

**`scandal-parquet` War Stories (`#177`)**:
1. **Native Zero-Arrow `ParquetPageDecoder` Swap (`3.32×` faster + fixed `parquet::arrow` `DictionaryBuffer` bug)**:
   - *Before (`ParquetPushDecoder` -> Arrow -> `from_arrow_array`)*: `lineitem_sf01` NVMe 16T was `1.86 ms` (`323M rows/s`), AND on `lineitem_flt` (`RowSelection` skipping pages `0..573,440`), `parquet-rs`'s Arrow `DictionaryBuffer` silently compacted & re-numbered `dict_col.keys()` to `0..K`, mismatching the values in `Plan::Dict` (`0` rows returned instead of `6,742`)!
   - *After (`ParquetPageDecoder` direct to Vortex `DictArray`/`PrimitiveArray`/`VarBinViewArray`)*: `lineitem_sf01` NVMe dropped `1.86 ms -> 0.56 ms` (**3.32× faster**, `1.07B rows/s`), `clickbench_1m` hit **`2.07 ms` (`6.26×` over `parquet-rs`, `10.56×` 1T->16T scaling)**, and `lineitem_flt` matched all `6,742` rows bit-for-bit at **`1.45 ms` (`3.25×` over `parquet-rs` NVMe, `2.96×` & `5×` fewer GETs on S3)**.
2. **Heaviest-Column Page-Aligned Morsel Cuts**: Anchoring intra-RowGroup morsel boundaries on the largest compressed column (`URL` on `clickbench_1m`) eliminated duplicate Zstd decompression of spanning 1 MiB string pages across adjacent workers.
3. **$O(K)$ Selective `ParquetSchemaMap` + Adaptive 512 KiB Wide-Table Tail Prefetch**: Skipping `from_arrow_field` on 995 unprojected columns + 512 KiB tail prefetch on `>=16 MiB` files cut `wide_1k` NVMe `1.37 ms -> 0.54 ms` (**2.54× faster**) and `wide_1k` S3 `210.72 ms -> 107.65 ms` (**1.96× faster**).

### `scandal-vortex` vs `vortex-v1` vs `vortex-v2` (`scan_file`) vs `parquet-rs` (M5 Max, `#199`)

| Dataset | `parquet-rs` | `vortex-v1` | `vortex-v2` (`scan_file`) | **`scandal-vortex` (peak)** | Winner & Notes |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **`lineitem_sf01` NVMe** | 1.55 ms (388M/s) | 0.59 ms (1.02B/s) | 0.61 ms (981M/s) | **0.43 ms (1.40B/s)** | **`scandal-vortex` (`1.37×` vs v1, `1.42×` vs v2, `3.60×` vs pq)** |
| **`clickbench_1m` NVMe** | 15.27 ms (65.5M/s) | 1.18 ms (846M/s) | 1.62 ms (616M/s) | **0.74 ms (1.36B/s)** | **`scandal-vortex` (`1.59×` vs v1, `2.19×` vs v2, `20.6×` vs pq)** |
| **`statpopgen_5k` NVMe** | 29.52 ms (169K/s) | 2.53 ms (1.97M/s) | 2.18 ms (2.29M/s) | **0.70 ms @ 8T (7.16M/s)** | **`scandal-vortex` (`3.11×` vs v2, `3.61×` vs v1, `42.2×` vs pq)** |
| **`wide_1k` NVMe** | 0.70 ms (14.2M/s) | 1.14 ms (8.74M/s) | 1.60 ms (6.25M/s) | **0.55 ms (18.0M/s)** | **`scandal-vortex` (`1.27×` vs pq, `2.07×` vs v1, `2.91×` vs v2)** |
| **`wide_1k` `s3_50ms`** | 157.94 ms (7 GETs) | 109.11 ms (2 GETs) | 107.35 ms (2 GETs) | **54.35 ms (1 GET, 734 KB)** | **`scandal-vortex` (`1.98×` vs v2, `2.01×` vs v1, `2.91×` vs pq)** |
| **`clickbench_10m` NVMe** | — | 6.53 ms (1.53B/s) | 6.47 ms (1.55B/s) | **5.70 ms (1.76B/s)** | **`scandal-vortex` (`1.14×` faster than both v1 & v2, `~105 GB/s` DRAM write!)** |

### `scandal-vortex` 10M-Row NVMe Scaling (`clickbench_10m`: 10,000,000 Rows)

| Threads | Wall (ms) | Rows/s | Speedup vs 1T | CPU% | I/O Wait% | Frontier% |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **1T** | 28.06 | 356.4M | 1.00× | **99.8%** | **0.2%** | **0.0%** |
| **2T** | 16.47 | 607.3M | 1.70× | **99.2%** | **0.8%** | **0.0%** |
| **4T** | 10.32 | 968.6M | 2.72× | **98.8%** | **1.2%** | **0.0%** |
| **8T** | 7.22 | 1.39B | 3.89× | **97.4%** | **2.6%** | **0.0%** |
| **16T** | **5.70** | **1.76B** | **4.93×** | **93.7%** | **6.3%** | **0.0%** |

**NVMe `io_wait` War Story (`8.5%–35.7% -> 0.0%–2.6%`)**:
- Coalescing already-large Vortex segments into `2 MiB` buffers on NVMe triggered `DetachPolicy` (`slice_len * 4 < parent_len`), copying `52 MB` of segments on `clickbench_10m`. Switching NVMe to segment-aligned direct `ObjectSpec` (coalescing disabled, concurrency 128) made `DemandEntryState::Held` 100% zero-copy, while `ReadHint::Prefetch` + 32-shard `DecodedSegmentCache` drove NVMe `io_wait` to `0.0%–2.6%` (`0.0%` frontier wait).

### 1T `clickbench_1m` Parquet Hotspot War Story (`22.11 ms -> 11.29 ms`, beating `parquet-rs` `12.75 ms` even at 1T, `#205`)

1. **Straddling-Page 2× Zstd Re-Decompression + Darwin `mach_vm_map` `vm_map_lock` Storm**:
   - `EventTime` anchored the 49 morsel cuts while `URL` (~780 KiB/page) was phase-shifted by 6,144 rows, so all 49 `URL` pages straddled two morsels and were Zstd-decompressed twice (`77.2 MB` vs `38.6 MB`).
   - *Fix*: 8-slot lock-free thread-local `DecompressedPageCache` + $O(\log P)$ `OffsetIndex` binary search.
2. **Double Serial `[4B len | bytes]` Pointer-Chase + `#[inline(never)] BinaryView::make_view`**:
   - Full pages walked the 38.6 MB length chain twice (`6.98 ms`) and called `#[inline(never)] make_view` 1M times.
   - *Fix*: Single-pass fused `u128` inline view + NEON `simdutf8` (`6.98 ms -> 2.87 ms`, **2.43× faster**).
3. **Multi-Page binary view Fusion**:
   - Fused consecutive `PLAIN BYTE_ARRAY` pages into 1 flat `VarBinViewArray` (`execute_arrow` **4.2× faster**, `0.42 ms -> 0.10 ms`).
   - *Result*: 1T `clickbench_1m` dropped **`22.11 ms -> 11.29 ms` (`1.82×` faster)**, beating `parquet-rs` (`12.75 ms`) even single-threaded.

### Filtered & 0-I/O Aggregate Vortex 6/6 Sweep (`scandal-vortex` vs `vortex-v1` & `vortex-v2`, M5 Max, `#221`)

| Query & Store | `vortex-v1` | `vortex-v2` (`scan_file`) | **`scandal-vortex`** | Winner & Key Metrics |
| :--- | ---: | ---: | ---: | :--- |
| **`lineitem_flt` NVMe** *(6,742 rows)* | 0.41 ms (16.5M/s) | 0.32 ms (21.3M/s) | **0.22 ms (30.8M/s)** | **`scandal-vortex` (`1.45×` vs v2, `1.86×` vs v1, `96.3%` CPU)** |
| **`lineitem_flt` `s3_50ms`** *(6,742 rows)* | 107.60 ms (2 GETs, 2.69 MB) | 108.15 ms (2 GETs, 2.69 MB) | **106.48 ms (2 GETs, 1.89 MB)** | **`scandal-vortex` fastest + `1.43×` fewer S3 bytes** |
| **`clickbench_like` NVMe** *(50,000 rows)* | 2.44 ms (20.5M/s) | 2.09 ms (24.0M/s) | **1.37 ms (36.4M/s)** | **`scandal-vortex` (`1.53×` vs v2, `1.78×` vs v1, `95.7%` CPU)** |
| **`clickbench_like` `s3_50ms`** *(50,000 rows)* | 110.65 ms (2 GETs, 15.13 MB) | 110.73 ms (2 GETs, 15.13 MB) | **108.82 ms (3 GETs, 5.16 MB)** | **`scandal-vortex` fastest + `2.93×` fewer S3 bytes (`9.97 MB` saved)** |
| **`lineitem_agg` NVMe** *(600,000 rows, 0-I/O)* | 0.32 ms (1.86B/s) | 0.37 ms (1.64B/s) | **0.04 ms (13.40B/s)** | **`scandal-vortex` (`8.0×` vs v1, `9.25×` vs v2, 0 leaf I/O)** |
| **`lineitem_agg` `s3_50ms`** *(600,000 rows, 0-I/O)* | 107.22 ms (2 GETs, 2.69 MB) | 107.51 ms (2 GETs, 2.69 MB) | **52.87 ms (1 GET, 65,536 B)** | **`scandal-vortex` (`2.03×` faster, `41.1×` fewer S3 bytes, 0 data GETs)** |

**`VortexSession::empty()` & Pre-Canonical Dictionaries War Stories (`15.48 ms -> 1.37 ms` = `11.3×` win)**:
- Profiling `clickbench_like` pinpointed **`17.3 ms` out of `23.3 ms` (`74%` of scan CPU)** to calling `VortexSession::empty()` per morsel (`~125 µs` of session registry construction/drop × 138–390 calls across 16T). Caching a single shared `VortexSession` + a reusable execution context eliminated it completely.
- Slicing/filtering embedded `DictArray::codes()` *before* `SliceArray`/`FilterArray` wrapping and running `dict.values().take(canon_codes)` *before* canonicalizing ensures FSST only decompresses active surviving strings (`>2×` less FSST work).

### Final 12/12 `scandal-parquet` Head-to-Head & 10M-Row NVMe Scaling (`#226`, M5 Max)

| Query | Store | `parquet-rs` Wall (rows/s, GETs) | **`scandal-pq` Wall (rows/s, GETs)** | Speedup / S3 GET Win |
| :--- | :--- | ---: | ---: | :--- |
| `lineitem_sf01` *(600K)* | NVMe / S3 | 1.26 ms (477M/s) / 212.77 ms (6 GETs) | **0.95 ms (632M/s)** / **106.17 ms (2 GETs)** | **`1.33×` NVMe (`0.53 ms` @ 4T = `1.14B/s`) / `2.00×` S3 (`3×` fewer GETs)** |
| `lineitem_flt` *(6,742)* | NVMe / S3 | 2.72 ms (2.48M/s) / 323.70 ms (10 GETs) | **0.78 ms (8.62M/s)** / **106.86 ms (2 GETs)** | **`3.49×` NVMe (`0.24 ms` @ 16T) / `3.03×` S3 (`5×` fewer GETs)** |
| `clickbench_1m` *(1M)* | NVMe / S3 | 15.83 ms (63.2M/s) / 234.66 ms (5 GETs) | **2.13 ms (469M/s)** / **109.88 ms (3 GETs)** | **`7.43×` NVMe (`1.78 ms` = `562M/s` @ 16T) / `2.14×` S3** |
| **`clickbench_like`** *(50K)* | NVMe / S3 | 25.41 ms (1.97M/s) / 360.26 ms (**106 GETs**) | **3.09 ms (16.2M/s)** / **169.73 ms (3 GETs)** | **`8.22×` NVMe (`2.58 ms` @ 16T) / `2.12×` S3 (`35.3×` fewer GETs)** |
| `statpopgen_5k` *(5K)* | NVMe / S3 | 28.66 ms (174K/s) / 246.23 ms (4 GETs) | **6.33 ms (790K/s)** / **118.34 ms (2 GETs)** | **`4.53×` NVMe (`5.60 ms` @ 16T) / `2.08×` S3 (`2×` fewer GETs)** |
| `wide_1k` *(1K cols)* | NVMe / S3 | 0.83 ms (12.1M/s) / 212.29 ms (8 GETs) | **0.63 ms (16.0M/s)** / **107.58 ms (6 GETs)** | **`1.32×` NVMe (`0.56 ms` @ 16T) / `1.97×` S3** |

| Query (`parquet-rs` baseline) | 1T | 2T | 4T | 8T | **16T** | **1T -> 16T Scaling** | **16T vs `parquet-rs`** |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| **`cb10m_proj`** *(`parquet-rs`: `128.48 ms`)* | **109.31 ms** *(beats pq-rs `1.18×`)* | 56.12 ms (`1.95×`) | 29.53 ms (`3.70×`) | 17.59 ms (`6.22×`) | **10.62 ms (`941.6M rows/s`)** | **`10.29×` (`95.6%` CPU, `0.0%` front_w)** | **`12.10×` faster** |
| **`cb10m_like`** *(`parquet-rs`: `247.95 ms`)* | **169.71 ms** *(beats pq-rs `1.46×`)* | 87.38 ms (`1.94×`) | 46.50 ms (`3.65×`) | 27.52 ms (`6.17×`) | **16.65 ms (`30.0M out/s` / `601M scan/s`)** | **`10.19×` (`98.4%` CPU, `1.6%` io_w)** | **`14.89×` faster** |

**`cb10m_like` Root-Cause Breakdown (`644.68 ms -> 169.71 ms` @ 1T, `147.53 ms -> 16.65 ms` @ 16T)**:
- `uncompressed_size` morsel anchor + zero-copy NVMe `ObjectSpec` (coalescing disabled) eliminated straddling 72:1 Zstd `URL` pages across workers.
- Caching a shared `VortexSession` + a reusable execution context, streaming `(run_idx, prefix)` over `active_rows`, and gating `col_cache` retention cut `16T` `sum_cpu` by **`3.1×` (`730 ms -> 235 ms`)**.
- Two-tier TLS `PageBufferPool` (`<= 4 MiB`) + `FastPageDecompressor` + `CompactBuffers(false)` zero-copy Arrow export cut `execute_arrow` `9.88 ms -> 1.09 ms` and eliminated Darwin `vm_map_lock` TLB shootdowns.

### Rung-2 Real Loopback TCP/HTTP/1.1 Range Head-to-Head (`S8`: `25ms` TTFB + `5ms` Jitter + `reset_peer_every_n=7`, `#235`)

- **580 real HTTP/1.1 requests served, 82 mid-stream TCP resets injected (100% recovered, 0 hangs)**.
- **Coalescing Slashes Fault Blast Radius `10.7×–53×`**: `parquet-rs` suffered `64` retries across the 4 queries (`53` on `clickbench_like` alone due to `106` fragmented GETs), vs **`6` on `scandal-parquet` (`10.7×` smaller)** and **`4` on `scandal-vortex` (`16×` smaller)**!
- **`clickbench_like`**: `scandal-parquet` **`102.24 ms`** (`3` GETs, `1` retry) vs `parquet-rs` `376.97 ms` (`106` GETs, `53` retries) — **`3.69×` faster, `35.3×` fewer GETs, `53×` fewer retries**.
- **`lineitem_flt`**: `scandal-parquet` **`64.12 ms`** / `scandal-vortex` **`64.36 ms`** (`2` GETs, `1` retry) vs `parquet-rs` `256.37 ms` (`10` GETs, `5` retries) — **`4.00×` faster**.
- **`wide_1k`**: `scandal-vortex` **`31.43 ms`** (`1` GET, `0` retries) vs `vortex-v1` `156.97 ms` (`5.00×` faster) and `parquet-rs` `162.62 ms` (`5.17×` faster).

### Phase 2 `SortedProbe` Full Sorted-File E2E (`#239`, `0` False Positives / Negatives)

- **Direct Compressed Probing**: Probes `vortex.alp` (including `-0.0` patches), `vortex.fsst` (sparse $O(K \log N)$ scalar pivot + dense L1 `VarBinView` + an upper bound zone pruning), `vortex.runend` descending, `vortex.dict`, and `FoR`/`BitPacked` (`i64::MIN` endpoint clamp) directly via compressed probe without decompressing unmatched blocks.
- **0.1% Int64 (`FoR`/`BitPacked`, 16,384 rows, 16 zones)**: **`81.3%` zones skipped (13/16)**, **`4.25×` fewer GETs (8 vs 34)**, **`5.85×` fewer bytes (46.1 KB vs 269.8 KB)**.
- **0.1% Utf8 (`vortex.fsst` 65B URLs, 8,192 rows, 8 zones)**: **`75.0%` zones skipped (6/8)**, **`2.57×` fewer GETs (7 vs 18)**, **`4.17×` fewer bytes (193.0 KB vs 804.1 KB)**.
- **Float64 (`vortex.alp`, 8,192 rows, `±0.0` + patches)**: **`50.0%` zones skipped (4/8)**, **`1.64×` fewer GETs**, **`1.94×` fewer bytes**, matching all `-0.0` (patched) and `+0.0` (int `0`) rows.

### Phase 3 `Merge` (LSM Compaction / MoR) E2E (`#246`, Real Sorted Vortex Files)

- **Zero-Decode `PassthroughZone`**: `6/10` non-overlapping zones (`3,072` rows) emitted via `MergeProgress::PassthroughZone` with **0 key I/O and 0 payload I/O**.
- **`LastWriteWins` Late Payload Materialization**: Reads only `key_col` on overlapping windows and decodes payload columns strictly for winning `RowSet`s, skipping `100%` of payload GETs on superseded runs/chunks — **`2.75×` fewer GETs (`12` vs `33`)** and **`6.56×` fewer bytes (`111.6 KB` vs `731.9 KB`)**.
- **`KeepAll` & `Combine(SumNumeric / LatestNonNull)`**: **`1.83×` fewer GETs (`18` vs `33`)** and **`2.72×` fewer bytes (`269.0 KB` vs `731.9 KB`)**, with `NullsOrder::{First, Last}` `R10` soundness and descending UTF-8 `String` key support.

### Distributed `Splitter` (`Scan::splitter(plan, target_splits)`) E2E (`#250`, 6/6 Passing)

- **Skewed Mixed Vortex + Parquet Balancing**: Splits `600 / 2,400 / 1,500 / 3,500` (`5.8×` skew) into exact `2,000`-row splits bit-identical to unsplit `Scan`.
- **`R7` Delete-After-Prune & `ExpansionDepth::MinimalHierarchy`**: Pushes `Plan::Deleted` inward past `Plan::Lazy` and `Plan::Zoned` (`0` `fetch_deleted` calls on pruned files) and stops expanding `Plan::Lazy` once unfiltered segments balance (`0` child shard expansions).

### 100.0% Zero-Arrow Native Dremel `ShreddedPack` & 14/14 Undefeated `scandal-parquet` Sweep (`#254`)

- **Zero Arrow Anywhere in `crates/scandal-parquet`**: Replaced `ParquetPushDecoder` in nested Dremel/Variant paths (`List`, `FixedSizeList`, arbitrary-depth `Struct` incl. 16+ levels, `ParquetVariant` via `vortex_parquet_variant`) with native RLE-direct `rep_levels -> offsets`, $O(\text{runs})$ `def_levels`, branchless 1/2-bit register-LUT gather into pooled aligned words, and `misses=1 / hits=49` `ColumnCache` Dremel sharing (`S4`).
- **`statpopgen_5k` (5K × 4,000 `List<i32>` = 20M elements)**: **`30.58 ms` (`parquet-rs`) -> `3.90 ms` @ 1T (`7.84×` faster even at 1T!) -> `0.81 ms` @ 8T (`24.7B elems/s`, `37.8×` faster than `parquet-rs`)**.
- **0-I/O `lineitem_agg` (`COUNT(*)`, `MIN`, `MAX`)**: **`0.04 ms` NVMe (`13.4B rows/s`, `45.8×` faster than `parquet-rs`)** and **`52.34 ms` S3 (`1` GET, `4.07×` faster than `parquet-rs`)** — **14/14 undefeated Head-to-Head wins**.

### PostgreSQL sparse row positions & Property-Driven Host Fns (`#264`–`#266`)

- **PostgreSQL sparse row positions (prototype)**: `stride = 225` sparse TIDs, `Plan::Deleted` skipping `LP_REDIRECT`/`LP_DEAD`, BRIN lower and upper bounds pruning (`0` page reads on dead pages), `R8` rejecting a count of 450 even when `all_visible == true`, and lazy post-filter 18-byte TOAST reference detoasting (1 detoast call).
- **Property-Driven Host Fns (`crates/scandal/tests/custom_host_fns.rs`)**: Vortex scalar and aggregate function contracts enable `DuckDbCheckedDiv` (fallible -> rejected from dictionary pushdown), `ClickHouseAsciiLowerEq` (`0` `codes` GETs on `all_false` via dictionary values before codes), and `DuckDbTotalOrderMax` (`0` leaf GETs when `nan_count == Some(0)`, per-zone fallback when `nan_count == None`).

### Parquet `SortedProbe` E2E — 0 Edits to the sorted probe driver (`#270`)

- Plugged Parquet key spans and `LeafNode::probe_sorted` directly into `SortedProbe` with **0 edits to the sorted probe driver** (`4/4` E2E in `crates/scandal-parquet/src/tests/parquet_sorted_probe_e2e.rs`, `0` FP/FN):
  - `Int64` (`PLAIN_V1`, 0.1%): **`4.71×` fewer GETs (`7/33`), `5.62×` fewer bytes (`27.4 KB / 153.9 KB`)**.
  - `Utf8 >80B` (`PLAIN_V1`, 0.1%): **`5.50×` fewer GETs (`6/33`), `6.04×` fewer bytes (`26.6 KB / 160.6 KB`)**.
  - `Float64 (±0.0 + NULLs)` & `RLE_DICTIONARY` & `DELTA_V2` & `Descending` & multi-run `KeyOrdered`: `1.62×`–`4.71×` fewer GETs, `0` redundant dictionary GETs.

### Tier-2 Extreme-Scale Validation (`#274`: `wide_10k`, `polarsignals_nested`, `lineitem_sf1`)

- **`wide_10k` (`10,000` cols × `10,000` rows, $K=5$, `S2`)**: Zero FlatBuffers `max_tables`/`max_depth` errors. `scandal-pq`: **`3.80 ms`** NVMe (**`1.37×`** vs `parquet-rs` `5.22 ms`), **`165.76 ms`** S3 (**`1.33×`**). `scandal-vortex`: **`5.02 ms`** NVMe (**`1.16×`** vs `vortex-v1`), **`117.70 ms`** S3 (`1.41×` fewer bytes) — `< 0.3 ms` in `scandal` vs `~4.2 ms` (`84%`) in upstream `vortex-file` `FileStatistics::from_parts`.
- **`polarsignals_nested` (`25,000` rows, `List<Struct<id: i32, samples: List<i64>>>`, `S4`)**: `scandal-pq` (zero-Arrow Dremel decoding): **`1.11 ms`** @ 16T NVMe (**`4.18×`** vs `parquet-rs` `4.64 ms`), **`109.94 ms`** S3 (`2` GETs vs `18` = **`3.93×` faster & `9×` fewer GETs**).
- **`lineitem_sf1` (`6,000,000` rows, Zstd-3)**:
  - `sf1_proj`: `scandal-vortex` **`1.09 ms`** (**`5.49B rows/s`** @ 16T, `1.98×–2.56×` vs `v1`/`v2`), `scandal-pq` **`4.07 ms`** NVMe (`2.32×`) / **`112.28 ms`** S3 (`2` GETs vs `33` = **`6.38×` faster & `16.5×` fewer GETs**).
  - `sf1_flt`: `scandal-pq` **`0.49 ms`** NVMe (**`42.4×`** vs `parquet-rs` `20.78 ms`) / **`107.99 ms`** S3 (`2` GETs vs `43` = **`7.83×` faster & `21.5×` fewer GETs**).
  - `sf1_agg` (0-I/O): `scandal-pq` **`0.04 ms`** NVMe (**`141.5B rows/s`**, **`128.8×`** vs `parquet-rs`) / **`53.19 ms`** S3 (`1` GET, **`13.2×`** vs `parquet-rs`); `scandal-vortex` **`0.10 ms`** NVMe (**`61.7B rows/s`**, `19.9×–32.4×`) / **`53.19 ms`** S3 (`1` GET, **`358×` fewer bytes**).

### Wave 4 Headline Wins & War Stories (`#296`, `#300`, `#301`)

- **NVMe `0.0% io_w%` (`100% cpu%`) & `wide_10k` S3 (`7 -> 6` GETs)**:
  - `lineitem_sf01` (`0.56 ms` 8T, `3.66×`), `lineitem_flt` (`0.23 ms`, `10.48×`), `statpopgen_5k` (`0.82 ms` 8T, `34.4×`), `cb10m_proj` (`10.50 ms` = **`953M rows/s`**, `12.14×`), and `wide_10k` S3 (`165.76 ms` / 7 GETs -> **`113.31 ms` / 6 GETs**, `1.95×` via 4 MiB adaptive footer tail) + sound POSIX `pread` into `spare_capacity_mut()`.
- **`S5` Filtered 1536-d Vector Hydration (`~614 MB` raw)**:
  - Zero-Dremel fixed-size list decoding hits **`0.94 ms` NVMe (`5.24×`)** and **`266.78 ms` S3 (`4.57×`)**.
- **`S1` Shredded Parquet Variant (`36` schemas / `38` leaves)**:
  - **`5.87×` faster & `196.5×` fewer S3 GETs (`2` vs `393` GETs!)** on full projection, **`3.70×` & `54×` fewer GETs (`8` vs `432`)** on filtered Variant.
- **Phase 2 Drivers (`drivers_bench.rs`, 6M-row `lineitem_sf1`)**:
  - **`SortedProbe`**: Vortex **`19.0×` 8T NVMe (`39.4×` 1T) & `65.0×` fewer S3 bytes (`99.2%` zones skipped)**; Parquet **`8.12×` 8T NVMe / `2.75×` S3 & `15.1×` fewer bytes (`99.2%` pages skipped)**; sparse point-probe drivers benefit from a `64 KiB` coalesce gap vs full-scan `1 MiB` gap to avoid bridging dead zones.
  - **`Merge` (8-run LSM compaction)**: **`68.0%` (`87/128`) 0-decode `PassthroughZone`s**, `LastWriteWins` **`3.02×` NVMe / `2.16×` S3 & `14.4×` fewer bytes (`3.09 MB` vs `44.03 MB`)**.
  - **Iceberg v3 Puffin DV (`S6`/`R7`)**: `+0.03 ms` (`1.02×`) overhead at `1%` deletes across 6M rows, and **`0` delete GETs on all `9` pruned S3 files (`R7`)**.
- **Differential Oracle Payoff (`crates/scandal-parquet/src/tests/prop_parquet_dremel.rs`)**:
  - 49-case randomized flat + nested Dremel differential suite vs `parquet-rs` immediately caught and fixed a real nullable `List<Int64?>` partial-page `ShreddedPack` bug (`#279`/`#281`), plus `S0`–`S9` 10/10 verified + Loom `3/3` green.

### Wave 5 Wins (`#305`, `#309`, `#314`, `#323`)

- **`O(runs)` `RowSet::Roaring` Iceberg Puffin DV (`crates/scandal/src/kernel/row_set/`)**:
  - `50%` deletes (`3M` rows): **`9.66 ms -> 0.98 ms` (`9.86×` faster — faster than `0%` undeleted scan at `1.18 ms`)**.
  - `99%` deletes (`5.94M` rows): **`6.25 ms -> 0.37 ms` (`16.9×` faster)**.
- **Vectorized LSM `Merge` (`crates/scandal/src/merge/`)**:
  - Zero-copy `VarBinViewArray::new_handle` shared-buffer-table + 4B `u32` L2-resident `MergeRecipe` + `SliceMerger` runner-up draining: single-core `scandal_lww` **`3.26 ms` (`5.33×` faster than 20-thread `naive_kmerge_lww`, `14.3×` fewer bytes)**, `scandal_combine_sum` **`11.47 ms` (`1.65×`)**, `scandal_keepall` **`14.50 ms` (`1.31×` faster than 20T naive on NVMe, `2.04×` on S3)**.
- **100% Arrow-Schema Completeness in Zero-Arrow Parquet**:
  - Native `Map<K, V>` Dremel (`MapArray` + `ListViewArray`) + zero-copy offset-backed `FixedSizeBinary(N)` across V1/V2 + all encodings (`PLAIN`, `RLE_DICTIONARY`, `BYTE_STREAM_SPLIT`, `DELTA_BYTE_ARRAY`), verified bit-exact vs `parquet-rs` across 49 flat + nested cases (`0.22s`–`0.24s`), and `RUSTDOCFLAGS="-D warnings" cargo doc` clean across the workspace.

## Wave 6: Real DataFusion 56 SQL (`SF=1.0` TPC-H & ClickBench) & `SharedIoPump` Contention Study

- **12/12 Cloud S3 (`s3_50ms`) Clean Sweep (`crates/scandal-datafusion`)**: Both `scandal-df-vx` and `scandal-df-pq` beat both DataFusion 56's steelmanned `ParquetExec` (`df-parquet`) and upstream `vortex-datafusion` on every single query across 8-table TPC-H (`SF=1.0`, 6M `lineitem` / 1.5M `orders`) and ClickBench (`1M` `hits`, `16` partitions):
  - `Q1` (6M scan+agg): **`3.99×`** vs `df-parquet`, **`3.39×`** vs `vortex-datafusion` (`6` vs `466` GETs on PQ `9` GETs)
  - `Q3` (3-way join+topK): **`3.89×`** vs `df-parquet`, **`2.46×`** vs `vortex-datafusion` (`376` VX zones dynamically pruned)
  - `Q5` (6-way join): **`5.59×`** vs `df-parquet`, **`4.30×`** vs `vortex-datafusion` (`620` VX / `86` PQ zones dynamically pruned)
  - `Q6` (selective scan): **`11.71×`** vs `df-parquet` (**`405 -> 1` GET**), **`6.94×`** vs `vortex-datafusion`
  - `Q9` (6-way + `LIKE`): **`3.32×`** vs `df-parquet` (**`4,103 -> 12` GETs** = `342×` fewer GETs), **`2.11×`** vs `vortex-datafusion`
  - `Q12` (2-way + `IN`/`CASE`): **`8.30×`** vs `df-parquet`, **`5.09×`** vs `vortex-datafusion`
  - `Q18` (1.5M-agg + semi-join): **`7.12×`** vs `df-parquet`, **`5.49×`** vs `vortex-datafusion`
  - `CB-Q0` (`COUNT(*)`): **`509×`** vs `vortex-datafusion`, **`217×`** vs `df-parquet` (`0` I/O exact stats)
  - `CB-Q1` (`5.87×`), `CB-Q23` (**`151 -> 1` GET**), `CB-Q29` (`5.55×`)
- **Local NVMe (`16` Partitions)**: `scandal-df-vx` beats `df-parquet` on `12/12` and beats upstream `vortex-datafusion` on `Q1` (`16.40 ms` `#1`), `Q3` (`1.84×`), `Q5` (`1.91×`), `Q12` (`5.95 ms` `#1`), `CB-Q0` (`2.0×`), `CB-Q1` (`2.21×`), `CB-Q23` (`1.40×`); `scandal-df-pq` beats `df-parquet` on `10/12`.
- **Shared runtime vs dedicated thread (`SharedIoPump`) Host CPU-Contention Finding**: On NVMe, a dedicated thread (`scandal-io-pump`) beats the shared runtime by **`1.08×–1.23×`** (`Q1` `1.22×`, `CB-Q23` `1.23×`, `Q9` PQ `1.09×`, `Q5` PQ `1.08×`, and `1.34×–3.20×` under external CPU oversubscription) when all 16 Tokio threads saturate joins/shuffles. On Cloud S3, `ReadHint::Announce` helped collapse `258–4,103` GETs into `1–18` waves so the shared runtime needed only `1–18` wakeups (`2–32 µs` mean wake lag), eliminating S3 I/O starvation completely.
- **War Story & Interactive Explainer**: `scandal`'s `R6` `nan_count` pruning guard avoided a real `-NaN` RowGroup pruning bug in DataFusion 56's own `ParquetExec`, and real 6-way SQL joins (`Q3`/`Q5`) uncovered and hardened 3 subtle multi-stage dynamic-filter / compacted-window interactions. All architecture diagrams and verified M5 Max charts are also available in the standalone Interactive Visual Architecture Explainer (`docs/explainer/index.html`, zero external CDN deps, light/dark mode, 5 live interactive simulators).

## Wave 7: 17-Query SQL Sweep, `10M`-Row ClickBench, `RandomProbe` + `S3FifoCache`, and Crate-Split Readiness

- **17/17 Cloud S3 (`s3_50ms`) Clean Sweep (`SF=1.0` 12 TPC-H + 5 ClickBench) & 5/5 `10M`-Row ClickBench S3 Sweep**:
  - `Q4` (`EXISTS` correlated semi-join): **`5.06×`** vs `df-parquet`, **`4.55×`** vs `vortex-datafusion`, `703` dynamically pruned zones, NVMe `#1` at `3.58 ms`.
  - `Q7` (6-table nation-pair `OR`): **`4.01×`** S3, **`991 -> 8` GETs**.
  - `Q9` (`HashTableLookupExpr` runtime Bloom filter pushdown): cut Parquet NVMe from `46.5 -> 34.99 ms` (beating `df-parquet`), S3 **`4,103 -> 13` GETs**.
  - `Q10` (4-way + 7-col `GROUP BY ... LIMIT 20`): NVMe `#1` at `10.40 ms` (**`1.65×`** vs `vortex-datafusion`, **`2.41×`** vs `df-parquet`).
  - `Q14` (`CASE WHEN p_type LIKE 'PROMO%'`): **`12.13×`** S3 (**`187 -> 2` GETs**), **`2.22×`** PQ NVMe.
  - `Q18` (1.5M-agg + semi-join): NVMe `#1` at `41.09 ms`, S3 **`7.96×`** / **`6.25×`**.
  - `Q19` (3-branch nested `OR`/`IN`): **`3,861 -> 10` GETs** (**`386×` fewer GETs**).
  - **`10M`-Row ClickBench**: `CB-Q1` **`58.8×`** S3 / **`1.78×`** NVMe, `CB-Q29` **`16.07×`** S3 / `#1` NVMe `16.92 ms`, and the dedicated I/O thread achieved **`1.19×–1.23×`** NVMe wins on CPU-saturated `CB-Q20`/`CB-Q23`.
- **Unified 3-Pattern Storage Taxonomy (`Scan` / `SortedProbe` and `RandomProbe` / `Merge`)**:
  - Added **`RandomProbe`** for unsorted streaming Iceberg `_row_id` & composite keys with zero read-ahead (`CoalesceConfig::point_probe()`).
  - **`S3FifoCache`**: protects `CacheTier::Pinned(Footer | ZoneMap | Bloom | DictValues)` from scan pollution under Zipf(1.1), achieving `>= 90%` warm cache hit rate with `0` physical GETs.
  - **Bounded-load routing**: Jump Consistent Hash + bounded-load spillover as the way to keep related lookups on the same node.
- **Modularity & Crate-Split Readiness**: slim `--no-default-features` `Scan`-only `scandal` core (`48/48` tests), optional `merge` and `probe` Cargo features, and zero `pub(crate)` backdoors across all 36 files (`25,250` LOC) of all 5 formats. The split produced the Vortex, Parquet and Iceberg crates and the synthetic stripe fixture.

## Wave 8: Clean Acyclic 8-Crate Workspace Split & Unified Scan, Probe, and Merge Taxonomy

- **Constructive Engineering Economics ($M \times N$ Problem)**: Getting I/O scheduling and coalescing, memory-bounded prefetch, predicate and dictionary pushdown, dynamic join filters, nested/unnest decoding, and work-stealing truly right takes huge engineering effort — repeating that work $M \times N$ times across every engine and format isn't worth doing.
- **4 Workspace Adapters & Hosts**: `scandal-vortex`, `scandal-parquet`, `scandal-iceberg`, and the synthetic stripe fixture sit cleanly above the slim sans-IO `scandal` core, serving hosts such as `scandal-datafusion`, DuckDB, and Postgres host extensions (e.g., `pg_mooncake`-style Vortex segments stored inside Postgres block storage/SMGR as a future direction; the PostgreSQL prototype demonstrated sparse row positions).
- **Clean 8-Crate Workspace Split**:
  - `scandal` (slim sans-IO core, `cargo check -p scandal --no-default-features` in `0.94s` with zero format or Arrow dependencies).
  - `scandal-datafusion` depended strictly on `scandal[no-default, arrow]` + `scandal-vortex[no-default]` + `scandal-parquet[no-default]` (compiling zero `probe`, `merge`, Iceberg, or fixture code).
  - Unified **`Scan` / `SortedProbe` for semi-joins and anti-joins or `RandomProbe` for point lookups / `Merge`** taxonomy.

## Wave 10: Full 22/22 TPC-H Double Clean Sweep, `probe_bench.rs`, and Multi-Format `scandal-datafusion`

- **Full 22/22 TPC-H `SF=1.0` Double Clean Sweep on Cloud S3 (`s3_50ms`, fair `object_store::coalesce_ranges`)**: Both `scandal-df-vx` (`6.73 s`, `211` GETs, `444.7 MiB`) and `scandal-df-pq` (`11.15 s`, `234–241` GETs, `1,115 MiB`, `3.34×` / `8.57×` fewer GETs) beat both steelmanned `df-parquet` (`37.27 s`, `2,005` GETs, `2,174 MiB` = **`9.50×` fewer GETs**) and upstream `vortex-datafusion` (`23.96 s`, `511` GETs, `2,260 MiB` = **`5.08×` fewer MiB**) on **every single one of all 22 official TPC-H queries** (`5.54×` vs `df-parquet`, `3.56×` vs `vortex-datafusion`), and `scandal-df-vx(dedic)` (`1,547.97 ms` sum / `37.15 ms` geomean vs `vortex-datafusion` `1,924.66 ms` / `46.17 ms`, `1.243×` faster on BOTH sum & geomean) + `scandal-df-pq(dedic)` (`2,713.11 ms` / `76.92 ms` vs `df-parquet` `3,373.64 ms` / `107.24 ms`, `1.243×` sum / `1.394×` geomean) win **22/22 `SF=10.0` (`86.6M` rows) NVMe** as well.
- **7-Query Simultaneous `ScanRuntime` & Native `S3FifoCache` (`FairSpillPool`)**: Cold `rt-shared` `1.63×` vs isolated PQ (`-38.1%` S3 MiB) & `1.16×` vs isolated VX (`-36.5%` GETs), `3.0×` lower NVMe OS RSS delta (`127.8` vs `384.6 MiB`); native `64+8 MiB` `S3FifoCache` inside `ScanRuntime` (`with_block_cache`, accounted under `FairSpillPool`, `0 B` leak) hits **`88.39 ms`** on Vortex (`84.4×` vs `vortex-datafusion`, `91.6×` vs `df-parquet`, `100%` hit rate, `0` GETs) and **`383.66 ms`** on Parquet (`21.1×` vs `df-parquet`, `84.8%` hit rate, `31` GETs).
- **Pure-Rust `.duckdb` v1.5.2 Format + 5-Way DuckDB Host**: `scandal-vx` (`18.04 ms`), `scandal-db` (`21.97 ms`, `1.55×`), and `scandal-pq` (`26.03 ms`, `1.31×`) all clean-sweep native `duckdb-pq` (`34.09 ms`, `5/5`); on Cloud S3 `50 ms` RTT, `.duckdb` achieves 1-RTT pipelined open (`53.3 ms`, `2` GETs), `0` data GETs on `COUNT(*)/MIN/MAX`, `48/49` RGs pruned (`-99.4%` I/O) on selective range, `38/49` RGs pruned (`-90.2%`) on `Q6`, `87.1 MiB/s` goodput on `Q1`, and `SortedProbe` `ZoneGallop` skipping `12/13` (`92.3%`) disjoint RowGroups on both `Include` & `Exclude` (`<= 3` GETs) + `0` GETs on `S3FifoCache` `Pinned` metadata & hot RowGroups.
- **`NestedFieldProjectionRule` + Opt-In DataFusion Rules (5/5 NVMe Clean Sweep)**: `Q5_NestedProj` (`SELECT user['address']['zip']` `0`-byte sibling overlap) `6.54×` PQ / `2.76×` VX NVMe & `27.8×` less S3 MiB; `TopKZoneOrderRule` `12.62×` VX NVMe / `6.32×` PQ S3; `AggregatePushdownRule` `4.50×` PQ / `3.30×` VX NVMe & `66×` less S3 MiB; `Q3_SortedSemi` `9.87×` PQ (`1.19 ms`) & `8.34×` VX (`0.88 ms`); `Q4_SortedAnti` `5.52×` PQ (`8.25 ms`, `1.41×` vs default) & `3.19×` VX (`1.59 ms`, `2.40×` vs default).
- **`SF=10.0` (`86.6M` rows) Cloud S3 22/22 Sweep**: `scandal-df-vx(dedic)` `36.52 s` sum / `984.99 ms` sub-second geomean (`19/22` wins over `vortex-datafusion` `38.97 s` / `1,111.21 ms` = `1.13×` geomean, `1.54×` fewer GETs `1,665` vs `2,562`, `-285 MiB` `3,651.44` vs `3,936.39 MiB`; `22/22` sweep over `df-parquet` `125.97 s` / `4,572.54 ms` = `4.64×` geomean / `10.95×` fewer GETs); `scandal-df-pq(shared)` `59.95 s` / `1,451.82 ms` (`20/22` wins over `df-parquet`, `3.15×` geomean / `3.37×` fewer GETs, `Q18` cut `5.93×` from `1,641 -> 276.5 MiB`).
- **6M-Row `RandomProbe` + `S3FifoCache` + `SortedProbe` with `MatchMode::Exclude` (`probe_bench.rs`)**:
  - `99.7%` warm hit rate on Vortex (`0.78 ms` p50 on `s3_50ms` = **`69.0×` faster** than uncached despite `8.4 MiB > 6 MiB` scan bursts) and `98.6%` on Parquet (`19.6×` faster).
  - A separate historical 16-node routing experiment with a `1.25×` load limit kept peak load at `1.25×` under `18%` hot-key skew (vs `3.64×` strict JumpHash) with `92.7%` warm hit rate & `3.75×` fewer S3 GETs vs Round-Robin.
  - `SortedProbe` with `MatchMode::Exclude` skipping `99.2%` of key blocks (`0` disjoint-zone key I/O).
- **Multi-Format `scandal-datafusion`**: Real DataFusion 56 SQL over Iceberg v3 Puffin DVs (`0` delete GETs on pruned files, exact post-delete `COUNT(*)`) + 1-RTT synthetic stripe reads + 4-source heterogeneous tables (`Vortex + Parquet + Iceberg + synthetic stripe`) through ONE `ScandalExec`.

## Wave 11: 22/22 TPC-H NVMe Victory, Zero-Memset POSIX `pread`, and `107.1×` Warm S3 `RandomProbe`

- **22/22 TPC-H `SF=1.0` NVMe Victory**:
  - `scandal-df-vx(dedic)`: **`323.63 ms` total / `11.72 ms` geomean** beats upstream `vortex-datafusion` (`331.87 ms` / `12.05 ms`, `12/22` wins).
  - `scandal-df-pq(dedic)`: **`482.36 ms` total / `17.96 ms` geomean** beats steelmanned `df-parquet` (`545.86 ms` / `21.20 ms`, **`1.13×` sum / `1.18×` geomean, `17/22` wins**).
  - **War Story**: Missing `[min, max]` column bounds + compressed byte sizes caused DataFusion's `JoinSelection` to invert build/probe sides & collapse `Q7`/`Q8`/`Q9`/`Q21` into single-threaded `CollectLeft` (`491.9 MB` on `Q21`); fixing `build_schema_statistics` flipped a `+54.8 ms` deficit into a `-8.92 ms` lead (`Q21` `50.6 -> 18.46 ms`, `Q7` `29.4 -> 10.90 ms`, `Q8` `23.6 -> 11.43 ms`, `Q9` `30.5 -> 17.74 ms`, and S3 `Q7` `7.86×`, `Q8` `5.64×`, `Q9` `4.59×`, `Q21` `5.78×`).
- **Zero-Memset POSIX `pread` + `S3FifoCache` Shard-Batching**: `RandomProbe` cached NVMe now beats uncached on both Vortex (`11.61 -> 8.37 ms`) and Parquet (`50.78 -> 48.04 ms`), and Vortex `s3_50ms` warm p50 hits **`0.50 ms` (`107.1×` faster than uncached)**.

## Wave 12–13A: `SF=10` Tight-Budget & Peak RSS, Zero-Recompression `VortexPassthroughWriter`, `scandal-duckdb`, and Core Combinators

- **`SF=10` (`60M` rows, `86.6M` total) Tight-Budget & OS Peak RSS (`sf10_memory_bench.rs`)**:
  - Direct `Q6-filter` Parquet **`1.10B rows/s`** (`15.0 GiB/s`, `135 MiB` total OS RSS) and `Q1-full` Vortex `73.29 ms` (`10.7 GiB/s`), capping `SegmentBudget` at exact `64.00 / 127.99 MiB` (`0` deadlocks, `0 B` leaked).
  - DataFusion `SF=10` (`60/60` exact parity): `scandal-vx(64M)` `#1` on `Q1` (`189.15 ms` @ `FairSpillPool` with **`+0.1 MiB` RSS delta** vs `+485.7 MiB` on `vortex-datafusion`), `Q3` (`30.36 ms`, `3,764` dyn zones), `Q5` (`52.7 ms`, `1.79×`/`5.10×`, `6,202` dyn zones), `Q18` (`922.3 ms`).
- **Zero-Recompression `VortexPassthroughWriter` + `lsm_compaction_bench.rs`**:
  - `6/6` sweep on 4-way Vortex LSM compaction (`524K` rows, `FoR+BitPacked`/`ALP`/`FSST`): up to **`3.21×`** (`484.2 MiB/s`) on `KeepAll` and **`4.08×`** (`17.35 ms` vs `70.72 ms`, `746.3 MiB/s`) on `LastWriteWins` at `80%` disjoint (`10.39 MiB` spliced verbatim, `< 0.1%` size delta, L1→L2 multi-level zero-decode compaction verified, 100% bit-exact parity via upstream `vortex-file`).
- **Standalone `crates/scandal-duckdb`**: Multi-threaded DuckDB `v1.5.2` `VTab` (`scandal_parquet`, `scandal_vortex`, projection + `filter := '...'` pushdown); real 7-col TPC-H `Q1` (`scandal-vx` **`19.34 ms`** beats native `duckdb-pq` `20.69 ms`) and `Wide 2-col proj` (`scandal-vx` **`2.88 ms`** beats `duckdb-pq` `3.14 ms`).
- **Zero-Variant Core Combinators (`scandal::plan::combinators`)**: `ConstantLeaf` + `ConstantEvidenceSource` (`0`-I/O Hive pruning & filter elision from proven predicates), `RowIdLeaf`, `CastLeaf`, `RemapFieldSource` (`O(K)` batched).

## Wave 12B: DataFusion 56 `PhysicalOptimizerRule`s & Lazy Small-File Open (`crates/scandal-datafusion`)

- **`AggregatePushdownRule` + `ScandalAggExec`**: Folds `COUNT(*)`, `COUNT(col)`, `MIN`, `MAX`, and `SUM` (with optional static `WHERE` filter) directly over `AccumulatorSet` (`0`-leaf-I/O exact counts and scalar partials on satisfied zones, falling back to leaf scan only on uncertain boundary zones).
- **`TopKZoneOrderRule`**: Reorders zones/RowGroups by `min` (ASC) or `max` (DESC) on the primary sort key so the DataFusion `TopK` dynamic filter tightens on the first morsels and prunes `95%`+ of remaining zones.
- **`SortedProbeJoinRule` + `ScandalSortedProbeExec`**: Rewrites `LeftSemi` / `LeftAnti` joins against declared-sorted `ScandalExec` onto `SortedProbe` (`MatchMode::{Include, Exclude}`).
- **`try_from_lazy_files` + `register_scandal_rules`**: Opens 1,000+ small files via `Plan::Lazy` with `0` eager footer GETs at registration time, expanding footers lazily with bounded concurrency inside `ScandalExec`.

## Vortex v3 Alignment Complete (Slices 1–5)

- **Open Vortex v3 core**. The integration used `FieldPath` and `FieldMask` with dense `SlotId` values, `BoundExpression` and `ScalarFn` through DataFusion’s `DefaultExpressionConverter`, and `Emit::{Project, Aggregate}` with `AggregateFnRef` and `AccumulatorRef`. `Plan::Zoned` binds a `ZoneSource` to physical zones. `Plan::Indexed` adds a `SecondaryIndex`. The core evaluates evidence with `EvidenceEvaluator` and accounts for host and device allocations through `SegmentBudget`, with optional `vortex-io` adapters.
- **Evidence ROI Gate & 3 Audit Soundness Fixes**: `evidence_roi_bench.rs` verified `EvidenceEvaluator` ROI; fixed all 3 audit soundness issues including `float_signed_zero_nan_inf_null_bit_exact_differential_parity` (94 SQL queries bit-for-bit across Vortex, plain Parquet, and dict + Bloom Parquet).
- **Post-Slice-4 22/22 TPC-H `SF=1.0` NVMe (`16` partitions, `#554`/`#555`)**: `scandal-df-vx(dedic)` **`11.64 ms` geomean** (`331.97 ms` sum, `297.26 vs 307.76 ms` ex-`Q19` vs `vortex-datafusion`); `scandal-df-pq(dedic)` **`18.18 ms` geomean** (`508.17 vs 524.11 ms` `df-parquet`, `13/22` wins).

## Waves 15–19: Full 22/22 `SF=10` NVMe & S3 Victory, Native `ScanRuntime` `S3FifoCache`, `.duckdb` v1.5.2 (`Scan`, `SortedProbe`, `RandomProbe`, and `Merge`), and 5-source SQL

- **Full 22/22 `SF=10.0` (`86.6M` rows) NVMe & Cloud S3 (`s3_50ms`) Victory**:
  - **22/22 NVMe**: `scandal-df-vx(dedic)` beats `vortex-datafusion` on both sum (`1,547.97 vs 1,924.66 ms`) and geomean (`37.15 vs 46.17 ms` = **`1.243×`**); `scandal-df-pq(dedic)` beats `df-parquet` (`2,713.11 vs 3,373.64 ms` sum, `76.92 vs 107.24 ms` geomean = **`1.394×`**).
  - **22/22 Cloud S3 (`s3_50ms`)**: `scandal-df-vx(dedic)` achieves **`36.52 s` sum / `984.99 ms` sub-second geomean** (`shared`: `36.66 s` / `988.34 ms`), winning **`19/22` vs `vortex-datafusion`** (`38.97 s` / `1,111.21 ms` = **`1.13×` geomean / `1.07×` sum**, **`1.54×` fewer GETs** `1,665` vs `2,562`, **`-285 MiB`** `3,651.44` vs `3,936.39 MiB`, `41,843` dynamic zones pruned) and **`22/22` vs `df-parquet`** (`125.97 s` / `4,572.54 ms` / `18,231` GETs / `4,502.76 MiB` = **`4.64×` geomean / `3.45×` sum / `10.95×` fewer GETs**); `scandal-df-pq(shared)` achieves **`59.95 s` sum / `1,451.82 ms` geomean** (`20/22` wins vs `df-parquet` = **`3.15×` geomean / `2.10×` sum / `3.37×` fewer GETs** `5,416` vs `18,231`, `38,375` dynamic zones pruned), with `CoalesceConfig::object_store()` (`unconditional_gap_bytes = 128 KiB`, `span <= 2 * useful_bytes`) cutting `Q18` Parquet S3 **`5.93×`** (`1,641 -> 276.5 MiB`).
- **5/5 Opt-In DataFusion Rules NVMe Sweep**: Parallel multi-partition `ScandalSortedProbeExec` + lazy decoding of 1 chunk of matches per `step()` cut `Q4_SortedAnti` **`5.52×`** on Parquet (`45.56 -> 8.25 ms`, `1.41×` vs default) and **`3.19×`** on Vortex (`5.07 -> 1.59 ms`, `2.40×` vs default), alongside `NestedFieldProjectionRule` (`0`-byte sibling leaf I/O, `27.8×` less S3 MiB).
- **Native `S3FifoCache` in `ScanRuntime` (`FairSpillPool`)**: `RuntimeIoRouter` served S3/async reads directly through a block-aligned `S3FifoCache` accounted under `HostMemoryAccountant` (`SegmentBudget` pressure evicted cache blocks, `0 B` leaked on teardown); 7-query concurrent `s3_50ms` wave reaches **`88.39 ms`** on Vortex (**`84.4×`** vs `vortex-datafusion`, **`91.6×`** vs `df-parquet`, **`100%`** hit rate, **`0`** GETs) and **`383.66 ms`** on Parquet (**`21.1×`** vs `df-parquet`, `84.8%` hit rate, `31` GETs).
- **8-Crate Workspace `.duckdb` v1.5.2 (`Scan`, `SortedProbe`, `RandomProbe`, and `Merge`), 5-source SQL, and Crate Dependency Discipline**:
  - Pure-Rust `#![forbid(unsafe_code)]` `scandal-duckdb-format` now implements all 3 storage patterns: `Scan`, `SortedProbe`, `RandomProbe`, and `Merge` (`DuckDbMergeExt` / `DuckDbDatabase::open_merge_runs` across `KeepAll`, `LastWriteWins`, and `Combine`, verified on 3-way `.duckdb` compaction emitting `3/6` disjoint RowGroups / `248,760` rows via `0`-decode `PassthroughZone` and 4-way heterogeneous `.duckdb` + `.vortex` compaction through one `Merge<i64>`).
  - Optional `duckdb` feature on `scandal-datafusion` enabled ONE mixed `ScandalExec` to scan **`Vortex + Parquet + Iceberg(Puffin DV) + synthetic stripe + DuckDB(.duckdb)`** simultaneously in one SQL query with 100% parity (alongside 5-way DuckDB host `5/5` sweep, `53.3 ms` 1-RTT S3 open, `92.3%` `SortedProbe` RG skip, and `0`-GET `Pinned` metadata).
  - Dependency & safety hygiene: `scandal`, `scandal-vortex`, `scandal-iceberg`, the synthetic stripe fixture, and `scandal-duckdb-format` have **zero Arrow or C/C++ dependencies**, while `scandal-parquet` decodes pages directly into Vortex buffers/arrays (`VarBinView`, zero Arrow arrays on the page-decode hot path) and uses `parquet` / `arrow-schema` strictly for footer metadata and Dremel schema interop; 100% of non-test `unsafe` blocks across the workspace carry explicit `// SAFETY:` invariants.
