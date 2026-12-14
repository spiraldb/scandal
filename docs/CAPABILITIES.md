# ScanDAL Capabilities & Technical Reference

Technical guide to every execution, I/O, pruning, pushdown, and format-integration capability in **ScanDAL** (**Scanning Data Access Layer**), linked from the [README feature matrices](../README.md#feature-coverage-in-this-harness).

---

The [executable host loops](../crates/scandal/tests/operators.rs) use `scandal::operator::scan`, `scandal::operator::probe` and `scandal::operator::merge`. Each driver returns its own progress enum. Both probes accept `push_input` and `finish_input`. After finishing input, keep stepping until `Done` to drain pending output.

## Execution, Scheduling & Memory

### Sans-IO Execution Core & Work-Stealing
The scan core in [`crates/scandal`](../crates/scandal) is strictly **sans-IO**: it performs zero syscalls, spawns no background tasks, holds no blocking locks across waits, and does not force a Tokio or async runtime on the host engine. Every format lowers into a concrete `enum Plan` (no manual vtables). `N` host worker threads call `ScanWorker::step()` against a single shared `Scan` frontier, sharing pending subtrees and stealing ready work (`crates/scandal/src/scan/`).

### Bounded Memory Budgets & Host Pool Accounting
`SegmentBudget` accounts for raw payloads by placement. Host payload bytes equal `active_bytes() + resident_bytes()` at a fixed instant. The device pool has `device_active_bytes()` and `device_resident_bytes()`. Concurrent samples can straddle a transition. Decoded arrays, executor scratch and transport overhead require separate accounting.
- **Progress**. Ranked demand can get priority under pressure. An isolated required transfer may exceed soft capacity. A hard host reservation can still fail. Speculation must yield to demand.
- **Host memory-pool accounting**: DataFusion can reserve scan memory in its `MemoryPool` (e.g. `FairSpillPool`) through `DataFusionMemoryAccountant` (`crates/scandal-datafusion-adapter/src/runtime.rs`); this is opt-in, via `DataFusionMemoryAccountant::build_runtime` and `ScandalTableConfig::with_runtime`. On DuckDB, `DuckDbAllocator` (`crates/scandal-duckdb/adapter/src/allocator.rs`) routes Vortex buffer allocations through DuckDB's C allocator (`duckdb_malloc`), not its buffer manager. The scan's `SegmentBudget` is its own, per query (`32 MiB` per DuckDB thread, at least `128 MiB`; `crates/scandal-duckdb/adapter/src/scan_v3.rs`), and is not tied to DuckDB's `memory_limit`.

### Shared ScanRuntime, S3-FIFO Block Cache & Detach-on-Retain
[`ScanRuntime`](../crates/scandal-tokio/src/runtime/mod.rs) lets concurrent queries share an `IoScheduler`, deduplicate in-flight reads and reuse blocks in an in-memory [`S3FifoCache`](../crates/scandal/src/budget/s3_fifo.rs).

**S3-FIFO** names the [eviction algorithm by Yang et al. (SOSP 2023)](https://www.pdl.cmu.edu/PDL-FTP/Storage/FIFOqueues-SOSP23_abs.shtml). It works with local and remote data and has no dependency on Amazon S3. The Small queue gives new blocks a short trial. The Main queue retains reused blocks. The Ghost queue remembers recently evicted keys so a returning block can enter Main directly. This limits how much a sequential scan displaces frequently used blocks.

- **Pinned tier**. Scandal reserves a separate budget for metadata such as footers and indexes.
- **Hosts**: DataFusion uses a shared runtime only when the host passes one (`ScandalTableConfig::with_runtime`). `scandal-duckdb` does not use `ScanRuntime`: each query gets its own `IoScheduler` and budget. The [file binding](../crates/scandal-duckdb/adapter/src/table_scan/files.rs) retains the schema and paths across prepared executions. Local and remote paths lack immutable versions here. Each execution reopens the objects it needs.
- **Detach-on-Retain**. A small view into a large read can be copied into separately funded storage. Any remaining alias of the original allocation keeps its charge, even after eviction.

### Bidirectional Range Coalescing, Waste Guard & Concurrency Limits
Only a fetch subscribes to a response. A prefetch hint can initiate a speculative read. An announcement can join another read without initiating one. [Scope policy and transfer admission](DESIGN.md#consumer-and-transfer-lifetimes) govern dispatch and funding independently.

`IoScheduler` (`crates/scandal/src/io/`) batches and coalesces byte-range reads before handing them to the host storage driver:
- **Storage-aware presets** (`CoalesceConfig`): separate gap/max-size profiles for NVMe, object storage (`1 MiB` gap / `16 MiB` max), in-memory, and point probes.
- **Narrow-projection waste guard**: refuses to bridge large gaps between sparse columns when doing so would waste excessive bandwidth (cutting TPC-H SF=10 Q18 Parquet S3 transfer by `5.93×`).
- **Shared I/O pump and concurrency limits**: `SharedIoPump` uses a process-wide I/O pool by default or a long-lived multithreaded Tokio handle supplied by the host. Synchronous reads can run inline. The pump recovers from mid-stream TCP resets (`82/82` injected resets recovered, `10.7×–16×` fewer retries than `parquet-rs`).

### Host VFS & Object-Store Interop
Because I/O execution sits behind the `HostIoDriver` trait (`crates/scandal/src/host/io_driver.rs`), each host brings its own storage stack, credentials, and VFS:
- **DataFusion**: bridges `object_store::ObjectStore` (`ObjectStoreDriver`) and local files (`LocalFileDriver`).
- **DuckDB**: `DuckDbVfs` and `DuckDbIo` (`crates/scandal-duckdb/adapter/src/native_io.rs`) route every `read_vortex` and `scandal_*` read through DuckDB's native `FileSystem` / `httpfs` / S3 credential manager.
- **C ABI**: `scandal-ffi` (`crates/scandal-ffi/include/scandal.h`) lets a non-Rust host supply reads through `ScandalIoCallbacks` (`read_range_fn`, `file_size_fn`, `drop_ctx_fn`) passed to `scandal_runtime_with_io_callbacks`, or register local files with `scandal_register_local_file`.

### GPU-Direct Placement & Split Host/VRAM Budget
`PhysicalRead` carries a `MemoryPlacement` target (`Host` vs `Device`) and `SegmentBudget` supports split Host RAM / GPU VRAM accounting (`crates/scandal/src/io/`, `crates/scandal/tests/device_io_e2e.rs`), allowing compressed segments to land directly in device memory without bouncing through host RAM.

---

## Filter Pushdown, Pruning & Runtime Dynamic Filters

### Late Materialization & Adaptive EWMA Conjunct Ordering
By default filter columns are fetched and evaluated before payload columns are requested. `LateMatCostGate` (`crates/scandal/src/kernel/late_mat.rs`) decides per morsel whether that second, dependent I/O wave pays off: it weighs the payload bytes the filter is expected to save (at the storage profile's bandwidth) against one more round trip, and fuses filter and payload reads into a single wave when the round trip costs more. It acts only when the object's latency profile has a round trip of at least `1 ms` (in practice object storage); on NVMe and in memory, filter-first is unchanged. When it defers the payload, it still fuses the remaining filter columns into the first wave if they pass the same cost test, so a `K`-conjunct morsel can finish in 2 round trips rather than `K + 1`. `ConjunctEwmaTable` (`crates/scandal/src/morsel/runner.rs`) tracks per-conjunct selectivity and decode cost via exponentially weighted moving averages, dynamically reordering filter evaluation most-selective / cheapest first per scan.

### 3VL Zone Pruning & Partial Satisfaction
Scandal evaluates predicates against zone and row-group statistics using three-valued logic (3VL) with exact vs. truncated stat tracking and full IEEE-754 floating-point semantics (`±0.0`, `NaN`, `±Inf`, `NULL`):
- **Falsify**: eliminates payload evaluation for zones proven to contain no matching rows. Acquiring evidence may itself require I/O, and a bounded filter read can already be in flight.
- **Partial satisfaction (`ConjunctSatisfaction::All`)**: proves when an interior zone is *wholly* inside a predicate range (e.g., 82 interior `l_shipdate` zones in TPC-H Q6) so that the residual evaluator can omit that conjunct. The scan can skip an unissued read if nothing else needs the column (`1.27×` NVMe speedup on interior-heavy scans).

### OR Common-Conjunct Factoring
The compiler (`crates/scandal/src/compile/`) normalizes complex boolean predicates before pruning:
- **Common-conjunct factoring**: rewrites `(A AND B) OR (A AND C)` into `A AND (B OR C)` and collapses range intersections into tight `BETWEEN` bounds.

### Fused Native Dynamic Runtime Filters
`DynamicExpression` lets a host engine tighten scan bounds **mid-flight** as hash-join build sides complete or Top-K heaps fill (`crates/scandal/src/plan/`):
- **DataFusion**: bridges `DynamicFilterPhysicalExpr` directly into `Scan`.
- **DuckDB**: bridges DuckDB’s `DynamicTableFilterSet` in `scandal-duckdb`.
- Prunes `4,194` Vortex zones and `664` Parquet row groups mid-flight across TPC-H SF=1 on S3 (`16.5×` faster / `70×` fewer bytes on a 0.1% selective join).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/opt-probe-dynfilter-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/opt-probe-dynfilter-light.svg">
  <img alt="ScanDAL join optimizer rules: Panel A shows SortedProbeJoinRule replacing a semi/anti HashJoin full probe with SortedProbe(Include/Exclude) galloping over zone min/max (99.2% blocks skipped, 9.9× less NVMe I/O, 65× fewer S3 bytes); Panel B shows DynamicExpression broadcasting live min/max, InSet, and Bloom bounds into the active Scan frontier to prune remaining zones before I/O (4,194 Vortex zones and 664 Parquet row groups pruned on TPC-H SF=1 S3)." src="assets/opt-probe-dynfilter-light.svg" width="100%">
</picture>

### Dictionary-Values Filter Pushdown & Cross-Chunk Sharing
`Plan::Dict` models dictionary-encoded columns explicitly (`values` + `codes` + `ShareId`):
- `DictPushdownEligibility<FieldId>` and `DictPushdownEligibility<FieldPath>` describe the same decision at different depths. A predicate must be safe even on unreferenced values and preserve null semantics for nullable codes and ancestors.
- Evaluates eligible single-column predicates **once on the compact dictionary values** before touching codes.
- If zero dictionary entries match, skips fetching and decoding the codes column entirely (**0-codes skip**).
- Preserves stable `ShareId` / `Arc` identity across chunks so host engines (like DuckDB `ArrayExporter` / Arrow dictionary caches) avoid re-hashing identical dictionaries.

### Secondary Index & Bloom Filter Cost-Gated ROI Gate
`Plan::Zoned` supplies statistics through `ZoneSource`. `Plan::Indexed` supplies predicate lookups through `SecondaryIndex`. A child can carry either, both or neither. The worker can evaluate the predicate directly when the optional lookup is unavailable or too costly.

[ParquetZoneSource](../crates/scandal-parquet/src/stats/pages.rs) provides row-group statistics and Bloom lookup. Each [ParquetColumnZoneSource](../crates/scandal-parquet/src/stats/pages/column.rs) supplies page bounds for one physical column. A negative split-block Bloom test can exclude the group. A possible hit leaves the predicate to check. The provider avoids re-offering predicates already considered at open. DataFusion’s [Vortex Bloom sidecar](../crates/scandal-datafusion/src/sidecar.rs) uses a `RootIndex` bound to verified physical ranges.

A provider can implement `index_cost` and `eval_index`, or return a cost and a `PreparedIndex` from `prepare_index`. Scheduling weighs the offer against filter reads, outstanding work and the storage profile. Earlier experiments reported `2.71×` faster execution on heavy cold indexes with a 20% cost gate and avoided `+48%` GET amplification with a 1 MiB savings floor. These measurements describe those experiments.

---

## Projection, Encodings & Complex Nested Pushdowns

### Arbitrary-Depth FieldMask, Dremel Levels & Shredded Variant Pruning
`FieldMask` / `FieldPath` pushes arbitrary-depth struct, list, and shredded Variant sub-field projections all the way down to leaf column layouts:
- **0-byte sibling column I/O**: querying `user['address']['zip']` never fetches sibling struct fields (`6.54×` NVMe Parquet / `2.76×` NVMe Vortex, `27.8×` less S3 MiB via `NestedFieldProjectionRule`).
- **Parquet Dremel & Shredded Variant**: reconstructs nested lists/structs via Dremel definition/repetition levels and prunes shredded Variant leaves (`393 → 2` S3 GETs across a 38-leaf shredded Variant table).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/opt-nested-unnest-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/opt-nested-unnest-light.svg">
  <img alt="ScanDAL nested-data optimizer rules: Panel A shows NestedFieldProjectionRule pushing GetField(user, 'address', 'zip') into Plan::Struct and shredded Variant leaves (0 B sibling I/O, 27.8× less S3 MiB, 393 to 2 S3 GETs on a 38-leaf Variant); Panel B shows UNNEST pushdown (DataFusion ScandalUnnestRule and DuckDB unnest_pushdown) replacing UnnestExec over materialized ListArrays with Scan(Emit::Unnest) performing offsets-before-elements compaction and streaming flat vectors zero-copy." src="assets/opt-nested-unnest-light.svg" width="100%">
</picture>

### Narrowed SubtreeDemand Pushdown & Two-Phase List Assembly
The planner passes a scoped `format::SubtreeDemand` to synchronous pruning and optionally to partition materialization. Asynchronous expansion takes an `ExpansionRequest` and a separate `IoCx`. Narrowing retains original predicate identities. A hint that can exclude a parent list cannot remove individual elements from a surviving list. Offsets map selected parent rows into the element domain before assembly.

### Zero-Copy Encoding-Preserving Export & Virtual row_idx
- **DataFusion**: exports Vortex batches to Arrow `RecordBatch` zero-copy with `+0.7%–+4.6%` stream overhead.
- **DuckDB**: exports Vortex `StructArray` batches directly into DuckDB `DataChunk`s via C++ `ArrayExporter` (`crates/scandal-duckdb/adapter/src/exporter/`), preserving `Dictionary`, `Constant`, `RunEnd`, `Sequence`, and zero-copy `StringView` encodings with **zero Arrow detour**.
- **Virtual `row_idx`**: emits forward physical positions in the scan root plus `row_idx_offset`. Positions continue across files in the same root. The Vortex DataSource bridge binds partition-local positions. Position deletes use file-local coordinates.

### Zero-Eager-IO Lazy Open & O(K) Struct Pruning
`Plan::Lazy` defers footer/metadata fetches until a file actually survives partition/manifest pruning and is visited by a worker (`ByteRead::Suffix` tail read):
- **1,000-file tables open with `0` eager remote GETs**.
- **`.duckdb` pipelined open**: `scandal-duckdb-format` opens 6M-row `tpch_sf1.duckdb` over S3 in **1 RTT (`2` GETs, `262 KiB`)**.
- **`O(K)` struct pruning**: `Plan::Struct` + `FieldSource` touches only the `K` referenced columns (scanning 5 of 1,000 columns on S3 takes **1 HTTP GET**, `54.35 ms`).

---

## Optimizer Rewrites, Deletes, Schema Evolution & Splits

### Best-First TopK File & Zone Scheduling
For `ORDER BY col [ASC|DESC] LIMIT K`, the opt-in `TopKZoneOrderRule` (`crates/scandal-datafusion-adapter/src/optimizer.rs`) orders files and zones of a `ScandalExec` by extreme min/max stats, visits the most promising zones first, tightens the dynamic Top-K threshold immediately, and cancels remaining zones (`95%+` zones pruned; up to `12.6×` faster NVMe / `6.3×` S3).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/opt-topk-zone-order-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/opt-topk-zone-order-light.svg">
  <img alt="TopKZoneOrderRule before and after: before, TopKExec reads all zones from ScanExec in file order; after, SubtreeRanking sorts zones by descending max statistic, fills the top-K heap from the top zones, and feeds back a DynamicExpression (col >= kth_val) to prune remaining zones before I/O (95%+ zones pruned, 12.6× faster NVMe, 6.3× S3)." src="assets/opt-topk-zone-order-light.svg" width="100%">
</picture>

### Metadata & Compressed Aggregate Pushdown
An aggregate can combine exact metadata for one measure with decoded values for another over the same rows. Evidence acquisition can require I/O. The [diagnostics](DESIGN.md#43-interpreting-live-diagnostics) distinguish pruned zones, whole nodes answered by metadata and live zones answered by metadata.

`AggregatePushdownRule` (DataFusion, opt-in via `register_scandal_rules`; `crates/scandal-datafusion-adapter/src/agg_pushdown.rs`) and `aggregate_fn_pushdown` (DuckDB `read_vortex` in `scandal-duckdb`, only when `VORTEX_SCAN` selects `v3` or `v3+opt`; the `scandal_*` table functions have no aggregate pushdown) push `COUNT(*)`, `COUNT(col)`, `MIN`, `MAX`, `SUM`, and `AVG`, over columns or expressions, directly into the scan:
- Fully selected zones with sufficient proofs and compatible exact partials can avoid payload decoding (`0` data GETs, `0.56 ms` ClickBench `Q0` on 10M-row S3).
- Partial zones aggregate over compressed buffers without full materialization (`4.5×` NVMe Parquet / `3.3×` NVMe Vortex, `66×` less S3 MiB).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/opt-aggregate-pushdown-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/opt-aggregate-pushdown-light.svg">
  <img alt="Without pushdown the aggregate reads every decoded row. ScandalAggExec skips falsified zones. For fully selected zones it folds a measure only with sufficient coverage and compatible exact metadata. It computes remaining contributions from data and merges the results." src="assets/opt-aggregate-pushdown-light.svg" width="100%">
</picture>

### Compressed-Domain DISTINCT & Dictionary GROUP BY
Constant zones can yield a single group from metadata. When every dictionary entry is known to occur in the surviving input, dictionary-encoded columns can compute `DISTINCT` from dictionary values alone (**0-codes distinct**) and build code-indexed partial group aggregates without decoding strings. In DataFusion the opt-in `AggregatePushdownRule` rewrites single-key `GROUP BY` and `SELECT DISTINCT` onto `ScandalGroupByExec` (`crates/scandal-datafusion-adapter/src/group_by_exec.rs`, `Emit::grouped_aggregate`) for any format; it declines grouping sets, `DISTINCT`/ordered aggregates, `FILTER` clauses, deletes, dynamic filters and inexact pushed filters.

### UNNEST Pushdown
`Emit::Unnest` pushes list/array unnesting directly into scan workers — wired in DataFusion via the opt-in `ScandalUnnestRule` → `ScandalUnnestExec` (`crates/scandal-datafusion-adapter/src/unnest/`, any format) and in DuckDB via `unnest_pushdown.cpp` (`crates/scandal-duckdb/cpp/unnest_pushdown.cpp`) on `read_vortex` with `VORTEX_SCAN=v3+opt` only. See Panel B of the diagram under [Arbitrary-Depth FieldMask, Dremel Levels & Shredded Variant Pruning](#arbitrary-depth-fieldmask-dremel-levels--shredded-variant-pruning).

### Reverse Scan & Zonemap Sort Elimination
The core's `ScanOrder::Reverse` (`crates/scandal/src/scan/driver.rs`) emits rows last-to-first: children are visited in reverse and each batch is reversed with a `take`, while decoding stays forward. There is no reverse-order encoding canonicalization. In DataFusion, the experimental `ZonemapSortEliminationRule` / `ReverseScanRule` (`crates/scandal-datafusion-adapter/src/rules/sort_elim.rs`) remove a sort over a Vortex or Parquet scan when zone statistics prove the zones are monotonic and non-overlapping, switching the scan to `RowOrdered` or `Reverse`. Without proof of order inside each zone they sort each zone batch, and decline when a zone exceeds `262,144` rows. They are installed only by `register_scandal_new_rules`, which only tests call, and are not benchmarked.

### Exact Scan Statistics & Cardinality Reporting
DataFusion can use row counts, column byte sizes and min/max/null statistics in `JoinSelection`. DuckDB’s [file scan](../crates/scandal-duckdb/adapter/src/table_scan/files.rs) reports an estimate even for one file because its contents can change after binding. In TPC-H, accurate scan stats prevent inverted hash-join build sides (cutting `Q21` from `50.6 ms` to `18.5 ms` by avoiding a `492 MB` `CollectLeft` build). The `scandal-duckdb` table functions also take a `row_limit := N` named parameter, which stops the scan after `N` rows and caps the reported cardinality.

### Positional Deletes & Roaring Deletion Vectors
`Plan::Deleted` wraps any child plan with a lazy `DeleteSource` (`crates/scandal-iceberg/`, `crates/scandal-duckdb-format/`):
- Supports Iceberg positional delete files, Puffin Roaring deletion vectors, and `.duckdb` row-group delete vectors.
- **Lazy delete fetch**: pruned files incur **`0` delete-file GETs** on object storage.
- Vectorized bitset masking adds `+0.03 ms` (`1.02×`) overhead at 1% deletes and skips fully deleted blocks cleanly (`0.37 ms` at 99% deletes on 6M rows).

### Schema Evolution, Default Columns & Distributed Splits
- **`RemapFieldSource`** (`crates/scandal/src/plan/combinators.rs`): maps physical columns by field ID, handles renames and reordering, and synthesizes constant null/default values for newly added columns with zero I/O. Only core tests exercise it today; no format or host wires it in yet.
- **`Splitter`** (`scandal::split`). With `ExpansionDepth::MinimalHierarchy`, balanced file splits can require **`0` remote footer GETs**. Deeper discovery may read metadata. The C ABI exposes `scandal_table_split` and `scandal_scan_open_split`.

---

## Specialized Access Patterns

The [driving protocol](DESIGN.md#23-driving-the-operators) covers input, cancellation and output for each operation.

### RandomProbe (Point Lookups and Vector Hydration)
`crates/scandal/src/probe/random/` executes batched random row-ID and composite-key point lookups directly into compressed blocks/pages (used for vector hydration, Top-K late payload fetch, and key-value serving). Hosts: the C ABI in `crates/scandal-ffi` (`scandal_probe_open`), and in DataFusion the experimental `TopKLateMaterializeProbeRule`, which reads only sort, filter and row-address columns for `ORDER BY … LIMIT k` and then probes the payload for the `k` winners (installed only by `register_scandal_new_rules`, tests only):
- Backed by the scan-resistant **S3-FIFO** block cache: **`0.50 ms` p50** (`107.1×` faster than uncached, `99.7%` hit rate on Vortex; `19.6×` / `98.6%` on Parquet) even under heavy scan pollution.
- Hosts can use `CompositeKey::routing_hash` to assign keys to their own partitions.

### SortedProbe (Compressed-Domain Semi-Join & Anti-Join)
`crates/scandal/src/probe/sorted/` (`SortedProbeJoinRule` in DataFusion, opt-in, `probe` feature) executes merge-style sorted key lookups directly against sorted/zoned files:
- **`Include` (semi-join)** and **`Exclude` (anti-join)** gallop across zone maps without decoding skipped blocks (`99.2%` of blocks skipped at `0.01%` key selectivity; `19.0×` faster NVMe / `65.0×` fewer S3 bytes on 6M-row Vortex). See Panel A of the diagram under [Fused Native Dynamic Runtime Filters](#fused-native-dynamic-runtime-filters).

### Merge (Zero-Recompression K-Way LSM Compaction)
`crates/scandal/src/merge/` runs a k-way loser-tree merge (`DuplicateKeyPolicy::KeepAll`, `LastWriteWins`, or `Combine` with `SumNumeric` / `LatestNonNull` folding) over sorted runs. Keys are primitive numbers, strings, byte strings, or composite multi-column `RowKey`s row-encoded with `vortex-row` (`crates/scandal/src/kernel/row_key.rs`). The Vortex passthrough writer verifies the source, schema and projection before copying `source_row_range` in original physical coordinates.
- Automatically detects non-overlapping key zones and emits them as **`PassthroughZone`s** — copying compressed segments byte-for-byte into the output file with zero decode and zero re-compression (`3.21×–4.08×` faster, `746.3 MiB/s`).
- Works even across **heterogeneous formats** (e.g., 4-way `.duckdb` + `.vortex` compaction in a single `Merge` stream).
