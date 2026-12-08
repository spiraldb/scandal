# ScanDAL Capabilities & Technical Reference

Technical guide to every execution, I/O, pruning, pushdown, and format-integration capability in **ScanDAL** (**Scanning Data Access Layer**), linked from the [README feature matrices](../README.md#feature--completeness-matrices).

---

## Execution, Scheduling & Memory

### Sans-IO Execution Core & Work-Stealing
The scan core in [`crates/scandal`](../crates/scandal) is strictly **sans-IO**: it performs zero syscalls, spawns no background tasks, holds no blocking locks across waits, and does not force a Tokio or async runtime on the host engine. Every format lowers into a concrete `enum Plan` (no manual vtables). `N` host worker threads call `Worker::step()` against a single shared `Scan` frontier, stealing morsels and lookahead work dynamically (`crates/scandal/src/scan/`).

### Bounded Memory Budgets & Host Pool Accounting
Rather than unbounded prefetch queues that cause OOMs on wide scans or multi-tenant clusters, every in-flight I/O range and decoded segment is capped by an explicit byte budget (`SegmentBudget`, `crates/scandal/src/budget/`):
- **Pioneer deadlock-freedom**: the oldest active frontier morsel is guaranteed forward progress even when the budget is saturated.
- **Host memory-pool accounting**: DataFusion integrates via `DataFusionMemoryAccountant` into `FairSpillPool` (`crates/scandal-datafusion/src/runtime.rs`), and DuckDB integrates via `DuckDbAllocator` (`crates/vortex-duckdb/src/allocator.rs`), so scan memory cooperates with joins, sorts, and aggregates.

### Shared ScanRuntime, S3-FIFO Block Cache & Detach-on-Retain
`ScanRuntime` (`crates/scandal/src/runtime.rs`) lets concurrent queries share a single `IoScheduler`, cross-query in-flight range deduplication, and an in-memory block cache (`S3FifoCache`, `crates/scandal/src/budget/s3_fifo.rs`):
- **S3-FIFO eviction** *(Yang et al., SOSP ’23 — 3 static FIFO queues: Small, Main, and Ghost — **not** AWS S3-specific)*: storage-agnostic and scan-resistant, so bulk sequential table scans do not evict hot footer, index, or point-lookup blocks.
- **Pinned tier**: small metadata/footer/index blocks stay pinned in a dedicated sub-budget.
- **Detach-on-Retain**: when a small slice is cached out of a larger 16 MiB coalesced read buffer, ScanDAL detaches it into a right-sized allocation (`Buffer::detach()`) instead of keeping the entire 16 MiB parent buffer alive.

### Bidirectional Range Coalescing, Waste Guard & AIMD Concurrency
`IoScheduler` (`crates/scandal/src/io/`) batches and coalesces byte-range reads before handing them to the host storage driver:
- **Storage-aware presets** (`CoalesceConfig`): separate gap/max-size profiles for NVMe, object storage (`1 MiB` gap / `16 MiB` max), in-memory, and point probes.
- **Narrow-projection waste guard**: refuses to bridge large gaps between sparse columns when doing so would waste excessive bandwidth (cutting TPC-H SF=10 Q18 Parquet S3 transfer by `5.93×`).
- **Dedicated I/O pump & AIMD concurrency**: `SharedIoPump` supports a `DedicatedThread` mode immune to host CPU oversubscription (`1.34×–3.20×` faster under CPU saturation) and recovers cleanly from mid-stream TCP resets (`82/82` injected resets recovered, `10.7×–16×` fewer retries than `parquet-rs`).

### Host VFS & Object-Store Interop
Because I/O execution sits behind the `HostIoDriver` trait (`crates/scandal/src/host/io_driver.rs`), each host brings its own storage stack, credentials, and VFS:
- **DataFusion**: bridges `object_store::ObjectStore` (`ObjectStoreDriver`) and local files (`LocalFileDriver`).
- **DuckDB**: `DuckDbVfs` (`crates/vortex-duckdb/src/native_io.rs`) routes Vortex reads through DuckDB's native `FileSystem` / `httpfs` / S3 credential manager, and `scandal-duckdb` also includes an HTTP/1.1 Range driver (`HttpRangeDriver`).

### GPU-Direct Placement & Split Host/VRAM Budget
`PhysicalRead` carries a `MemoryPlacement` target (`Host` vs `Device`) and `SegmentBudget` supports split Host RAM / GPU VRAM accounting (`crates/scandal/src/io/`, `crates/scandal/tests/device_io_e2e.rs`), allowing compressed segments to land directly in device memory without bouncing through host RAM.

---

## Filter Pushdown, Pruning & Runtime Dynamic Filters

### Late Materialization & Adaptive EWMA Conjunct Ordering
Filter columns are fetched and evaluated before non-filter payload columns are ever requested. `ConjunctEwmaTable` (`crates/scandal/src/scan/worker/`) tracks per-conjunct selectivity and decode cost via exponentially weighted moving averages, dynamically reordering filter evaluation most-selective / cheapest first per scan.

### 3VL Zone Pruning & Partial Satisfaction
Before reading leaf data, ScanDAL evaluates predicates against zone/row-group statistics using three-valued logic (3VL) with exact vs. truncated stat tracking and full IEEE-754 floating-point semantics (`±0.0`, `NaN`, `±Inf`, `NULL`):
- **Falsify**: drops zones provably containing zero matching rows before I/O.
- **Partial satisfaction (`ConjunctSatisfaction::All`)**: proves when an interior zone is *wholly* inside a predicate range (e.g., 82 interior `l_shipdate` zones in TPC-H Q6) so that conjunct is eliminated for that zone — skipping both leaf I/O and CPU filter evaluation (`1.27×` NVMe speedup on interior-heavy scans).

### OR Common-Conjunct Factoring & Pushable Envelope Extraction
The compiler (`crates/scandal/src/compile/`) normalizes complex boolean predicates before pruning:
- **Common-conjunct factoring**: rewrites `(A AND B) OR (A AND C)` into `A AND (B OR C)` and collapses range intersections into tight `BETWEEN` bounds.
- **Pushable envelope extraction**: when a disjunction contains non-pushable host UDFs alongside pushable comparisons, extracts a sound conservative pruning envelope so zone maps and row-group stats still prune safely.

### Fused Native Dynamic Runtime Filters
`DynamicExpression` lets a host engine tighten scan bounds **mid-flight** as hash-join build sides complete or Top-K heaps fill (`crates/scandal/src/plan/`):
- **DataFusion**: bridges `DynamicFilterPhysicalExpr` directly into `Scan`.
- **DuckDB**: bridges DuckDB’s `DynamicTableFilterSet` in `vortex-duckdb`.
- Prunes `4,194` Vortex zones and `664` Parquet row groups mid-flight across TPC-H SF=1 on S3 (`16.5×` faster / `70×` fewer bytes on a 0.1% selective join).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/opt-probe-dynfilter-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/opt-probe-dynfilter-light.svg">
  <img alt="ScanDAL join optimizer rules: Panel A shows SortedProbeRule replacing a semi/anti HashJoin full probe with Probe::Sorted(Include/Exclude) galloping over zone min/max (99.2% blocks skipped, 9.9× less NVMe I/O, 65× fewer S3 bytes); Panel B shows DynamicExpression broadcasting live min/max, InSet, and Bloom bounds into the active Scan frontier to prune remaining zones before I/O (4,194 Vortex zones and 664 Parquet row groups pruned on TPC-H SF=1 S3)." src="assets/opt-probe-dynfilter-light.svg" width="100%">
</picture>

### Dictionary-Values Filter Pushdown & Cross-Chunk Sharing
`Plan::Dict` models dictionary-encoded columns explicitly (`values_plan` + `codes_plan` + `ShareId`):
- Evaluates single-column predicates **once on the compact dictionary values** before touching codes.
- If zero dictionary entries match, skips fetching and decoding the codes column entirely (**0-codes skip**).
- Preserves stable `ShareId` / `Arc` identity across chunks so host engines (like DuckDB `ArrayExporter` / Arrow dictionary caches) avoid re-hashing identical dictionaries.

### Secondary Index & Bloom Filter Cost-Gated ROI Gate
Fetching cold Bloom filters or secondary indexes on cloud storage can *hurt* latency if the index costs nearly as much to fetch as the data itself. `EvidenceSource::eval_index` applies a two-part ROI gate before issuing index I/O (`crates/scandal-vortex/src/lib.rs`, `crates/scandal-parquet/`):
1. Skips fetching an index when `index_bytes > 20%` of the target leaf column bytes (`2.71×` faster on heavy cold indexes).
2. On object storage, enforces a `1 MiB` expected savings floor, preventing `+48%` S3 GET amplification on tiny uncoalesced indexes.

---

## Projection, Encodings & Complex Nested Pushdowns

### Arbitrary-Depth FieldMask, Dremel Levels & Shredded Variant Pruning
`FieldMask` / `FieldPath` pushes arbitrary-depth struct, list, and shredded Variant sub-field projections all the way down to leaf column layouts:
- **0-byte sibling column I/O**: querying `user['address']['zip']` never fetches sibling struct fields (`6.54×` NVMe Parquet / `2.76×` NVMe Vortex, `27.8×` less S3 MiB via `NestedFieldProjectionRule`).
- **Parquet Dremel & Shredded Variant**: reconstructs nested lists/structs via Dremel definition/repetition levels and prunes shredded Variant leaves (`393 → 2` S3 GETs across a 38-leaf shredded Variant table).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/opt-nested-unnest-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/opt-nested-unnest-light.svg">
  <img alt="ScanDAL nested-data optimizer rules: Panel A shows NestedFieldProjectionRule pushing GetField(user, 'address', 'zip') into Plan::Struct and shredded Variant leaves (0 B sibling I/O, 27.8× less S3 MiB, 393 to 2 S3 GETs on a 38-leaf Variant); Panel B shows UNNEST pushdown (DataFusion VortexUnnestOptimizeRule and DuckDB unnest_pushdown) replacing UnnestExec over materialized ListArrays with Scan(Emit::Unnest) performing offsets-before-elements compaction and streaming flat vectors zero-copy." src="assets/opt-nested-unnest-light.svg" width="100%">
</picture>

### Narrowed ScanQuery Pushdown & Two-Phase List Assembly
`ScanQuery` narrows filters, projections, and aggregates into nested or custom sub-layouts (`NestedNode`). For nested lists, two-phase assembly fetches and compacts the list offsets wave *before* fetching the elements wave so pruned parent rows never trigger element I/O.

### Zero-Copy Encoding-Preserving Export & Virtual row_idx
- **DataFusion**: exports Vortex batches to Arrow `RecordBatch` zero-copy with `+0.7%–+4.6%` stream overhead.
- **DuckDB**: exports Vortex `StructArray` batches directly into DuckDB `DataChunk`s via C++ `ArrayExporter` (`crates/vortex-duckdb/src/exporter/`), preserving `Dictionary`, `Constant`, `RunEnd`, `Sequence`, and zero-copy `StringView` encodings with **zero Arrow detour**.
- **Virtual `row_idx`**: emits file-relative row IDs on demand without decoding unused payload columns, powering late-materialized Top-K and point probes.

### Zero-Eager-IO Lazy Open & O(K) Struct Pruning
`Plan::Lazy` defers footer/metadata fetches until a file actually survives partition/manifest pruning and is visited by a worker (`ByteRead::Suffix` tail read):
- **1,000-file tables open with `0` eager remote GETs**.
- **`.duckdb` pipelined open**: `scandal-duckdb-format` opens 6M-row `tpch_sf1.duckdb` over S3 in **1 RTT (`2` GETs, `262 KiB`)**.
- **`O(K)` struct pruning**: `Plan::Struct` + `FieldTable` touches only the `K` referenced columns (scanning 5 of 1,000 columns on S3 takes **1 HTTP GET**, `54.35 ms`).

---

## Optimizer Rewrites, Deletes, Schema Evolution & Splits

### Best-First TopK File & Zone Scheduling
For `ORDER BY col [ASC|DESC] LIMIT K`, `TopKZoneOrderRule` (`crates/scandal-datafusion/src/opt_rules/`, `vortex_opt/topk.rs`) orders files and zones by extreme min/max stats (`PriorityOrder`), visits the most promising zones first, tightens the dynamic Top-K threshold immediately, and cancels remaining zones (`95%+` zones pruned; up to `12.6×` faster NVMe / `6.3×` S3).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/opt-topk-zone-order-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/opt-topk-zone-order-light.svg">
  <img alt="TopKZoneOrderRule before and after: before, TopKExec reads all zones from ScanExec in file order; after, PriorityOrder sorts zones by descending max statistic, fills the top-K heap from the top zones, and feeds back a DynamicExpression (col >= kth_val) to prune remaining zones before I/O (95%+ zones pruned, 12.6× faster NVMe, 6.3× S3)." src="assets/opt-topk-zone-order-light.svg" width="100%">
</picture>

### Zero-IO Metadata & Compressed Aggregate Pushdown
`AggregatePushdownRule` (DataFusion) and `aggregate_fn_pushdown` (DuckDB `vortex-duckdb`) push `COUNT(*)`, `COUNT(col)`, `MIN`, `MAX`, `SUM`, and `AVG` directly into the scan:
- Fully satisfied zones fold directly from exact metadata (`0` data GETs, `0.56 ms` ClickBench `Q0` on 10M-row S3).
- Partial zones aggregate over compressed buffers without full materialization (`4.5×` NVMe Parquet / `3.3×` NVMe Vortex, `66×` less S3 MiB).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/opt-aggregate-pushdown-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/opt-aggregate-pushdown-light.svg">
  <img alt="AggregatePushdownRule before and after: before, HashAggregate pulls every decoded row from ScanExec; after, ScanAgg classifies each zone via 3VL statistics into falsified zones (skipped with 0 I/O and 0 CPU), fully satisfied zones (ConjunctSatisfaction::All folded directly from exact metadata with 0 data GETs), and fringe zones (compressed-domain partial aggregate), merging into the final result (66× less S3 MiB, 4.5× NVMe Parquet, 3.3× NVMe Vortex)." src="assets/opt-aggregate-pushdown-light.svg" width="100%">
</picture>

### Compressed-Domain DISTINCT & Dictionary GROUP BY
Constant zones fold to a single group in `0` I/O; dictionary-encoded columns compute `DISTINCT` from dictionary values alone (**0-codes distinct**) and build code-indexed partial group aggregates without decoding strings.

### UNNEST Pushdown
`Emit::Unnest` pushes list/array unnesting directly into scan workers — wired in DataFusion via `VortexUnnestOptimizeRule` (`crates/scandal-datafusion/src/vortex_opt/unnest.rs`) and in DuckDB via `unnest_pushdown.cpp` (`crates/vortex-duckdb/cpp/unnest_pushdown.cpp`). See Panel B of the diagram under [Arbitrary-Depth FieldMask, Dremel Levels & Shredded Variant Pruning](#arbitrary-depth-fieldmask-dremel-levels--shredded-variant-pruning).

### Reverse Scan & Zonemap Sort Elimination
When zone statistics prove global monotonicity, ScanDAL supports backward scan traversal and reverse-order encoding canonicalization so `ORDER BY ... DESC` queries stream directly in reverse order without buffering or sorting the full table.

### Exact Scan Statistics & Cardinality Reporting
Formats expose exact row counts, column byte sizes, and min/max/null statistics back to the host planner (`JoinSelection` in DataFusion, cardinality estimation in DuckDB). In TPC-H, accurate scan stats prevent inverted hash-join build sides (cutting `Q21` from `50.6 ms` to `18.5 ms` by avoiding a `492 MB` `CollectLeft` build).

### Positional Deletes & Roaring Deletion Vectors
`Plan::Deleted` wraps any child plan with a lazy `DeleteSource` (`crates/scandal-iceberg/`, `crates/scandal-duckdb-format/`):
- Supports Iceberg positional delete files, Puffin Roaring deletion vectors, and `.duckdb` row-group delete vectors.
- **Lazy delete fetch**: pruned files incur **`0` delete-file GETs** on object storage.
- Vectorized bitset masking adds `+0.03 ms` (`1.02×`) overhead at 1% deletes and skips fully deleted blocks cleanly (`0.37 ms` at 99% deletes on 6M rows).

### Schema Evolution, Default Columns & Distributed Splits
- **`RemapFieldTable`**: maps physical columns by field ID (Iceberg schema evolution), handles column renames/reordering, and synthesizes constant null/default values for newly added columns with zero I/O.
- **`TableSplitter`** (`crates/scandal/src/split/`): deterministically partitions skewed multi-format tables into balanced remote work splits with **`0` remote footer GETs**.

---

## Specialized Access Patterns

### Probe::Random (Point Lookups, Vector Hydration & ProbeRouter)
`crates/scandal/src/probe/random/` executes batched random row-ID and composite-key point lookups directly into compressed blocks/pages (used for vector hydration, Top-K late payload fetch, and key-value serving):
- Backed by the scan-resistant **S3-FIFO** block cache: **`0.50 ms` p50** (`107.1×` faster than uncached, `99.7%` hit rate on Vortex; `19.6×` / `98.6%` on Parquet) even under heavy scan pollution.
- **`ProbeRouter`**: bounded-load consistent hashing across distributed nodes caps `18%` hot-key skew at **`1.25×`** max load (vs `3.64×` strict JumpHash), achieving `92.7%` warm hit rate and `3.75×` fewer S3 GETs than round-robin.

### Probe::Sorted (Compressed-Domain Semi-Join & Anti-Join)
`crates/scandal/src/probe/sorted/` (`SortedProbeRule` in DataFusion) executes merge-style sorted key lookups directly against sorted/zoned files:
- **`Include` (semi-join)** and **`Exclude` (anti-join)** gallop across zone maps without decoding skipped blocks (`99.2%` of blocks skipped at `0.01%` key selectivity; `19.0×` faster NVMe / `65.0×` fewer S3 bytes on 6M-row Vortex). See Panel A of the diagram under [Fused Native Dynamic Runtime Filters](#fused-native-dynamic-runtime-filters).

### Merge (Zero-Recompression K-Way LSM Compaction)
`crates/scandal/src/merge/` runs a k-way loser-tree merge (`KeepAll` or `LastWriteWins`) over sorted runs:
- Automatically detects non-overlapping key zones and emits them as **`PassthroughZone`s** — copying compressed segments byte-for-byte into the output file with zero decode and zero re-compression (`3.21×–4.08×` faster, `746.3 MiB/s`).
- Works even across **heterogeneous formats** (e.g., 4-way `.duckdb` + `.vortex` compaction in a single `Merge` stream).
