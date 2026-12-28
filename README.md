# Scandal

**Scandal is the name of [Vortex](https://github.com/vortex-data/vortex)’s scan engine. This repository is a temporary experimental harness for rebuilding it.** We use the harness to develop the same engine across query engines and columnar formats, check that it returns the right rows, and measure its performance on different storage backends.

Our goal is to upstream Scandal into Vortex as `vortex-scan`, so the existing Vortex entry points share one production scan implementation. That migration is still ahead. Scandal will keep its name when the harness has served its purpose.

Vortex is a framework for storing, scanning, and computing over compressed columnar data. Vortex arrays can keep useful encodings through computation and pass them on to compatible native query engine vectors. Scandal brings these techniques to Parquet and other formats. The Vortex file format is designed to take full advantage of them.

## A note on AI

I have long dreamt of this system. Vortex is an effort to build towards this system. But without AI a system that spans so many technical subjects, assembles them in interesting ways, and integrates with numerous query engines and file formats was simply going to take a very long time.

Working in a system like Vortex means making and merging incremental progress when I wasn’t even entirely sure of the end direction. The advances in AI this year have made it feasible to explore the space and build greenfield experiments at frankly absurd speed, allowing me to explore all sorts of competing architectural ideas that would previously have either taken me months, or I would have to opt for a direction without sufficient experimentation of the consequences.

So yes, the repo is AI authored. But without AI I don’t think it would be able to exist. I will try to keep the book as close to my ideas as possible, and ask you please to excuse the sloppy code while I continue to experiment and iterate toward the system I believe scandal can be.

* Nicholas Gates

## Why an N + M scan engine?

With N query engines and M formats, separate readers can mean N × M implementations of pruning, scheduling, and decoding. Scandal shares that work in a [sans-I/O Rust core](crates/scandal). Each query engine supplies one host adapter and each format describes its physical layout once.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
  <img alt="DataFusion, DuckDB, and custom hosts use one Scandal core to scan Vortex, Parquet, Iceberg, and DuckDB." src="docs/assets/architecture-light.svg" width="100%">
</picture>

- **Format authors** describe partitions, fields, encodings, and available statistics. The engine can expand a file or a column only when a query needs it.
- **Query engine authors** push down filters, expressions, aggregates, ordering, Top-K, and dynamic predicates. The host drives the state machine and provides I/O, memory, and CPU resources.

## Benchmark results

<!-- benchmarks:start -->
Base `badb4406` with local changes. Xeon 2.80 GHz, warm local files, CPUs 0-7. 8 workers, 5 warm runs per reader. We divide Scandal’s median elapsed time by the native Parquet or upstream Vortex v1 median for each query, then take the geometric mean. **Below 1 favors Scandal.**

| Workload | DataFusion Parquet | DataFusion Vortex | DuckDB Parquet | DuckDB Vortex |
| --- | ---: | ---: | ---: | ---: |
| TPC-H SF1 · 22 queries | 0.839 | 0.843 | 0.999 | 0.821 |
| ClickBench 10M · 9 queries | 0.732 | 0.668 | 0.839 | 0.877 |
<!-- benchmarks:end -->

[Interactive results](docs/benchmarks.html) · [Per-query measurements](docs/results.md) · [Reproduce or update](benchmarks/README.md)

## Feature coverage in this harness

Every capability below links directly to its technical deep dive in [**`docs/CAPABILITIES.md`**](docs/CAPABILITIES.md).

**Legend:** 🟢 Implemented by default &nbsp;·&nbsp; 🟡 Partial / Opt-in &nbsp;·&nbsp; 🔴 Planned &nbsp;·&nbsp; ⚪ N/A

### Host Engine Matrix

**S3-FIFO** is the [cache eviction algorithm](docs/CAPABILITIES.md#shared-scanruntime-s3-fifo-block-cache--detach-on-retain) used for local and remote data. It has no dependency on Amazon S3.

| Capability | Core (`scandal`) | Apache DataFusion (`scandal-datafusion`) | DuckDB (`scandal-duckdb`) | Embedded / Custom Host |
| :--- | :---: | :---: | :---: | :---: |
| **Implementation coverage** | **🟢 Implemented** | **🟢 Scan path complete** (rewrites opt-in) | **🟡 Core + Pushdowns** | **🟢 Implemented** |
| ***[Execution, Scheduling & Memory](docs/CAPABILITIES.md#execution-scheduling--memory)*** | *Core* | *DataFusion 56* | *DuckDB v2.0* | *Custom Host* |
| [Sans-IO driver loop & 1-Scan N-Worker work-stealing](docs/CAPABILITIES.md#sans-io-execution-core--work-stealing) | 🟢 | 🟢 | 🟢 | 🟢 |
| [Bounded memory & host pool accounting (`FairSpillPool` / `DuckDbAllocator` / Pioneer)](docs/CAPABILITIES.md#bounded-memory-budgets--host-pool-accounting) | 🟢 | 🟡 (`FairSpillPool` via opt-in `DataFusionMemoryAccountant` runtime) | 🟡 (`DuckDbAllocator` and a separate per-query segment budget) | 🟢 (`HostMemoryAccountant`) |
| [Shared `ScanRuntime`, S3-FIFO block cache & detach-on-retain](docs/CAPABILITIES.md#shared-scanruntime-s3-fifo-block-cache--detach-on-retain) | 🟢 | 🟡 (opt-in `ScandalTableConfig::with_runtime`) | 🔴 (per-query scheduler; only Vortex footers reused) | 🟢 |
| [Bidirectional coalescing, waste guard & shared I/O pump](docs/CAPABILITIES.md#bidirectional-range-coalescing-waste-guard--concurrency-limits) | 🟢 | 🟢 (`SharedIoPump`) | 🟡 (`DuckDbVfs` / HTTP) | 🟢 |
| [Host VFS / object-store bridge (`ObjectStore` / `DuckDbVfs`)](docs/CAPABILITIES.md#host-vfs--object-store-interop) | 🟢 (`HostIoDriver`) | 🟢 (`ObjectStore` + NVMe) | 🟢 (`DuckDbVfs` + HTTP) | 🟢 |
| [GPU-direct placement & split Host/VRAM budget](docs/CAPABILITIES.md#gpu-direct-placement--split-hostvram-budget) | 🟢 (`MemoryPlacement`) | 🔴 | 🔴 | 🟢 |
| ***[Filter Pushdown, Pruning & Runtime Dynamic Filters](docs/CAPABILITIES.md#filter-pushdown-pruning--runtime-dynamic-filters)*** | *Core* | *DataFusion 56* | *DuckDB v2.0* | *Custom Host* |
| [Late materialization & adaptive EWMA conjunct ordering](docs/CAPABILITIES.md#late-materialization--adaptive-ewma-conjunct-ordering) | 🟢 | 🟢 | 🟢 | 🟢 |
| [3VL zone pruning & partial satisfaction (`ConjunctSatisfaction::All`)](docs/CAPABILITIES.md#3vl-zone-pruning--partial-satisfaction) | 🟢 | 🟢 | 🟢 | 🟢 |
| [`OR` common-conjunct factoring](docs/CAPABILITIES.md#or-common-conjunct-factoring) | 🟢 | 🟢 | 🟢 | 🟢 |
| [Fused native `DynamicExpression` runtime join/Top-K pruning](docs/CAPABILITIES.md#fused-native-dynamic-runtime-filters) | 🟢 | 🟢 | 🟡 (Vortex table scan) | 🟢 |
| [Dictionary-values pushdown & cross-chunk `ShareId` reuse](docs/CAPABILITIES.md#dictionary-values-filter-pushdown--cross-chunk-sharing) | 🟢 | 🟢 | 🟢 | 🟢 |
| [Cost-gated secondary index / Bloom ROI gate](docs/CAPABILITIES.md#secondary-index--bloom-filter-cost-gated-roi-gate) | 🟢 | 🟡 (Parquet SBBF pruning, Vortex sidecar via experimental `RuntimeBloomFilterPushdown`) | 🟡 (Parquet SBBF pruning) | 🟢 |
| ***[Projection, Encodings & Nested Pushdowns](docs/CAPABILITIES.md#projection-encodings--complex-nested-pushdowns)*** | *Core* | *DataFusion 56* | *DuckDB v2.0* | *Custom Host* |
| [Arbitrary-depth `FieldMask` sub-field & shredded Variant pruning](docs/CAPABILITIES.md#arbitrary-depth-fieldmask-dremel-levels--shredded-variant-pruning) | 🟢 | 🟢 (`NestedFieldProjectionRule`) | 🟢 | 🟢 |
| [Narrowed `SubtreeDemand` pushdown & two-phase list assembly](docs/CAPABILITIES.md#narrowed-subtreedemand-pushdown--two-phase-list-assembly) | 🟢 | 🟢 | 🟢 | 🟢 |
| [Zero-copy encoding-preserving export (`Arrow` / DuckDB `ArrayExporter`) & virtual `row_idx`](docs/CAPABILITIES.md#zero-copy-encoding-preserving-export--virtual-row_idx) | 🟢 (`ArrayRef`) | 🟢 (Arrow zero-copy) | 🟢 (C++ `ArrayExporter`) | 🟢 |
| ***[Optimizer Rewrites & Access Patterns](docs/CAPABILITIES.md#optimizer-rewrites-deletes-schema-evolution--splits)*** | *Core* | *DataFusion 56* | *DuckDB v2.0* | *Custom Host* |
| [Best-first `TopK` file & zone scheduling (`SubtreeRanking`)](docs/CAPABILITIES.md#best-first-topk-file--zone-scheduling) | 🟢 | 🟡 (`TopKZoneOrderRule`) | 🔴 | 🟢 |
| [Metadata & compressed aggregate pushdown](docs/CAPABILITIES.md#metadata--compressed-aggregate-pushdown) | 🟢 | 🟡 (`AggregatePushdownRule`) | 🟡 (`aggregate_fn_pushdown`) | 🟢 |
| [Compressed-domain `DISTINCT` & Dictionary `GROUP BY`](docs/CAPABILITIES.md#compressed-domain-distinct--dictionary-group-by) | 🟢 | 🟡 (`ScandalGroupByExec`, single key) | 🔴 | 🟢 |
| [`UNNEST` pushdown (`Emit::Unnest`)](docs/CAPABILITIES.md#unnest-pushdown) | 🟢 | 🟡 (`ScandalUnnestRule`) | 🟡 (`unnest_pushdown`) | 🟢 |
| [Reverse scan](docs/CAPABILITIES.md#reverse-scan--zonemap-sort-elimination) | 🟢 | 🔴 | 🔴 | 🟢 |
| [Exact scan statistics & cardinality (`JoinSelection`)](docs/CAPABILITIES.md#exact-scan-statistics--cardinality-reporting) | 🟢 | 🟢 | 🟢 (cardinality) | 🟢 |
| [Distributed splits (`Splitter`)](docs/CAPABILITIES.md#schema-evolution-default-columns--distributed-splits) | 🟢 | 🔴 | 🔴 | 🟢 |
| [**`RandomProbe`** (point lookups + `S3-FIFO`)](docs/CAPABILITIES.md#randomprobe-point-lookups-and-vector-hydration) | 🟢 | 🟡 (`TopKLateMaterializeProbeRule`, experimental) | 🔴 | 🟢 (`scandal-ffi`) |
| [**`SortedProbe`** (compressed-domain semi/anti-join)](docs/CAPABILITIES.md#sortedprobe-compressed-domain-semi-join--anti-join) | 🟢 | 🟡 (`SortedProbeJoinRule`, `probe` feature) | 🔴 | 🟢 |
| [**`Merge`** (zero-recompression LSM compaction)](docs/CAPABILITIES.md#merge-zero-recompression-k-way-lsm-compaction) | 🟢 | ⚪ | ⚪ | 🟢 |

### Storage & Table Format Matrix

| Capability | Vortex (`scandal-vortex`) | Parquet (`scandal-parquet`) | Iceberg (`scandal-iceberg`) | `.duckdb` (`scandal-duckdb-format`) |
| :--- | :---: | :---: | :---: | :---: |
| **Implementation coverage** | **🟢 Implemented** | **🟢 Implemented** | **🟡 Table Layer** | **🟡 Experimental** |
| [Zero-eager-I/O lazy 1-RTT open (`Plan::Lazy` / `ByteRead::Suffix`)](docs/CAPABILITIES.md#zero-eager-io-lazy-open--ok-struct-pruning) | 🟢 | 🟢 | 🟢 (snapshot/manifest) | 🟢 (1-RTT pipelined) |
| [`O(K)` lazy struct column pruning (`FieldSource`)](docs/CAPABILITIES.md#zero-eager-io-lazy-open--ok-struct-pruning) | 🟢 | 🟢 | 🟢 (delegates) | 🟢 |
| [Bidirectional coalescing & narrow-projection waste guard](docs/CAPABILITIES.md#bidirectional-range-coalescing-waste-guard--concurrency-limits) | 🟢 | 🟢 | 🟢 | 🟢 |
| [Cross-chunk dictionary sharing & value-before-code pushdown (`Plan::Dict`)](docs/CAPABILITIES.md#dictionary-values-filter-pushdown--cross-chunk-sharing) | 🟢 | 🟢 | 🟢 (delegates) | 🟡 (dict segments) |
| [Nested `Struct`/`List`, Dremel levels & shredded Variant leaf pruning](docs/CAPABILITIES.md#arbitrary-depth-fieldmask-dremel-levels--shredded-variant-pruning) | 🟢 | 🟢 (Dremel + Variant) | 🟢 (delegates) | 🟡 (flat + core types) |
| [3VL zone stats (`falsify` + `satisfy` interior skip + IEEE-754 float)](docs/CAPABILITIES.md#3vl-zone-pruning--partial-satisfaction) | 🟢 | 🟢 (RG + PageIndex) | 🟢 (partition + file stats) | 🟢 (row-group min/max) |
| [Secondary lookups & Bloom pruning (`SecondaryIndex::eval_index`)](docs/CAPABILITIES.md#secondary-index--bloom-filter-cost-gated-roi-gate) | 🟡 (test-only per-zone Bloom index) | 🟢 (SBBF) | 🟡 (reuses Parquet Bloom store) | 🔴 |
| [Nested element zonemap & `SubtreeDemand` pushdown](docs/CAPABILITIES.md#narrowed-subtreedemand-pushdown--two-phase-list-assembly) | 🟢 | 🟡 (leaf Dremel pruning) | 🟢 (delegates) | 🔴 |
| [Aggregate answers from metadata](docs/CAPABILITIES.md#metadata--compressed-aggregate-pushdown) | 🟢 | 🟢 | 🟢 | 🟢 |
| [Best-first `SubtreeRanking` extreme-stat scheduling](docs/CAPABILITIES.md#best-first-topk-file--zone-scheduling) | 🟢 | 🟢 | 🟢 (delegates) | 🟢 |
| [Row-level positional deletes & Roaring deletion vectors (`Plan::Deleted`)](docs/CAPABILITIES.md#positional-deletes--roaring-deletion-vectors) | 🟢 | 🟢 | 🟢 (pos deletes + Puffin DV) | 🟢 (delete vectors) |
| [Schema evolution & default column synthesis (`RemapFieldSource`)](docs/CAPABILITIES.md#schema-evolution-default-columns--distributed-splits) | 🔴 (core type, tests only) | 🔴 | 🔴 | 🔴 |
| [**`RandomProbe`** (row-granular seek & sparse `IncludeByIndex`)](docs/CAPABILITIES.md#randomprobe-point-lookups-and-vector-hydration) | 🟢 | 🟢 | 🟡 | 🟢 |
| [**`SortedProbe`** (compressed-domain galloping semi/anti-join)](docs/CAPABILITIES.md#sortedprobe-compressed-domain-semi-join--anti-join) | 🟢 | 🟢 | 🟡 | 🟢 |
| [**`Merge`** (zero-recompression `PassthroughZone`)](docs/CAPABILITIES.md#merge-zero-recompression-k-way-lsm-compaction) | 🟢 | 🟡 | ⚪ | 🟢 (incl. mixed VX+DDB) |
| [Reverse-order encoding canonicalization](docs/CAPABILITIES.md#reverse-scan--zonemap-sort-elimination) | 🔴 | 🔴 | ⚪ | 🔴 |
| [GPU-direct segment placement (`MemoryPlacement::Device`)](docs/CAPABILITIES.md#gpu-direct-placement--split-hostvram-budget) | 🟢 | 🟡 (raw page buffers) | ⚪ | 🔴 |

---

## Roadmap: Future Hosts & Formats

The `N + M` architecture is designed to grow on both sides of the core without multiplying integration effort. Beyond DataFusion, DuckDB, and the current format adapters, we intend to support:

### Target Host Engines

| Host Engine | Integration Path & Key Wins |
| :--- | :--- |
| **Apache Spark** | DataSource V2 / FFI bridge (plus native accelerators such as Comet & Gluten): zero-footer-GET driver planning via `Splitter`, coalesced cloud S3 scans, and runtime join-filter pushdown across Vortex, Parquet, and Iceberg. |
| **Trino** | C ABI / FFI connector: zero-eager-I/O split scheduling, bounded memory accounting into Trino's memory pools, dynamic filter pushdown, and shared S3-FIFO block caching across workers. |
| **ClickHouse** | C++ `IInputFormat` / object-storage bridge: vectorized export (`ArrayRef` encoding preservation), `Plan::Dict` custom host-function pushdown, and range-coalesced remote reads. |
| **Velox & PostgreSQL** | Native C++ / C FFI connectors bringing shared columnar scans, deletion vectors, and late materialization to Velox-based engines and Postgres analytical extensions / FDWs. |
| **Polars & Python (Arrow C Data)** | Zero-copy Arrow streaming with S3-FIFO caching and `RandomProbe` point lookups for single-node dataframes, feature stores, and multimodal ML dataloaders. |

### Target Storage & Table Formats

| Format / Table Layer | Planned Scope |
| :--- | :--- |
| **Delta Lake & Apache Hudi** | Table-layer lowerers (alongside `scandal-iceberg`) mapping transaction logs, deletion vectors (`Plan::Deleted`), and field-ID schema evolution onto `scandal-parquet` and `scandal-vortex`. |
| **Nimble** | Columnar & AI-native layout lowerers targeting `RandomProbe` vector hydration, wide-schema `O(K)` pruning, and deep nested / multimodal encodings. |
| **CSV, JSON & Avro** | Byte-range split readers sharing the same `IoScheduler`, `SegmentBudget`, and `ScanRuntime` so mixed-format query engines account for every byte in one pool. |
| **GPU-Direct Layouts (`MemoryPlacement::Device`)** | End-to-end host-to-VRAM placement and split budgets wired from `scandal-vortex` and `scandal-parquet` into GPU-accelerated host engines. |

---

## Architecture: Three First-Class Access Patterns

A physical [`Plan`](crates/scandal/src/plan/mod.rs) describes data. The host chooses an API in `scandal::operator` and wraps the concrete type in its own stream, execution node, table function or writer.

| Public module | How a host uses it |
| --- | --- |
| `scandal::operator::scan` | DataFusion and DuckDB start a `Scan`, attach `ScanWorker`s and let them share pending subtrees. A morsel can yield zero or many batches. |
| `scandal::operator::probe` (feature `probe`) | A Top-K plan can scan narrow keys and fetch the winners with `RandomProbe`. A semi-join or anti-join can feed ordered keys to `SortedProbe<K>`. |
| `scandal::operator::merge` (feature `merge`) | A writer steps `Merge<K>` over sorted runs and consumes decoded batches or verified passthrough zones. |

The [executable host loops](crates/scandal/tests/operators.rs) call `step()` and match the progress enum for each operation. On `Compute(work)`, submit pending reads, execute the work inline or on a CPU pool and call `complete(result)?` on its issuer. Continue stepping to collect output. Both probes request input with `NeedInput` and accept it through `push_input`. After `finish_input()`, keep stepping until `Done`. See the [host protocol](docs/DESIGN.md#23-driving-the-operators) for scheduling, cancellation and compute offload. A [`Splitter`](crates/scandal/src/split/splitter.rs) prepares independently executable plans for distribution.

---

## Workspace Layout

| Layer | Crate | Description |
| :--- | :--- | :--- |
| **Core** | [`crates/scandal`](crates/scandal) | Sans-IO scan core (`Plan`, `Scan`, probes, `Merge`, `IoScheduler`, `SegmentBudget`, `S3FifoCache`, pure `kernel/` algorithms) |
| **Formats** | [`crates/scandal-vortex`](crates/scandal-vortex) | Vortex file & layout lowerer (zone maps, `Plan::Dict`, zone evidence, probes, `Merge`) |
| **Formats** | [`crates/scandal-parquet`](crates/scandal-parquet) | Parquet lowerer (PageIndex, Bloom filters, Dremel nested/Variant, `Plan::Dict`, probes) |
| **Formats** | [`crates/scandal-lance-file`](crates/scandal-lance-file) | Read-only Lance V2 files with field projection and row selection |
| **Formats** | [`crates/scandal-lance-table`](crates/scandal-lance-table) | Read-only Lance snapshots over V2 files, including version selection and deletion vectors |
| **Formats** | [`crates/scandal-iceberg`](crates/scandal-iceberg) | Iceberg table layer (manifest pruning, positional deletes, Puffin Roaring deletion vectors) |
| **Formats** | [`crates/scandal-duckdb-format`](crates/scandal-duckdb-format) | Pure-Rust `.duckdb` storage reader (`Scan`, probes, `Merge`, deletes, 1-RTT cloud open) |
| **Hosts** | [`crates/scandal-tokio`](crates/scandal-tokio) | Async streams, `ScanRuntime`, the shared I/O pump and object-store integration |
| **Hosts** | [`scandal-datafusion-adapter`](crates/scandal-datafusion-adapter) | DataFusion plans, table providers and registration for caller-supplied roots or file formats. The application chooses which readers to link. |
| **Hosts** | [`crates/scandal-datafusion`](crates/scandal-datafusion) | DataFusion 56 `TableProvider`, `scandal_parquet` / `scandal_vortex` / `scandal_duckdb` (`duckdb` feature) SQL table functions (a file, directory or local glob scanned as one table), `ScandalExec`, `ScanRuntime`, and opt-in physical optimizer rules. `register_scandal_rules` installs `ScandalOptimizerRules` (`ScandalUnnest`, `TopKZoneOrder`, `NestedFieldProjection`, `AggregatePushdown` incl. single-key `GROUP BY`/`DISTINCT` via `ScandalGroupByExec`; `SortedProbeJoin` with the `probe` feature). Experimental `register_scandal_new_rules` (`TopKLateMaterializeProbe`, `RuntimeBloomFilterPushdown`) is exercised by tests only. A plain `ScandalTableProvider` installs no rules |
| **Hosts** | [`crates/scandal-ffi`](crates/scandal-ffi) | Thin C ABI (`cdylib`/`staticlib`, [`include/scandal.h`](crates/scandal-ffi/include/scandal.h)) exporting `Scan`, `RandomProbe`, `Splitter`, and custom C I/O callbacks over the Arrow C Data Interface (`FFI_ArrowArrayStream`) |
| **Hosts** | [`scandal-duckdb-adapter`](crates/scandal-duckdb/adapter) | DuckDB bridge, native filesystem, allocator and batch export. A plugin can register its own plan or file reader with `register_table_scan`. |
| **Hosts** | [`crates/scandal-duckdb`](crates/scandal-duckdb) | Standalone DuckDB extension. Bundles `read_vortex` and registers `scandal_vortex`, `scandal_parquet` and `scandal_duckdb` with their SQL arguments and configured readers. |
| **Benchmarks** | [`crates/scandal-lance-bench`](crates/scandal-lance-bench) | Paired scans of the same Lance data through Scandal, native Lance and DataFusion with Lance |
| **Benchmarks** | [`crates/scandal-bench`](crates/scandal-bench) | Full TPC-H, ClickBench, Cloud S3, multi-query runtime, probes, `Merge`, and memory-budget benchmark suite |

---

## Quickstart

### Prepare a scan

With a `DirectorySnapshot`, an optional bound predicate, an `Emit` and a scheduler, a host can prepare once and start a fresh execution for each run. Multiple pull streams can share that execution.

```rust
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest};
use scandal::plan::{BoundExpression, Emit};
use scandal::IoScheduler;
use scandal::format::DirectorySnapshot;
use std::sync::Arc;
use vortex_error::VortexResult;

fn start_scan(
    snapshot: &DirectorySnapshot,
    filter: Option<BoundExpression>,
    emit: Emit,
    scheduler: Arc<IoScheduler>,
) -> VortexResult<Scan> {
    let request = ScanRequest::new(filter, emit);
    let prepared = snapshot.prepare(request, ScanOrder::Unordered)?;
    Ok(prepared.start(scheduler))
}
```

For a direct physical root call `Scan::open(plan, request, order)?`. Start workers with `scan.worker()` and service reads from `scan.scheduler()`. Format authors can follow the [format contracts](docs/DESIGN.md#21-writing-a-format).

### Read Lance files

Register `scandal_lance_file::LanceFormat` wherever a host accepts a [`FileFormat`](crates/scandal/src/format/mod.rs). For a single self-described file, drive `LanceFormat.open_file(&object, &mut io)` and pass the returned node to `Plan::Lazy`. The host supplies the object identity, services reads and polls the scan in a Tokio runtime. Scandal requests individual fields and row ranges. Lance decodes the pages and uses Tokio for batch decoding.

The reader targets rectangular files in versions 2.0, 2.1 and 2.2. Projection selects whole top-level fields, including their nested children. It uses Lance 14.0.3 because Lance 15 pins a Pcodec version incompatible with Vortex. The [Arrow C Data Interface](crates/scandal-lance-file/src/bridge.rs) carries buffers from Lance’s Arrow 58 to the workspace’s Arrow 60. Install `protoc` (the `protobuf-compiler` package on Ubuntu) to build the Lance crates or test the entire workspace.

### Read a Lance table

In the new engine, register the table functions and use `SELECT * FROM next_lance('dir')` in DataFusion or DuckDB. This pins the latest committed manifest at bind. Select a particular version with `next_lance('dir', 4)` in DataFusion or `next_lance('dir', version=4)` in DuckDB. The [table reader](crates/scandal-next-lance-table) supports flat schemas in structural files (2.1 and 2.2), including added columns and deletes.

List the immediate children of `_versions/` in the host. `LanceTable::select_manifest` accepts a version or selects the latest committed snapshot from that listing. Supply its object descriptor to [`LanceTable::open`](crates/scandal-lance-table/src/lib.rs) along with a resolver for dataset-relative paths. The resolver returns an `ObjectSpec` for each referenced object and performs no I/O. Use immutable identities for the lifetime of the snapshot. Pass `table.plan()` to the same scan API as a file.

A snapshot can contain multiple fragments, separate files for different columns and fragment-local deletion vectors. The reader maps fields by ID across renames and drops. Fields split across files below the top level, external base paths and overlay files are unsupported. Scans do not use Lance secondary indexes or expose system columns.

### Run the Test Suite

Run these commands from the workspace root.

```bash
# Core, format lowerers, DataFusion integration, and benchmark E2E tests
cargo test --workspace

# DuckDB extension & native C++ bridge tests (standalone crate)
cargo test --manifest-path crates/scandal-duckdb/Cargo.toml
```

### Run benchmarks

The [Lance comparison](crates/scandal-lance-bench/README.md) generates a local dataset and validates the values returned by each reader before timing. The [benchmark host](crates/scandal-lance-bench/src/engines.rs) also shows how to bind files and a table snapshot to a Tokio runtime.

See the [flagship benchmarks and paired samples](docs/performance/flagships.md) for filtered counts, Top-N, metadata aggregates, string grouping and repeated point lookups.

See [the v1 comparison](docs/V1.md#reproduce) for the build profile, worker sweep and storage controls. To run the local suites, generate both datasets with DataFusion first. DuckDB reads those same files.

```bash
cargo bench -p scandal-bench --bench datafusion_tpch_clickbench -- --sf 1 --cb-rows 10000000 --df-pushdown-filters true --first-batch --store nvme --partitions 8 --iters 5
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --profile samply --example duckdb_tpch_clickbench -- --suite all --threads 8 --iters 5

# Standalone Parquet vs parquet-rs
cargo bench -p scandal-bench --bench parquet_vs_native
```

---

## Documentation

- [**`docs/CAPABILITIES.md`**](docs/CAPABILITIES.md) — Complete technical reference for every execution, I/O coalescing, S3-FIFO caching, 3VL pruning, nested pushdown, optimizer rule, probes, and `Merge` capability in Scandal.
- [**`docs/BENCHMARKS.md`**](docs/BENCHMARKS.md) — Full per-query TPC-H, ClickBench, DuckDB, standalone Parquet, multi-query runtime, probes, and `Merge` benchmark tables and reproduction commands.
- [**`docs/DESIGN.md`**](docs/DESIGN.md) — Architecture specification of the sans-IO `Plan` IR, scheduling, I/O coalescing, and memory budgeting.
- [**`docs/BLOG_SCAN_ENGINE_MXN.md`**](docs/BLOG_SCAN_ENGINE_MXN.md) — Deep dive on collapsing the `N × M` scan problem into `N + M`.
- [**`docs/explainer/`**](docs/explainer/index.html) — *The Scandal Explainer*, a multi-page visual tutorial with a TPC-H Q6 walkthrough. GitHub Pages serves it from `docs/`; open `docs/explainer/index.html` locally.

---

## License

Licensed under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0).
