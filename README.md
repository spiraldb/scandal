# Scandal

Scandal is [Vortex](https://github.com/vortex-data/vortex)’s sans-I/O columnar scan engine. Vortex is a framework for storing, scanning, and computing over compressed columnar data with late materialization. Scandal brings those techniques to Parquet, Vortex, Lance, Iceberg, DuckDB database files, Arrow IPC, and custom embedding-supplied formats behind one engine that plugs into DataFusion, DuckDB, and custom hosts.

The engine lives in the `crates/scandal-next*` crates and the `next_*` integration in `crates/scandal-duckdb`.

## A note on AI

I have long dreamt of this system. Vortex is an effort to build towards this system. But without AI a system that spans so many technical subjects, assembles them in interesting ways, and integrates with numerous query engines and file formats was simply going to take a very long time.

Working in a system like Vortex means making and merging incremental progress when I wasn’t even entirely sure of the end direction. The advances in AI this year have made it feasible to explore the space and build greenfield experiments at frankly absurd speed, allowing me to explore all sorts of competing architectural ideas that would previously have either taken me months, or I would have to opt for a direction without sufficient experimentation of the consequences.

So yes, the repo is AI authored. But without AI I don’t think it would be able to exist. I will try to keep the book as close to my ideas as possible, and ask you please to excuse the sloppy code while I continue to experiment and iterate toward the system I believe scandal can be.

* Nicholas Gates

## Why N + M

With N query engines and M storage or table formats, bespoke readers mean N × M implementations of pruning, late materialization, I/O coalescing, and scheduling. Most pairs end up missing optimizations that only exist in one engine’s main reader.

Scandal turns N × M into N + M around one sans-I/O Rust core (`crates/scandal-next` and `crates/scandal-next-core`):

- **A format adapter** describes physical structure, dependencies, available evidence, legal split points, and pure decoding. It does not schedule I/O, reorder predicates, or manage threads.
- **A host adapter** supplies worker threads or async tasks, runs requested reads through its own storage layer, lowers expressions, exports batches, and pushes down every filter, projection, aggregate, Top-N, or unnest it can.

Scandal makes every scan decision the same way for every host and every format.

## How it works

### Plans

A format lowers a file or table into an immutable, reusable `Plan` tree ([`crates/scandal-next/src/plan.rs`](crates/scandal-next/src/plan.rs)). Shapes include `Concat`, `Struct`, `Leaf`, `Dict`, `List`, `Validity`, `Deletes`, `Unopened`, and `Packed`.

- `Cell<T>` declares a pure synchronous parse over byte `Span`s or other cells. It returns `Step::Ready(value, weight)` or asks for more inputs with `Step::More`.
- `Leaf` pairs an open step with a `Codec` that decodes selected rows across consecutive leaves and states whether cuts inside a page are cheap (`Cuts::Anywhere`) or must decode whole (`Cuts::Whole`), with optional block boundaries (`Codec::block_end`).
- `Plan::with_refine` lets a coarse chunk expose finer pages on demand without reading the index unless the scan decides it pays.
- Table formats (Iceberg, Lance tables) build a `Plan` from registered file readers and deletion plans. `Plan::concat` combines same-schema plans of different kinds (such as a table snapshot, resident columns, and host-served byte buffers) into one scan.

### Evidence

For each filtered column, runs of rows track what values remain possible: lower and upper bounds, dictionary entries, nulls, and NaNs ([`crates/scandal-next/src/condition/`](crates/scandal-next/src/condition/)).

Zone maps (`ZoneTable`), page indexes, Bloom filters and bucket hashes (`Evidence::Membership`), sort order (`Evidence::Sorted` / `FieldOrder`), shared dictionaries (`Shape::Dict`), row bounds (`Evidence::RowBound` / `FileRows`), and snapshot-verified candidate indexes (`Evidence::Index`) all feed one lattice. Evidence can arrive in any order and only narrows what is possible:

- Rows are dropped once the filter cannot be true.
- The filter is skipped once it can only be true.
- Output columns start for a segment once every row in that segment is decided.
- Complete statistics can answer eligible aggregates without decoding data pages.

### Prices

Scandal compares optional work in one unit: time ([`crates/scandal-next/src/execution/evaluation/scheduler/price.rs`](crates/scandal-next/src/execution/evaluation/scheduler/price.rs), [`finish.rs`](crates/scandal-next/src/execution/evaluation/scheduler/finish.rs)). `Link` ([`crates/scandal-next-core/src/link.rs`](crates/scandal-next-core/src/link.rs)) fits round-trip latency and transfer bandwidth live from host-supplied nanosecond timestamps, replacing the initial `LinkEstimate` after a few reads.

The same cost model orders exact filter conjuncts, decides whether to fetch optional evidence (zone maps, page indexes, Bloom filters, dictionary entry tables), chooses coarse versus refined layouts, and gates read-ahead. Speculative reads wait for memory; decoding waits for the decision.

### Host pulls reads

Scandal spawns no threads, tasks, or runtimes and performs no I/O. Hosts supply workers, storage, memory limits, and a monotonic nanosecond clock:

1. Each worker calls `Worker::step(now)` and gets `Output(Batch)`, `Continue`, `Idle`, or `Done`.
2. When a host can start a read, it calls `Scan::next_read(now)`. Only at that moment does Scandal drop cancelled needs, coalesce adjacent spans of the same object revision, charge memory, and hand back a `Read` token. Nothing sits formed in an outbox queue.
3. The host completes each `Read` once with bytes or an error (`complete` / `complete_timed`). Dropping a `Read` returns still-wanted spans to the queue.
4. `Memory` enforces a soft budget shared across scans in a host pool. The earliest unfinished delivery and its dependencies can always borrow so scans do not deadlock.
5. `values::Store` ([`crates/scandal-next/src/values.rs`](crates/scandal-next/src/values.rs)) caches reusable keyed metadata (footers, page indexes, dictionaries, delete pages) across scans under one evictable budget.

For point lookups and shuffled training epochs, `Gather` ([`crates/scandal-next/src/gather/`](crates/scandal-next/src/gather/), feature `gather`) uses the same plans, memory bank, and pull-read protocol to fetch arbitrary batches of physical row positions while sharing decodes across overlapping requests.

## What is supported today

### Formats

Hosts take an explicit `Formats` list ([`crates/scandal-next-formats`](crates/scandal-next-formats)). The default list ships Arrow IPC, Lance, Parquet, and Vortex; an embedding program can extend it with its own `Format` readers.

| Format | Crate | Supported today | Current limits |
| --- | --- | --- | --- |
| **Parquet** | [`scandal-next-parquet`](crates/scandal-next-parquet) | V1 and V2 pages; page-by-page decoding for `PLAIN`, `RLE_DICTIONARY`, `PLAIN_DICTIONARY` (`PLAIN` for `Bool`), plus whole-chunk Arrow `ArrayReader` fallback for `DELTA_*`, `BYTE_STREAM_SPLIT`, and other flat encodings; uncompressed, Snappy, Zstd, LZ4 / LZ4_RAW, Gzip, Brotli; lazy footer parsing preserving exact min/max flags; Iceberg field IDs; row-group stats; Page Offset and Column Index refinement; Bloom filters (`Membership`); `sorting_columns` (`Sorted`); shared `ColumnPlan::dict`; nested `Struct`, `List`, `LargeList`, `Map` (`ColumnPlan::list` splitting for flat scalar lists); leaf projection (`open_projected`). | Rejects encrypted footers, external `file_path` chunks, byte ranges over 4 GiB, and nested column promotion. No shredded Variant path pruning. |
| **Vortex** | [`scandal-next-vortex`](crates/scandal-next-vortex) | `Struct`, `Flat`, `Chunked`, `Zoned`, `Dict`, `List`, `vortex.listview`, `LegacyStats`, and `Indexed` layouts; 64-byte aligned reads; per-encoding cut classification (`Cuts::Anywhere` vs `Cuts::Whole` for frame compression such as Zstd); file-level stats and partials (including `IsSorted` and exact `Sum`) plus zoned maps; cross-scan `Store` caching. | Rejects unknown layouts, non-struct table roots, and structs stored directly in a `vortex.flat` layout. |
| **Lance files** | [`scandal-next-lance`](crates/scandal-next-lance) | V2.1 and V2.2 structural files; `MiniBlock` (chunk index refinement, `block_end`, and per-page `ColumnPlan::dict`), `FullZip` (fixed and variable-width per-row refinement), and `Constant` layouts; primitives, booleans, strings, binaries, `FixedSizeBinary`, `FixedSizeList` vectors, and single-level nested `Struct`/`List`/`LargeList` (two layers total); `with_physical_columns`, tail byte retention, and cross-scan metadata caching. | Rejects V1, V2.0 legacy pages, V2.3 planar pages, `BlobLayout`, and nesting deeper than two layers. No min/max zone maps outside `Constant` layouts. |
| **Lance tables** | [`scandal-next-lance-table`](crates/scandal-next-lance-table) | Pinned V1/V2 manifests by latest or explicit version; lazy multi-file fragments mapped by field ID, supporting any registered file format (selected by extension, defaulting to Lance when extensionless) including mixed formats in one table; flat schema evolution (renames, added nullable columns, nullability changes); Roaring bitmap and Arrow IPC array deletion files with exact delete-count evidence; file-local deletes hide positions across sibling files. | Flat schemas only (nested table schemas rejected). Rejects fragment overlays, external `base_id`, and missing required columns. |
| **Iceberg** | [`scandal-next-iceberg`](crates/scandal-next-iceberg) | v2 and v3 snapshots by current, snapshot ID, ref, or timestamp; data files in any registered format (Parquet, Vortex, Lance, Arrow IPC by default, plus custom formats via `Formats`), looked up by the manifest’s format name; manifest-list and file-level pruning for `identity`, `truncate`, `year`/`month`/`day`/`hour`, and `bucket` (Murmur3 `Membership`); field-ID and `schema.name-mapping.default` schema evolution, scalar defaults, and exact numeric/decimal widening; Parquet position deletes (shared and page-index pruned) and v3 Puffin deletion vectors with manifest delete counts for zero-I/O `COUNT(*)` over dense formats. | Position delete files use Parquet. Rejects equality deletes and nested default constants. Files without embedded Iceberg field IDs require `schema.name-mapping.default` unless schema history has unambiguous consecutive IDs. No row-lineage columns or bundled catalog client (opens a metadata file or table directory). |
| **DuckDB files** | [`scandal-next-duckdb`](crates/scandal-next-duckdb) | Flat tables (`table` or `schema.table`) in checkpointed `.duckdb` files; uncompressed (including overflow string chains), RLE, bitpacking, dictionary, FSST, ALP, ALPRD, Roaring, DictFSST, and Zstd strings/blobs; separate validity plans, `ColumnPlan::dict`, catalog and segment zone maps, row-group deletes, and shared block deduplication. | Flat columns only (nested columns rejected). Refuses uncheckpointed `.duckdb.wal` files. No encrypted databases. |
| **Arrow IPC** | [`scandal-next-arrow`](crates/scandal-next-arrow) | Little-endian IPC files; uncompressed, `LZ4_FRAME`, and `ZSTD` body buffers; separate validity plans and `null_count` evidence; `Struct`, `List`, `LargeList`, `ListView`, `LargeListView`, `FixedSizeList` (flat child), flat `Dictionary` (with delta dictionaries), and flat extension types. | Rejects big-endian IPC, `Map`, `RunEndEncoded`, `Union`, and nested extension types. No min/max statistics. |

### Hosts

| Host | Crate | SQL functions & Rust entry points | Pushdowns & features today | Current limits |
| --- | --- | --- | --- | --- |
| **Apache DataFusion** (56) | [`scandal-next-datafusion`](crates/scandal-next-datafusion) | `register_table_functions(&ctx)?` (or `register_table_functions_with(&ctx, formats)?`) installs `next_parquet(path)`, `next_vortex(path)`, `next_arrow(path)`, `next_lance_file(path)`, `next_duckdb(path, table)`, `next_iceberg(path [, snapshot_id \| ref \| 'timestamp', epoch_ms])`, `next_lance(path [, version])`, plus `next_<format>(path)` for added readers. `NextTable` (`open`, `open_with_store`, `open_in`, `open_in_with_formats`, `open_in_with_store`, `open_partitioned`, `iceberg`, `iceberg_with_formats`, `lance`, `lance_with_formats`, `with_position`, `take`) + `register_rules`. | Exact and fallible-guarded filters, dynamic join filters with deferred probe fan-in, column and computed projections, scalar and grouped aggregates (`COUNT(DISTINCT)`, left-join right-side count preaggregation), Top-N (including expression keys), single-partition `LIMIT`, `UNNEST`, directories/globs/`object_store` URLs (with `If-Match`/version checks on `object_store` reads), union-by-name listings, cross-scan `Store`, cardinality/column stats, physical-position `Take` (`Gather`) and `PositionJoin`, cancellation. | No `FileFormatFactory` / `CREATE EXTERNAL TABLE`. Convenience methods `open`, `open_with_store`, `open_in_with_store`, and `open_partitioned` use `defaults()` directly (use `*_with_formats` for custom formats). No nested struct subfield projection pushdown. Soft memory bank (no `MemoryReservation`). SQL UDTFs require a multi-thread Tokio runtime and do not expose Hive/`filename`/`allow_empty` options (`open_partitioned` is Rust-only). |
| **DuckDB** (v2.0) | [`scandal-duckdb`](crates/scandal-duckdb) | `scandal_duckdb::initialize(&db)` / `DatabaseRef::register_next_formats` (or `register_next_formats_with(session, formats)`) installs `next_parquet`, `next_vortex`, `next_arrow`, `next_lance_file`, `next_duckdb`, `next_iceberg`, `next_lance` (plus `next_<format>` for added readers); `next_revision_*` and `next_take_*` for every registered `next_*` function except `next_lance`. | Static, complex, and struct-extract filters; dynamic join prefix-range filters; computed projections and nested struct subfield projection; scalar, grouped, and `DISTINCT` aggregates plus metadata-only fast path; Top-N (column keys); `LIMIT`; `UNNEST`; late materialization (`file_row_number`) and `next_take_*` (`Gather`); DuckDB `FileSystem` (inline local reads on worker threads, remote reads on DuckDB `AsyncPool`); `filename`, `hive_partitioning`, `allow_empty`, `union_by_name`, and shared `Store` on all registered single-table file functions; `EXPLAIN ANALYZE` counters; query interrupts. | No progress bar (`progress()` returns `-1.0`). `next_lance` has no `next_take`/`next_revision`, list-of-paths, or `position`/`revision` options. `next_duckdb` and `next_iceberg` have no `filename`/Hive/`allow_empty`/`union_by_name` or shared `Store`. `next_take_*` runs synchronously. No Bloom table filter pushdown. Top-N skips computed sort keys and dynamic-filter queries. SQL and separately loaded extensions cannot add Rust formats at runtime. |

## What is not there yet

- **Writes and compaction.** Scandal is read-only. Sorted-run merge and compaction are out of scope.
- **Sorted streaming key probes.** Point lookups by position (`Gather`) and static/dynamic `IN` set predicates exist in `scandal-next`; streaming sorted-key semi/anti-joins do not.
- **Distributed split planner.** `Query::rows` restricts a scan to a row set, but there is no serializable split descriptor protocol yet.
- **C ABI / FFI.** No `scandal-next` C bindings yet.
- **Reverse physical scans.** Forward order and Top-N zone visit order only.
- **Additional format and storage features:** file/footer encryption, Iceberg equality deletes, Parquet shredded Variant, Lance V2.0/V2.3/Blob and nested Lance table manifests, per-range remote conditional `If-Match` checks in DuckDB’s `FileSystem` bridge, strict hard memory limits, and GPU/device buffer placement.
- **Hudi and Postgres connectors.** Not present.

## Results

Elapsed time speedup over each engine’s existing reader (geometric mean per suite, SF10 or larger, 8 workers, all answers verified equal; higher is faster):

| Engine & Format | TPC-H SF10 | ClickBench | TPC-DS SF10 |
| --- | ---: | ---: | ---: |
| DataFusion Parquet | pending | pending | pending |
| DataFusion Vortex | pending | pending | pending |
| DataFusion Lance | pending | pending | pending |
| DuckDB Parquet | pending | pending | pending |
| DuckDB Vortex | pending | pending | pending |
| DuckDB Lance | pending | pending | pending |

Code size (lines of Rust excluding tests, blank lines, and comments; format adapters use existing decoding libraries—see [`docs/next/FORMATS.md`](docs/next/FORMATS.md#size-of-existing-readers) for the full breakdown):

- **Core engine** (`scandal-next-core`, `scandal-next`, `scandal-next-list`, `scandal-next-formats`): 22.3k
- **Format adapters:** Arrow IPC 0.7k, Vortex 1.1k, Iceberg 1.3k, DuckDB files 1.3k, Lance (files + table) 2.6k, Parquet 4.4k
- **Host adapters:** DataFusion 4.0k; DuckDB `next_*` integration 1.8k Rust + 2.5k C++ (sharing DuckDB bindings and vector exporters with the extension crate)

## How to try it

### Prerequisites

- **Rust 1.95+** (Edition 2024; [`rust-toolchain.toml`](rust-toolchain.toml) pins `1.100.0`).
- **`protoc`** (`protobuf-compiler` on Debian/Ubuntu), required to build the Lance crates.
- **DuckDB CLI** (`DUCKDB_BIN` or `duckdb` on `PATH`) for `.duckdb` format tests.
- **C++20 compiler, `cmake`, and `ninja`** for the standalone `crates/scandal-duckdb` extension (which downloads prebuilt DuckDB v2.0.0 by default).

### Query files in DataFusion

Register Scandal’s physical rules and SQL table functions on a multi-thread Tokio runtime:

```rust
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use scandal_next_datafusion::{register_rules, register_table_functions};

#[tokio::main]
async fn main() -> datafusion::common::Result<()> {
    let state = register_rules(SessionStateBuilder::new().with_default_features()).build();
    let ctx = SessionContext::new_with_state(state);
    register_table_functions(&ctx)?;

    let df = ctx
        .sql("SELECT COUNT(*) FROM next_parquet('data/lineitem.parquet') WHERE l_quantity < 24")
        .await?;
    df.show().await?;
    Ok(())
}
```

The other default DataFusion SQL functions follow the same pattern:

```sql
SELECT * FROM next_vortex('data/hits.vortex') LIMIT 10;
SELECT * FROM next_lance('data/lance_dataset', 4);
SELECT * FROM next_iceberg('data/iceberg_table');
SELECT * FROM next_duckdb('data/tpch.duckdb', 'lineitem') LIMIT 10;
SELECT * FROM next_arrow('data/events.arrow') LIMIT 10;
SELECT * FROM next_lance_file('data/fragment.lance') LIMIT 10;
```

For shuffled point lookups in DataFusion, see [`crates/scandal-next-datafusion/examples/epoch.rs`](crates/scandal-next-datafusion/examples/epoch.rs):

```bash
cargo run -p scandal-next-datafusion --release --example epoch -- data/lineitem.parquet 6001215
```

To compare SQL queries across DataFusion’s native readers and Scandal, use [`crates/scandal-next-datafusion/examples/compare.rs`](crates/scandal-next-datafusion/examples/compare.rs):

```bash
cargo run -p scandal-next-datafusion --release --example compare -- \
    crates/scandal-next-datafusion/examples/queries/tpch.sql \
    lineitem=data/lineitem.parquet --partitions 8 --engines df,cursor
```

### Query files in DuckDB

Open a DuckDB database and register Scandal’s extension functions via `scandal_duckdb::initialize`:

```rust
use scandal_duckdb::Database;

fn main() -> vortex_error::VortexResult<()> {
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;

    for chunk in conn.query("SELECT COUNT(*) FROM next_parquet('data/*.parquet')")? {
        println!("{} rows", chunk.len());
    }
    Ok(())
}
```

SQL examples across the default DuckDB functions:

```sql
SELECT COUNT(*) FROM next_parquet('data/*.parquet', hive_partitioning := true);
SELECT * FROM next_vortex('data/hits.vortex', filename := true) LIMIT 10;
SELECT * FROM next_lance('data/lance_dataset', version := 4);
SELECT * FROM next_iceberg('data/iceberg_table', ref := 'main');
SELECT * FROM next_duckdb('data/tpch.duckdb', 'lineitem') LIMIT 10;
SELECT * FROM next_arrow('data/events.arrow') LIMIT 10;
SELECT * FROM next_lance_file('data/fragment.lance') LIMIT 10;

-- Late materialization by physical position
CREATE TABLE hits AS
  SELECT pos FROM next_parquet('data/lineitem.parquet', position := 'pos')
  WHERE l_orderkey = 1;
SELECT * FROM next_take_parquet(
  'data/lineitem.parquet',
  (SELECT pos FROM hits),
  position := 'pos'
);
```

To run the DuckDB comparison harness (requires `VORTEX_BENCH_DIR` pointing at `vortex-bench` for SQL queries):

```bash
VORTEX_BENCH_DIR=/path/to/vortex/vortex-bench \
cargo run --manifest-path crates/scandal-duckdb/Cargo.toml --release \
    --example duckdb_native_suites -- tpch 8 3 /path/to/tpch-dir
```

### Run tests

```bash
# Core engine and format crates
cargo test -p scandal-next-core
cargo test -p scandal-next --all-features
cargo test -p scandal-next-parquet -p scandal-next-vortex -p scandal-next-iceberg -p scandal-next-arrow -p scandal-next-lance -p scandal-next-lance-table -p scandal-next-duckdb -p scandal-next-tablet

# DataFusion host integration
cargo test -p scandal-next-datafusion --all-features

# Loom concurrency models
CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg loom" cargo test -p scandal-next-core --features loom --lib loom_
CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg loom" cargo test -p scandal-next --features loom --lib loom_

# DuckDB extension (separate Cargo workspace)
cargo test --manifest-path crates/scandal-duckdb/Cargo.toml
```

## How to add a format or a host

### Adding a format

See [`docs/next/FORMATS.md`](docs/next/FORMATS.md) for the complete format author guide. It walks through the smallest working reader in the workspace ([`crates/scandal-next-tablet`](crates/scandal-next-tablet)), lists what is required versus optional and what each optional piece buys, explains how to test a reader with `scandal_next::audit` and scan tests, shows how to register a reader in DataFusion, DuckDB, Iceberg, and Lance tables, and gives the non-test line counts of every existing reader.

### Adding a host

A host bridges Scandal’s sans-I/O state machine to its own execution model and storage layer:

1. **Load footers** with `scandal_next::seam::Load` using the same pull-read loop (`Load::step`, `Load::next_read`) and an optional shared `Memory` bank and `values::Store`.
2. **Bind a query** into `scandal_next::scan::Query` (`rows`, `filter`, `emit`, `ordered`, `wanted`) and `Config` (`session`, `workers`, `batch_rows`, `reads`, `objects`, `store`, `clock`, `bank`/`memory`, `link`, and wake callbacks `notify`, `ring`, `reader`).
3. **Open and drive the scan** with `Scan::open(plan, query, config)`:
   - Create up to `Config.workers` handles via `scan.worker()`.
   - Latch notifications, call `worker.step(now)`, and handle `Progress::{Output, Continue, Idle, Done}`.
   - Whenever storage capacity is free (and after steps/landings), pull reads via `scan.next_read(now)` (optionally coordinated with `ReaderQueue`) and call `read.complete_timed(sent, now, result)` when bytes arrive.
4. **Push down host operators** via host optimizer rules that recognize shapes (aggregates, Top-N, unnest, dynamic filters, position joins) and hand them to Scandal without pricing them in the adapter.

Reference host implementations:

- **Tokio / DataFusion:** [`crates/scandal-next-datafusion/src/host.rs`](crates/scandal-next-datafusion/src/host.rs) (partitions share one `Scan`; local reads run on blocking workers with handle reuse; remote reads use `object_store`).
- **DuckDB worker pool + async pool:** [`crates/scandal-duckdb/adapter/src/table_scan/next.rs`](crates/scandal-duckdb/adapter/src/table_scan/next.rs) (local reads inline on pipeline workers; remote reads on DuckDB `AsyncPool`).

## Workspace layout

| Layer | Crate | Role |
| --- | --- | --- |
| **Core** | [`scandal-next-core`](crates/scandal-next-core) | `no_std` + `alloc` scheduling primitives (`Cursor`, `Partition`, `Slot`, `Memory`, `Link`, `Ask`) |
| **Core** | [`scandal-next`](crates/scandal-next) | Sans-I/O scan engine (`Plan`, `Format`/`Formats`, evidence lattice, cost model, pull-read `Driver`, `Scan`, `Gather`, `seam::Load`, `values::Store`, `audit`) |
| **Core** | [`scandal-next-list`](crates/scandal-next-list) | Pure list/list-view offset mapping, element-predicate facts, and `UNNEST` policy kernel |
| **Core** | [`scandal-next-formats`](crates/scandal-next-formats) | Default `Formats` list and SQL function naming shared by DataFusion and DuckDB |
| **Formats** | [`scandal-next-parquet`](crates/scandal-next-parquet) | Parquet file lowerer |
| **Formats** | [`scandal-next-vortex`](crates/scandal-next-vortex) | Vortex file lowerer |
| **Formats** | [`scandal-next-lance`](crates/scandal-next-lance) | Lance V2.1/V2.2 file lowerer |
| **Formats** | [`scandal-next-lance-table`](crates/scandal-next-lance-table) | Lance manifest, fragment, and deletion-vector table layer |
| **Formats** | [`scandal-next-iceberg`](crates/scandal-next-iceberg) | Iceberg v2/v3 snapshot, manifest pruning, and delete layer |
| **Formats** | [`scandal-next-duckdb`](crates/scandal-next-duckdb) | Pure-Rust checkpointed `.duckdb` table lowerer |
| **Formats** | [`scandal-next-arrow`](crates/scandal-next-arrow) | Arrow IPC file lowerer |
| **Reference** | [`scandal-next-tablet`](crates/scandal-next-tablet), [`scandal-next-toy`](crates/scandal-next-toy) | Small reference formats for testing and format authoring |
| **Hosts** | [`scandal-next-datafusion`](crates/scandal-next-datafusion) | DataFusion 56 `TableProvider`, SQL functions, physical rules, and `Take` |
| **Hosts** | [`scandal-duckdb`](crates/scandal-duckdb) | Standalone DuckDB v2.0 extension and C++/Rust adapter (`next_*` table and take functions) |
| **Benchmarks** | [`scandal-next-compare`](crates/scandal-next-compare) | Paired scan and simulated object-store comparison harness |

## Documentation

- [`docs/next/FORMATS.md`](docs/next/FORMATS.md) — Format author guide: walkthrough, required vs. optional hooks, testing, host registration, table binding, combining sources, and reader sizes.
- [`docs/next/DESIGN.md`](docs/next/DESIGN.md) — Engine architecture: plans, scheduling, evidence, pull-reads, memory, positions, and host bindings.
- [`docs/next/MAP.md`](docs/next/MAP.md) — Codebase map of every core concept, its module, and approximate line count.
- [`docs/next/owner.md`](docs/next/owner.md) — Design requirements that changes are checked against.

## License

Licensed under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0).
