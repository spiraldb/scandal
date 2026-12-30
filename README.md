# ScanDAL

ScanDAL, the **scan**ning **d**ata **a**ccess **l**ayer, is [Vortex](https://github.com/vortex-data/vortex)’s sans-I/O columnar scan engine.

Many people know Vortex as a file format. Really, Vortex has always been a framework for late-materialized compute over compressed columnar data; the file format exists to use all of its features.

Query engines put a lot of effort into joins and optimizers, yet table scanning — the interplay between I/O and CPU work — has a large impact on query performance. And very little of what makes a columnar scan fast is specific to one file format: zone-map and Bloom pruning, predicate reordering, dictionary and list pushdown, late materialization, range coalescing, dynamic filter feedback, and read-ahead bounded by memory.

Normally those tricks get rebuilt for every engine and format pair (N × M), and secondary readers in each engine end up missing most of them. ScanDAL puts one sans-I/O scan core in the middle (N + M):

- **Formats** describe physical layout, dependencies, available evidence, legal split points, and pure synchronous decoding.
- **Hosts** supply workers or async tasks, run the requested reads through their own storage layer, share a memory budget, lower expressions, and push down every operator they can.
- **Table formats compose over file formats.** Delta Lake, Iceberg and Lance tables open data files through the same `Formats` registry — which means you can read Vortex files inside an Iceberg table (or mix formats in one table) through the same engine.

The engine lives in `crates/scandal` and `crates/scandal-core`, with format readers and host adapters alongside them in `crates/` and `python/scandal`.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
  <img alt="ScanDAL architecture turning N by M bespoke readers into N + M adapters over one sans-I/O scan core" src="docs/assets/architecture-light.svg">
</picture>

## How it works

### Declarative plans, not imperative readers

A format lowers a file or table into an immutable, reusable `Plan` tree (`Concat`, `Struct`, `Leaf`, `Dict`, `List`, `Validity`, `Deletes`, `Unopened`, `Packed`).

- Metadata parsing lives in pure synchronous `Cell<T>` recipes over byte `Span`s and other cells. A cell returns a value or asks for more inputs; it never touches a socket or a clock.
- A `Leaf` pairs a one-time `open` step with a `Codec` that decodes selected rows across adjacent leaves and declares whether cuts inside a page are cheap (`Cuts::Anywhere`) or must decode whole (`Cuts::Whole`), with optional skippable block boundaries.
- Coarse nodes can attach finer page layouts with `with_refine`. ScanDAL fetches a page index only when the cost model predicts refining beats reading the coarse chunk.
- Deletes, separate validity bitmaps, dictionaries, and lists are first-class plan nodes rather than opaque blobs inside a decoder. `Plan::concat` combines same-schema plans from different sources (for example, an Iceberg snapshot, in-memory resident columns, and host-served byte buffers) into one scan.

### Filters, pruning, and indexes as one evidence lattice

For each filtered column, runs of rows track what values remain possible: lower and upper bounds, dictionary vocabularies, nulls, and NaNs, respecting SQL three-valued logic, enclosing validity, and deletes.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/evidence-lattice-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/evidence-lattice-light.svg">
  <img alt="Evidence lattice and time-based cost model turning zone maps, Bloom filters, dictionaries, sort order, and dynamic advice into per-segment decisions" src="docs/assets/evidence-lattice-light.svg">
</picture>

Zone maps, page indexes, Bloom filters and hash buckets, sort order, shared dictionaries, snapshot-verified candidate indexes, and monotone dynamic advice (join bounds, Top-N cutoffs) all meet in one lattice in any order:

- **Proven false:** drop the rows and withdraw pending reads before decoding.
- **Proven true:** skip the exact filter and start output columns (or answer eligible aggregates directly from exact statistics).
- **Still unresolved:** run the cheapest remaining proof or exact test. Output columns for a segment start once every row in that segment is decided.

### One cost model, one unit: time

ScanDAL compares optional work in nanoseconds. `Link` fits round-trip latency and transfer bandwidth online from host-supplied nanosecond timestamps, replacing its initial `LinkEstimate` after a few reads.

One cost model drives every optional decision: ordering filter conjuncts (while keeping fallible expressions behind their guards), deciding whether to fetch optional evidence such as Bloom filters or dictionary entry tables, choosing coarse versus refined page grids, and gating speculative read-ahead under the memory budget. Bytes may be fetched ahead when link slack and memory allow; decoding waits for the decision.

### Sans-I/O execution and host-pulled reads

ScanDAL spawns no threads, tasks, or runtimes and performs no I/O. Hosts supply workers, storage, a monotonic nanosecond clock, and a soft memory budget.

```mermaid
sequenceDiagram
    participant W as Host worker(s)
    participant S as Scan (sans-I/O)
    participant IO as Host storage
    W->>S: worker.step(now)
    S-->>W: Continue / Output(Batch) / Idle / Done
    Note over W,IO: When storage capacity is free
    IO->>S: scan.next_read(now)
    Note over S: Drop cancelled needs, coalesce spans, charge Memory
    S-->>IO: Some(Read)
    IO->>S: read.complete_timed(sent, now, bytes)
    Note over S: Update Link, wake waiting workers
```

- **Late request formation:** pending needs stay weak until the host calls `Scan::next_read(now)`. Only then does ScanDAL drop obsolete needs, coalesce adjacent spans of the same object revision, charge memory, and hand out a `Read` token. Dropping a `Read` returns still-wanted spans to the queue.
- **Shared memory and metadata:** `Memory` enforces a soft budget shared across scans in a host pool; each scan can borrow for its earliest unfinished delivery and its dependencies so scans do not deadlock. `values::Store` caches reusable keyed metadata (footers, page indexes, dictionaries, delete pages) across scans under one evictable budget.
- **Random access and point lookups:** `Gather` uses the same plans, memory bank, and pull-read protocol to fetch arbitrary batches of physical row positions — for index lookups, late materialization, and shuffled training epochs — while sharing block decodes across overlapping requests.

See [`docs/DESIGN.md`](docs/DESIGN.md) for the full architecture and [`docs/MAP.md`](docs/MAP.md) for a module-by-module reading guide.

## What works today

### File and table formats

Applications choose file and table readers in one `scandal::format::Formats` registry. For example, `Formats::new().file(Parquet).table(Iceberg)` enables Parquet files and Iceberg tables backed by Parquet. The [executable bundle](crates/scandal-formats) includes Arrow IPC, DuckDB, Lance, Parquet and Vortex files plus Delta Lake, Iceberg and Lance tables. A DuckDB file requires a table name, so automatic extension matching skips it.

| Format | Crate | Supported today | Current limits |
| --- | --- | --- | --- |
| **Parquet** | [`scandal-parquet`](crates/scandal-parquet) | V1/V2 pages; typed page-by-page decoding (`PLAIN`, `RLE_DICTIONARY`, `PLAIN_DICTIONARY`, including direct typed output and deferred dictionary expansion) plus Arrow fallback for `DELTA_*`, `BYTE_STREAM_SPLIT`, etc.; Snappy, Zstd, LZ4, Gzip, Brotli; lazy footers; recursive field IDs and type promotion; row-group stats; Page Offset/Column Index refinement; Bloom filters; `sorting_columns`; shared dicts; nested `Struct`, `List`, `LargeList`, `Map`, and `arrow.parquet.variant`. | No encrypted footers, external `file_path` chunks, byte ranges over 4 GiB, or shredded Variant path pruning. |
| **Vortex** | [`scandal-vortex`](crates/scandal-vortex) | `Struct`, `Flat`, `Chunked`, `Zoned`, `Dict`, `List`, `vortex.listview`, `LegacyStats`, `Indexed`; 64-byte aligned reads; per-encoding cut classification; file-level stats (including `IsSorted`, exact `Sum`) and zoned maps; cross-scan `Store` caching. | Rejects unknown layouts, non-struct table roots, and structs stored directly in a `vortex.flat` layout. |
| **Lance files** | [`scandal-lance-file`](crates/scandal-lance-file) | V2.1 and V2.2 structural files; `MiniBlock` (chunk index refinement, `block_end`, per-page dicts), `FullZip`, `Constant`, and flat `BlobLayout`; primitives, strings, binaries, `FixedSizeBinary`, `FixedSizeList` vectors, and nested `Struct`/`List`/`LargeList`/`FixedSizeList`/`Map` with subfield validity; `with_physical_columns`, `with_physical_fields`, tail retention, `Store` caching. | Rejects V1, V2.0, and V2.3 planar pages. `BlobLayout` supports flat binary columns only. No min/max zone maps outside `Constant`. |
| **Delta Lake** | [`scandal-delta`](crates/scandal-delta) | Latest, version or timestamp snapshots. Classic, multipart and v2 checkpoints, partition and file pruning, recursive mapping by physical name or ID, type widening, inline and external deletion vectors, metadata-only row counts. | Requires the registered Parquet reader. |
| **Lance tables** | [`scandal-lance-table`](crates/scandal-lance-table) | Pinned V1/V2 manifests (latest or version); lazy multi-file fragments over any registered `FileFormat` (mixed formats supported); flat and nested schemas (`Struct`, `List`, `LargeList`, `FixedSizeList`, `Map`) with subfield reads across sibling files; schema evolution; Roaring and Arrow IPC deletion files with exact delete counts. | Rejects fragment overlays, external `base_id`, and missing required fields. |
| **Iceberg** | [`scandal-iceberg`](crates/scandal-iceberg) | v2 and v3 snapshots (current, ID, ref, timestamp); data files in **any registered `FileFormat`** (Parquet, Vortex, Lance, Arrow IPC, or custom); manifest and partition pruning (`identity`, `truncate`, `year`/`month`/`day`/`hour`, Murmur3 `bucket`); recursive evolution by field ID and `schema.name-mapping.default`, including initial defaults; registered position-delete readers and v3 Puffin deletion vectors; zero-I/O `COUNT(*)` over dense formats. | Rejects equality deletes. No row-lineage columns or bundled catalog client (opens a metadata file or table directory). |
| **DuckDB files** | [`scandal-duckdb-format`](crates/scandal-duckdb-format) | Flat tables in checkpointed `.duckdb` files; uncompressed, RLE, bitpacking, dictionary, FSST, ALP, ALPRD, Roaring, DictFSST, Zstd strings/blobs; separate validity, dicts, catalog/segment zone maps, row-group deletes, shared block dedup. | Flat columns only. Refuses uncheckpointed `.duckdb.wal` files. No encrypted databases. |
| **Arrow IPC** | [`scandal-arrow`](crates/scandal-arrow) | Little-endian IPC files; uncompressed, `LZ4_FRAME`, `ZSTD`; separate validity and `null_count`; `Struct`, `List`, `LargeList`, `ListView`, `LargeListView`, `FixedSizeList` (flat child), flat `Dictionary` (with deltas), flat extension types. | Rejects big-endian IPC, `Map`, `RunEndEncoded`, `Union`, and nested extension types. No min/max statistics. |

### Query engine hosts

ScanDAL only reads. The table below summarizes how to start with each host; see [`docs/HOSTS.md`](docs/HOSTS.md) for full architecture, pushdown boundaries, limits, and custom host integration.

| Host | How to start | Runs inside the scan | Main limits |
| --- | --- | --- | --- |
| **Apache DataFusion** (56) ([`scandal-datafusion`](crates/scandal-datafusion)) | `register_rules` and `register_table_functions` (`scandal_*` functions and `CREATE EXTERNAL TABLE ... STORED AS SCANDAL_*` registering existing files under a name), or `ScandalTable`. | Filters, join filters, projections, aggregates, Top-N, `LIMIT`/`OFFSET`, `UNNEST`, position joins, stats and order. | Soft `MemoryReservation` can overdraw; SQL functions require multi-thread Tokio and omit Hive/`filename` (use `CREATE EXTERNAL TABLE` or `open_partitioned`); no empty listings. |
| **DuckDB** (v2.0) ([`scandal-duckdb`](crates/scandal-duckdb)) | `scandal_duckdb::initialize(&db)` (`scandal_*`, `scandal_take_*`, `scandal_revision_*`) or `register_formats`. | Filters, join range/Bloom filters, projections, aggregates, Top-N, `LIMIT`, `UNNEST`, position joins, stats and insertion order. | Table formats take one location; `scandal_take_*` blocks its worker while waiting for a batch; no general sorted-output callback (TPC-DS Q17, Q25, Q29, Q72 Parquet join order). |
| **Python Polars** (2.2) ([`scandal-polars`](crates/scandal-polars), [package](python/scandal)) | `scandal.scan_*` (`LazyFrame`), plus `scandal.collect`, `StreamingEngine`, or `InMemoryEngine`. | Projections, typed filters, prefix limits, automatic Top-N; opt-in aggregates, `explode`, slices, semi-join bounds and literal `gather`. | Polars passes no runtime join filters to scans; float/decimal sums, ordered grouping and general joins stay in Polars; no planner statistics callback. |

### What is missing or out of scope

- **Sorted streaming key probes.** Point lookups by position (`Gather`) and static/dynamic `IN` predicates exist; streaming sorted-key semi/anti-joins do not.
- **Reverse physical scans.** Forward order and Top-N zone visit order only.
- **Other format and runtime gaps:** file/footer encryption, Iceberg equality deletes, Parquet shredded Variant path pruning, Lance V2.0/V2.3 pages, per-range remote `If-Match` checks in DuckDB’s `FileSystem` bridge, hard memory enforcement, and GPU/device buffer placement.
- **Not present:** Hudi reader, Postgres connector.

## Results and footprint

### Benchmarks

Elapsed wall-time speedup over each engine’s existing reader (geometric mean per suite or table, 8 workers, all answers verified equal; higher is faster, within ±3% is parity). Object-store numbers use a local simulated store (30 ms latency and 100 MiB/s per request); ScanDAL has not been measured on a real cloud store.

<!-- BEGIN:BENCHMARKS -->
| Engine & Format | TPC-H SF10 | ClickBench | TPC-DS SF10 |
| --- | ---: | ---: | ---: |
| DataFusion Parquet | 1.29× | 1.45× | 1.69× |
| DataFusion Vortex | 1.37× | 1.71× | 1.40× |
| DataFusion Lance | 3.44× | not measured | not measured |
| DuckDB Parquet | 1.09× | 1.31× | 1.17× |
| DuckDB Vortex | 1.48× | 1.41× | 1.51× |
| DuckDB Lance | 1.65× | not measured | not measured |

#### Polars (Parquet)

| Engine | TPC-H SF10 (local) | TPC-H SF10 (simulated object store) | ClickBench | TPC-DS SF10 |
| --- | ---: | ---: | ---: | ---: |
| Polars Parquet | 0.76× | 0.98× | not measured | not measured |

#### Iceberg (DataFusion vs Apache Iceberg Rust)

| Table | Local | Simulated object store |
| --- | ---: | ---: |
| ClickBench, 100M rows | 6.73× | 4.10× |
| TPC-H SF10 | 10.31× | 4.35× |
| TPC-H SF10, partitioned by month | 8.18× | 3.53× |

#### Delta (DataFusion vs delta-rs)

| Table | Local | Simulated object store |
| --- | ---: | ---: |
| TPC-H SF10 | 2.92× | 4.62× |
<!-- END:BENCHMARKS -->

Slow cases include TPC-DS Q72, Q17, Q25 and Q29 on DuckDB Parquet, from join orders DuckDB picks with ScanDAL’s estimates, Q72 and Q88 on DuckDB Vortex, and Polars’ streaming engine locally, where ScanDAL is slower on average. Full per-query wall and CPU times, methodology notes, and slower queries are in [`docs/reference/benchmarks.md`](docs/reference/benchmarks.md).

### Code size

The engine contains **39,639** production Rust lines (**36,428** in `scandal` and **3,211** in `scandal-core`). The host adapters contain **10,151** lines for DataFusion, **19,587** for DuckDB, and **1,973** for Polars plus **278** for the Python package. Shared object storage and file code in `scandal-store` adds **1,011** lines. These counts exclude tests, generated bindings, blank lines and comments. See the [reader breakdown](docs/FORMATS.md#size-of-existing-readers) for the individual file and table formats.

## How to try it

### Prerequisites

- **Rust 1.95+** (Edition 2024; [`rust-toolchain.toml`](rust-toolchain.toml) pins `1.100.0`).
- **`protoc`** (`protobuf-compiler` on Debian/Ubuntu), required to build the Lance crates.
- **DuckDB CLI** (`DUCKDB_BIN` or `duckdb` on `PATH`) for `.duckdb` format tests.
- **C++20 compiler, `cmake`, and `ninja`** for the standalone `crates/scandal-duckdb` extension (which downloads prebuilt DuckDB v2.0.0 by default).

### Query files in DataFusion

Register ScanDAL’s optimizer rules, SQL table functions, and external table factories on a multi-thread Tokio runtime. ScanDAL only reads; `CREATE EXTERNAL TABLE` registers existing files under a name:

```rust
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use scandal::format::Formats;
use scandal_datafusion::{register_rules, register_table_functions};
use scandal_duckdb_format::DuckDb;
use scandal_parquet::Parquet;

#[tokio::main]
async fn main() -> datafusion::common::Result<()> {
    let state = register_rules(SessionStateBuilder::new().with_default_features()).build();
    let ctx = SessionContext::new_with_state(state);
    register_table_functions(&ctx, Formats::new().file(Parquet).file(DuckDb))?;

    ctx.sql(
        "CREATE EXTERNAL TABLE lineitem STORED AS SCANDAL_PARQUET LOCATION 'data/lineitem.parquet'",
    )
    .await?;
    let df = ctx
        .sql("SELECT COUNT(*) FROM lineitem WHERE l_quantity < 24")
        .await?;
    df.show().await?;
    Ok(())
}
```

Use `scandal_formats::defaults()` for the full set of SQL functions and `SCANDAL_*` external table formats:

```sql
CREATE EXTERNAL TABLE events STORED AS SCANDAL_PARQUET
  PARTITIONED BY (year INT)
  LOCATION 'data/events/'
  OPTIONS ('filename' 'path', 'position' 'pos');

SELECT * FROM scandal_vortex('data/hits.vortex') LIMIT 10;
SELECT * FROM scandal_iceberg('data/iceberg_table');          -- reads Parquet, Vortex, Lance, or Arrow IPC data files
SELECT * FROM scandal_delta('data/delta_table', 42);
SELECT * FROM scandal_lance('data/lance_dataset', 4);
SELECT * FROM scandal_duckdb('data/tpch.duckdb', 'lineitem') LIMIT 10;
SELECT * FROM scandal_arrow('data/events.arrow') LIMIT 10;
SELECT * FROM scandal_lance_file('data/fragment.lance') LIMIT 10;
```

Shuffled point lookups via `Gather` ([`examples/epoch.rs`](crates/scandal-datafusion/examples/epoch.rs)) and paired SQL comparisons against DataFusion’s native readers ([`examples/compare.rs`](crates/scandal-datafusion/examples/compare.rs)):

```bash
cargo run -p scandal-datafusion --release --example epoch -- data/lineitem.parquet 6001215

cargo run -p scandal-datafusion --release --example compare -- \
    crates/scandal-datafusion/examples/queries/tpch.sql \
    lineitem=data/lineitem.parquet --partitions 8 --engines df,scandal
```

### Query files in DuckDB

Open a DuckDB database and register the extension functions via `scandal_duckdb::initialize`:

```rust
use scandal_duckdb::Database;

fn main() -> vortex_error::VortexResult<()> {
    let db = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db)?;
    let conn = db.connect()?;

    conn.query(
        "COPY (SELECT COUNT(*) FROM scandal_parquet('data/*.parquet')) TO '/dev/stdout' (FORMAT csv)",
    )?;
    Ok(())
}
```

SQL examples across the shipped DuckDB functions:

```sql
SELECT COUNT(*) FROM scandal_parquet('data/*.parquet', hive_partitioning := true);
SELECT * FROM scandal_vortex('data/hits.vortex', filename := true) LIMIT 10;
SELECT * FROM scandal_iceberg('data/iceberg_table', ref := 'main');
SELECT * FROM scandal_delta('data/delta_table', version := 42);
SELECT * FROM scandal_lance('data/lance_dataset', version := 4, position := 'pos');
SELECT * FROM scandal_revision_lance('data/lance_dataset', version := 4);
SELECT * FROM scandal_duckdb('data/tpch.duckdb', 'lineitem') LIMIT 10;
SELECT * FROM scandal_arrow('data/events.arrow') LIMIT 10;
SELECT * FROM scandal_lance_file('data/fragment.lance') LIMIT 10;

-- Late materialization by physical position (inner equality joins on `pos` also use Gather)
CREATE TABLE hits AS
  SELECT pos FROM scandal_parquet('data/lineitem.parquet', position := 'pos')
  WHERE l_orderkey = 1;
SELECT * FROM scandal_take_parquet(
  'data/lineitem.parquet',
  (SELECT pos FROM hits),
  position := 'pos'
);
```

For a paired DuckDB comparison, [prepare the input tables](benchmarks/README.md)
and run

```bash
python3 benchmarks/build.py
python3 benchmarks/run.py --suite tpch --host duckdb --format parquet \
    --data data/tpch --workers 8 --queries Q6 --output duckdb.jsonl
```

### Query files in Python Polars

Build [`python/scandal`](python/scandal) with `maturin develop --release` in a virtual environment with Polars 2.2 installed. Ordinary `collect()` pushes column projection, typed filters, prefix limits, and sliced sorts (Top-N); `scandal.collect`, `scandal.StreamingEngine`, and `scandal.InMemoryEngine` enable the rest of the pushdowns:

```python
import polars as pl
import scandal

orders = scandal.scan_parquet("data/orders/*.parquet")
top = (
    orders.filter(pl.col("o_orderstatus") == "F")
    .sort("o_totalprice", "o_orderkey", descending=[True, False])
    .head(100)
    .collect(engine="streaming")
)

with pl.Config(engine_affinity=scandal.StreamingEngine()):
    recent = (
        orders.filter(pl.col("o_orderstatus") == "F")
        .group_by("o_custkey")
        .agg(pl.len(), pl.col("o_orderdate").max())
        .collect()
    )
```

Available functions are `scan_parquet`, `scan_vortex`, `scan_arrow`, `scan_lance_file`, `scan_lance`, `scan_delta`, `scan_iceberg`, and `scan_duckdb`. See [`python/scandal/README.md`](python/scandal/README.md).

### Run tests

```bash
# Core engine and format crates
cargo test -p scandal-core
cargo test -p scandal --all-features
cargo test -p scandal-parquet -p scandal-vortex -p scandal-iceberg -p scandal-delta -p scandal-arrow -p scandal-lance-file -p scandal-lance-table -p scandal-duckdb-format -p scandal-tablet

# DataFusion host integration
cargo test -p scandal-datafusion --all-features

# Loom concurrency models
CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg scandal_loom" cargo test -p scandal-core --features loom --lib loom_
CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg scandal_loom" cargo test -p scandal --features loom --lib loom_ -- values::models::

# DuckDB extension (separate Cargo workspace)
cargo test --manifest-path crates/scandal-duckdb/Cargo.toml
```

## Plug in a format or a host

- **Add a format:** [`docs/FORMATS.md`](docs/FORMATS.md) walks through the smallest complete reader in the workspace ([`scandal-tablet`](crates/scandal-tablet)), separates required hooks from optional optimizations (zone maps, membership filters, dictionaries, refinements, caching), explains how to audit a reader with `scandal::audit`, and shows how to register a reader in DataFusion, DuckDB, Iceberg, and Lance tables.
- **Add a host:** [`docs/HOSTS.md`](docs/HOSTS.md) walks through a minimal pull-read host loop, bind-time loading with `seam::Load`, shared `Memory` and `values::Store`, `Gather` random-access lookups, and pushing down host operators without pricing them in the adapter.

## A note on AI

I have long dreamt of this system. Vortex is an effort to build towards this system. But without AI a system that spans so many technical subjects, assembles them in interesting ways, and integrates with numerous query engines and file formats was simply going to take a very long time.

Working in a system like Vortex means making and merging incremental progress when I wasn’t even entirely sure of the end direction. The advances in AI this year have made it feasible to explore the space and build greenfield experiments at frankly absurd speed, allowing me to explore all sorts of competing architectural ideas that would previously have either taken me months, or I would have to opt for a direction without sufficient experimentation of the consequences.

So yes, the repo is AI authored. But without AI I don’t think it would be able to exist. I will try to keep the book as close to my ideas as possible, and ask you please to excuse the sloppy code while I continue to experiment and iterate toward the system I believe scandal can be.

* Nicholas Gates

## Workspace layout

| Layer | Crate | Role |
| --- | --- | --- |
| **Core** | [`scandal-core`](crates/scandal-core) | Row sets, scheduling primitives and communication between workers |
| **Core** | [`scandal`](crates/scandal) | Sans-I/O scan engine (`Plan`, `FileFormat`, `TableFormat`, `Formats`, `Lookup`, evidence lattice, cost model, pull-read `Scan`, `Gather`, `seam::Load`, `values::Store`, `audit`) |
| **Core** | [`scandal-list`](crates/scandal-list) | Pure list/list-view offset mapping, element-predicate facts, and `UNNEST` policy kernel |
| **Bundle** | [`scandal-formats`](crates/scandal-formats) | File and table readers for executables, examples and tests |
| **Formats** | [`scandal-parquet`](crates/scandal-parquet) | Parquet file lowerer |
| **Formats** | [`scandal-vortex`](crates/scandal-vortex) | Vortex file lowerer |
| **Formats** | [`scandal-lance-file`](crates/scandal-lance-file) | Lance V2.1/V2.2 file lowerer |
| **Formats** | [`scandal-lance-table`](crates/scandal-lance-table) | Lance manifest, fragment, and deletion-vector table layer |
| **Formats** | [`scandal-delta`](crates/scandal-delta) | Delta Lake log, checkpoint, and deletion-vector table layer |
| **Formats** | [`scandal-iceberg`](crates/scandal-iceberg) | Iceberg v2/v3 snapshot, manifest pruning, and delete layer |
| **Formats** | [`scandal-duckdb-format`](crates/scandal-duckdb-format) | Pure-Rust checkpointed `.duckdb` table lowerer |
| **Formats** | [`scandal-arrow`](crates/scandal-arrow) | Arrow IPC file lowerer |
| **Reference** | [`scandal-tablet`](crates/scandal-tablet), [`scandal-toy`](crates/scandal-toy) | Small reference formats for testing and format authoring |
| **Hosts** | [`scandal-datafusion`](crates/scandal-datafusion) | DataFusion 56 `TableProvider`, SQL functions, external table factories, optimizer rules, and `Take` |
| **Hosts** | [`scandal-duckdb`](crates/scandal-duckdb) | Standalone DuckDB v2.0 extension and C++/Rust adapter (`scandal_*` table, revision, and take functions) |
| **Hosts** | [`scandal-polars`](crates/scandal-polars), [`python/scandal`](python/scandal) | Polars 2.2 IO source, Python package (`scan_*`), and pushdown engines (`scandal.collect`, `StreamingEngine`, `InMemoryEngine`) |

## Documentation

- [`docs/DESIGN.md`](docs/DESIGN.md) — Architecture: declarative plans, evidence lattice, time-based cost model, scheduling, pull-reads, memory, positions, and host bindings.
- [`docs/FORMATS.md`](docs/FORMATS.md) — Format author guide: walkthrough, required vs. optional hooks, testing, host and table registration, combining sources, and reader sizes.
- [`docs/HOSTS.md`](docs/HOSTS.md) — Host integration guide: minimal pull-read loop, bind-time loading, `Gather`, pushdowns, and DataFusion / DuckDB / Polars reference.
- [`docs/MAP.md`](docs/MAP.md) — Codebase map: every core concept and its module.
- [`docs/TESTING.md`](docs/TESTING.md) — Testing guide: generators, simulator, fuzzing, contract suites, Loom models, and CI workflows.
- [`docs/BENCHMARKING.md`](docs/BENCHMARKING.md) — Benchmarking guide: `ab.py`, build profiles, measurement hygiene, suites, and website rendering.
- [`docs/REQUIREMENTS.md`](docs/REQUIREMENTS.md) — Design requirements that changes are checked against.

## License

Licensed under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0).
