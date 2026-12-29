# Host integration guide

A host bridges ScanDAL’s sans-I/O scan engine to a query engine, async runtime, or thread pool.

ScanDAL owns every scan decision — predicate ordering, pruning, refinement, read-ahead, range coalescing, concurrency sizing, and decode scheduling — the same way across every host and format. A host owns resources and query semantics:

- **Execution:** worker threads or async tasks that call `Worker::step(now)`.
- **Storage:** performing the byte-range reads returned by `Scan::next_read(now)` (and `Load::next_read` / `Gather::next_read`) and returning bytes or errors.
- **Time and memory:** a monotonic nanosecond clock (`fn() -> u64`) and an optional shared `Memory` bank + `values::Store`.
- **Expressions and pushdowns:** lowering host filters, projections, aggregates, Top-N, `LIMIT`, `UNNEST`, dynamic join filters, and position joins into ScanDAL without pricing them in the adapter.

## Minimal pull-read host

The smallest possible host runs on one thread against an in-memory byte slice. It binds a query into `scandal::scan::Query`, opens a `Scan`, steps one `Worker`, and services `Scan::next_read` whenever the worker goes `Idle`:

```rust
use std::sync::Arc;

use scandal::plan::FieldOrdinal;
use scandal::fields::Path;
use scandal::scan::{Config, LinkEstimate, Progress, Query, Scan, Wanted};
use scandal_tablet::{plan, schema};
use vortex_array::ArrayRef;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{col, gt, lit};

pub fn scan_in_memory(bytes: &[u8]) -> VortexResult<Vec<ArrayRef>> {
    let schema = schema();
    let query = Query {
        rows: None,
        ordered: true,
        wanted: Wanted::All,
        filter: Some(gt(col("id"), lit(100i64)).bind(&schema)?),
        emit: Path::project(&schema, vec![FieldOrdinal(0).into(), FieldOrdinal(2).into()])?,
    };

    let session = scandal::session::new_scan_session();
    let mut config = Config::new(session);
    config.link = LinkEstimate::LOCAL_DISK;

    let scan = Scan::open(Arc::new(plan(0, bytes.len() as u64)?), query, config)?;
    let mut worker = scan.worker();
    let mut batches = Vec::new();

    loop {
        match worker.step(|| 0)? {
            Progress::Output(batch) => batches.push(batch.array),
            Progress::Continue => {}
            Progress::Idle => {
                while let Some(read) = scan.next_read(0) {
                    let s = read.span();
                    let start = usize::try_from(s.offset)?;
                    let end = start + usize::try_from(s.len)?;
                    read.complete(0, Ok(ByteBuffer::copy_from(&bytes[start..end])));
                }
            }
            Progress::Done => break,
        }
    }
    Ok(batches)
}
```

A production multi-worker host keeps the same state transitions and adds four things: concurrent workers, asynchronous or pooled reads, wake notifications, and shared memory/metadata caches.

## Driving a concurrent scan

```mermaid
sequenceDiagram
    participant W as Worker seat
    participant S as Scan
    participant R as Reader task / pool
    W->>S: Latch wake, call worker.step(now)
    alt Output / Continue
        S-->>W: Output(Batch) or Continue
    else Idle
        S-->>W: Idle (wait on latched wake)
    end
    R->>S: Latch reader wake, call scan.next_read(now)
    alt Read ready
        S-->>R: Some(Read)
        Note over R: Perform byte-range I/O
        R->>S: read.complete_timed(sent, now, result)
        S-->>W: notify / ring(seat)
    else No read wanted yet
        S-->>R: None (wait until reader wake fires)
    end
```

1. **Bind-time loading (`seam::Load`):** Before `Scan::open`, open file footers or table manifests using `scandal::seam::Load` (or the synchronous helper `seam::load`). `Load` exposes the same `Read` token and charges physical bytes against the host’s shared `Memory` bank (`Load::with_bank`).
2. **Configure `Scan` (`Config`):**
   - `workers`: maximum number of live `Worker` handles (`scan.worker()`). Each handle occupies one seat.
   - `batch_rows`: target output batch size.
   - `reads`: upper bound on concurrent reads the host can support; ScanDAL chooses how many to keep in flight via `Scan::more_reads()` based on live `Link` measurements and queued work.
   - `objects`: `Sources` mapping local object numbers to names and revisions (`Object { name, revision }`).
   - `clock`: monotonic nanosecond clock (`fn() -> u64`) used to time reads and CPU turns.
   - `link`: initial `LinkEstimate` (`LOCAL_DISK` or `OBJECT_STORE`), replaced once completions arrive.
   - `bank` / `memory`: shared `Arc<Memory>` for a host memory pool, or a private byte limit.
   - `store`: optional shared `Arc<values::Store>` for cross-scan metadata caching.
   - `notify`, `ring`, `reader`: non-reentrant wake callbacks. Never call back into `Scan` from inside a wake callback.
3. **Step workers with latched wakes:** Latch the worker’s wake handle *before* calling `worker.step(now)`. Handle `Progress::Output(batch)`, `Progress::Continue`, `Progress::Idle` (park until the latched wake fires), and `Progress::Done`.
4. **Pull reads as late as possible:** Call `Scan::next_read(now)` only when a reader slot is actually ready to start I/O. Use `ReaderQueue::fill` and `Scan::more_reads()` to bound how many reader tasks are spawned. Only a `None` return from `next_read` arms the `reader` wake; recheck after steps and read completions.
5. **Complete or drop `Read` tokens:** Call `read.complete_timed(sent, now, result)` (or `read.complete(now, result)`) once per token so `Link` observes both latency and transfer bandwidth. Dropping an uncompleted `Read` returns still-needed spans to the queue and releases its memory charge.
6. **Cancellation and panics:** Dropping `Scan` cancels unfinished work; late `Read` completions are safe and accounted as abandoned bytes. If a host callback unwinds while inside the scan, ScanDAL closes the live scan before resuming unwinding.

## Memory, caching, and random access

- **Shared soft memory (`Memory`):** Key one `Arc<Memory>` per host pool (`Memory::shared(pool_id, limit)`). Each active scan client can overdraw for its earliest unfinished delivery and its dependencies so concurrent scans do not deadlock. Decoded arrays keep their charge through handoff; host buffers that outlive handoff are outside ScanDAL’s accounting, so limits are soft.
- **Cross-scan metadata store (`values::Store`):** Share one `Store` across scans to reuse parsed footers, page indexes, dictionaries, and delete pages across executions on the same `(name, revision)`. Scope each `Store` to one namespace and access policy, reject weak ETags, and require local mtime/ctime to be at least 1 second old before caching. Shards rank entries by remake time saved per byte with frequency and aging.
- **Shared dictionaries at export:** Handing over dictionary-encoded arrays referencing one shared entry table by pointer does not copy the entry bytes; host bridges should preserve dictionary references rather than expanding or gathering them before handoff.
- **Random-access lookups (`Gather`):** For late materialization by physical position, index lookups, or shuffled training epochs, open `scandal::gather::Gather` (feature `gather`) on the same `Plan`, `Memory` bank, and `Store`. Callers announce batches of physical row positions in order; `Gather` uses the same pull-read loop, shares block decodes across overlapping batches, preserves repeats, and reports missing input ordinals (gaps or deleted positions). Always pair saved physical positions with their revision token (`scandal_revision_*` / `table.position_revision()`) when emitting and consuming addresses.

## Pushing down host operators

A host adapter should not price pushdowns or choose scan strategies. Where a query engine’s optimizer does not push an operator into a table scan by default, add a host optimizer rule that recognizes the shape and hands it to ScanDAL whole:

- **Filters (`Query::filter`) and dynamic advice (`Wanted::Candidates`):** Exact filters belong to ScanDAL alone; fallible subexpressions are evaluated behind guards. Monotone runtime bounds (such as hash-join build min/max or `IN` sets) attach as `Advice` so the host keeps responsibility for final rejection. Never turn a projected `MARK` join column into a filter, and never prune preserved or anti-join rows with a positive `IN` list.
- **Projections, aggregates, and `UNNEST` (`Query::emit`):** Hand computed projections, scalar/grouped/`DISTINCT` aggregates, and `UNNEST` directly to `Emit` so ScanDAL can fold exact zone statistics, skip unused columns, and prune list elements before decoding.
- **Limits and Top-N (`Wanted::First`, `Wanted::TopN`):** Pass `ORDER BY … LIMIT K` as `Wanted::TopN` so ScanDAL visits promising zones first and tightens the cutoff dynamically.
- **Physical positions and `Gather`:** Expose physical row addresses only when requested, and rewrite bare inner equality joins on that column into `Gather` / `Take`.

## Opening registered tables

The embedding application passes a `scandal::format::Formats` value at registration. Each adapter uses `formats.functions()?` to validate the entire set and obtain unprefixed function names. Register a subset with `Formats::new().file(Parquet).table(Iceberg)` or take the executable bundle from `scandal_formats::defaults()`.

Convert SQL arguments into typed `Literal` values and call `Source::parse_options`. Hosts with typed SQL signatures can use `parse_encoded`. Call `Source::bind` and include `cache_args(&options)` in the object name. This records both keys and values. Run each selected file reader’s `check` before opening files, overlapping independent checks. Only fetch a suffix during discovery if `trailer()` is true.

Drive `TableFormat::open` and path checks with `Lookup::run` on a blocking `lookup::Host` or `run_async` on an `AsyncHost`. For `Lookup::List`, pass direct children and the metadata the store returned. For `Sizes`, preserve order and distinguish a missing object from an empty one. For `Whole`, supply any bytes fetched during discovery to the cell's `Load`. For `Read`, use one `Load` over all named objects so independent reads can overlap. Publish observed revisions before consulting the scan’s store. For immutable reads, call `Files::publish_immutable`. Keep stores within one access policy. DuckDB scopes each store to its client connection.

For file listings, `Directory::union` matches names within every struct, including those inside lists, fixed-size lists and maps. `Names` controls case matching at each level. The first spelling wins. Missing struct fields become nullable and compatible numbers widen. Fixed-size lists require equal widths.

Bind the schema from `Table::dtype`. A ready result from `plan(None)` gives a complete plan. Leave pending lookups untouched until the host has lowered the predicate, then drive `plan(filter)`. Build the directory with `Files::from_plan` and keep the manifest identity when saving positions. Resolve the unfiltered snapshot before issuing physical addresses. See the [DataFusion driver](../crates/scandal-datafusion/src/lookup.rs) and the [DuckDB driver](../crates/scandal-duckdb/adapter/src/table_scan/scan/lookup.rs).

## Shipped hosts

### Apache DataFusion (56) — `crates/scandal-datafusion`

Reference implementation: [`crates/scandal-datafusion/src/host.rs`](../crates/scandal-datafusion/src/host.rs).

- **Architecture:** Execution partitions share one `Scan` with broadcast wakes (`notify_waiters`, not targeted wakes, because DataFusion may retain a partition stream without polling or dropping it). Local reads try an inline Linux `NOWAIT` read (handing short reads with their initialized prefix to Tokio blocking workers that loop while reads remain wanted and keep one checked handle per file, re-checking revision before releasing bytes). Remote reads run as `object_store` futures with `If-Match`/version checks. Pass the runtime worker count at bind to avoid per-bind cgroup reads. Scans share a `Memory` bank keyed by the DataFusion task memory pool.
- **Entry points:**
  - `register_rules(builder)` installs physical and logical rules (`PositionJoin`, `ScandalUnnestRule`, `RestoreFetch`, `PushTopN`, `AggregatePushdownRule`, `ScalarInputs`, `DeferProbe`, `PreaggregateJoinCounts`). Rules match concrete built-in function types (`SubstrFunc`, `GetFieldFunc`) rather than string names, pass lowered expressions through `ExpressionConverter::try_convert` to reject volatile UDFs, and restrict `DeferProbe` to a multi-input coalescer or sort-preserving merge directly above a scan consuming that join’s filter ID so nested partitioned joins cannot deadlock.
  - `register_table_functions(&ctx, scandal_formats::defaults())` installs `scandal_parquet(path)`, `scandal_vortex(path)`, `scandal_arrow(path)`, `scandal_lance_file(path)`, `scandal_duckdb(path, table)`, `scandal_delta(path [, version | 'timestamp', epoch_ms])`, `scandal_iceberg(path [, snapshot_id | ref | 'timestamp', epoch_ms])`, `scandal_lance(path [, version])`, and `scandal_<name>(path)` for any additional registered reader.
  - The same registration installs a `TableProviderFactory` per format under `SCANDAL_<name>`. For example, `CREATE EXTERNAL TABLE events STORED AS SCANDAL_PARQUET PARTITIONED BY (year INT) LOCATION 'events/' OPTIONS ('filename' 'path', 'position' 'pos')`. Reader options use their declared names, as in `OPTIONS ('snapshot_id' '10')` for `SCANDAL_ICEBERG`. File listings accept multiple locations. Untyped Hive keys are strings. A declared file ordering supplies its leading column.
  - `ScandalTable` provides `open`, `open_with_store`, `open_in`, `open_in_with_formats`, `open_in_with_store`, `open_partitioned`, `open_table(state, path, name, &options, formats)`, `open_table_with_store`, `open_table_with_session`, `with_sort_order`, `with_position`, and `take`.
- **Pushdowns & features:** Exact and fallible-guarded filters (`FloatOrder::ZerosEqual` for comparisons, `TotalOrder` for Top-N and `TotalOrderFloatExtremum` for float `MIN`/`MAX`, preserving DataFusion’s `fail_on_overflow` arithmetic); dynamic join filters with deferred probe fan-in; column, computed, and nested struct subfield projections (reading only requested leaves); scalar and grouped aggregates (per-measure `FILTER`, `DISTINCT` for `COUNT`, `SUM`, `AVG`, `MIN` and `MAX`, left-join right-side count preaggregation); Top-N (including expression keys); shared `LIMIT` and `OFFSET`; `UNNEST`; directories, globs, and `object_store` URLs; union-by-name listings; cross-scan `Store`; cardinality and column `Statistics` populated from `kernel::cardinality` and resident `ZoneTable`s (including non-null proofs from exact filters); output ordering via `with_sort_order` plus inferred Parquet and Vortex column orders and equality constants in `EquivalenceProperties`; execution metrics exposed from `Scan::stats`; physical-position `Take` (`Gather`) and `PositionJoin`; stream cancellation.
- **Current limits:**
  - Distinct counts, sums and averages require compatible DataFusion list states and a final union. Different filtered keys can produce as many partial rows as inputs.
  - Physical `with_fetch` applies separately to each partition. A tighter local fetch stays in DataFusion because the shared scan has one global bound. DataFusion passes logical skips with a fetch. Filtered or sparse prefixes use one global skip after counting survivors.
  - Sorted input and physical positions give order within each scan partition. The sort hook can discharge a global sort on one partition. The scan has no reverse traversal. Top-N selects candidates in physical order, so its ranking keys do not establish output order. Streaming partial groups can repeat, and list lengths can vary. ScanDAL reports available key and parent bounds without assuming one output per group or parent. DataFusion assigns no fixed row ranges to shared scan partitions.
  - External tables bind a nonempty file listing or a single table snapshot. Snapshots supply their own partition metadata. File columns follow the reader schema. ScanDAL does not supply primary or unique constraints, defaults or unbounded streams.
  - DataFusion 56 exposes a memory pool without a value-buffer allocator. One non-spillable `MemoryReservation` mirrors the shared bank for scans, gathers, footers and manifests. It can overdraw, which can leave less room for other operators. Buffers retained after handoff are outside the bank.
  - SQL table functions require a multi-thread Tokio runtime. Use external tables or `open_partitioned` for Hive keys and filenames. Empty file listings need a schema source.
  - A DataFusion record batch stream has one Arrow schema. `with_arrow_schema` can request compatible dictionary or run-end types for the stream. There is no per-batch encoding negotiation, constant or sequence array type, or batch sequence field.
  - Position joins preserve probe order and use one gather cursor per probe partition. A missing address removes a row, so a fetch on the result cannot cap the probe. The Rust `Take` interface accepts multiple announcements. The SQL join consumes one probe batch slice at a time.
  - Live filters can remove entire groups by direct grouping columns. Scalar measures, grouped measures and Top-N winners depend on the full input. DataFusion checks their predicates above the reduction.

### DuckDB (v2.0) — `crates/scandal-duckdb`

Reference implementation: [`crates/scandal-duckdb/adapter/src/table_scan/scan.rs`](../crates/scandal-duckdb/adapter/src/table_scan/scan.rs).

- **Architecture:** Each DuckDB pipeline task owns a `Worker` seat across callbacks, including blocked returns resumed through DuckDB’s interrupt state. Local reads run inline on pipeline workers after `Continue` and `Idle` (forwarding reader demand on output handoff) through DuckDB’s `FileSystem`, detecting Unix file replacement via `(dev, ino)` path checks at open and delivery and sharing only handles certified for concurrent positional reads. Remote reads run on DuckDB’s `AsyncPool` (falling back to pipeline workers if no async threads are available) with `CachingMode::CACHE_REMOTE_ONLY` and `RequestSizing::BY_READER` so DuckDB owns remote cache policy while preserving ScanDAL’s coalesced ranges (cold remote opens still incur DuckDB’s `HEAD` before the suffix `GET`). `ArrayExporter` exports Vortex batches directly into DuckDB `DataChunk`s with no Arrow detour, preserving `Dictionary` (via `ReusableDict`), `Constant`, `RunEnd`/`RLE`, `Sequence`, and zero-copy string views. `DuckDbAllocator` routes Vortex allocations through `duckdb_malloc` (the scan bank, idle pool and estimated conversion cache bytes count towards DuckDB’s `EXTENSION` memory), ordered pipelines publish `Batch::sequence` as the DuckDB batch index, and `TableScanSerialize` / `TableScanDeserialize` serialize pushed filters, projections, and unnest predicates via protobuf so common-subplan elimination never merges differently filtered scans. Scans share a `Memory` bank keyed by DuckDB’s buffer manager and its memory limit.
- **Entry points:**
  - Use `FROM 'file.parquet.scandal'` to read `file.parquet` with ScanDAL. The suffix selects a registered file reader by its primary extension. `COPY dest FROM 'file.parquet' (FORMAT scandal_parquet)` requires matching types in file order. Both entry points support file readers with no extra required arguments.
  - `scandal_duckdb::initialize(&db)` uses the executable bundle. Calling `db.register_formats(session, formats)` with that bundle installs `scandal_parquet`, `scandal_vortex`, `scandal_arrow`, `scandal_lance_file`, `scandal_duckdb`, `scandal_delta`, `scandal_iceberg`, `scandal_lance` (and `scandal_<name>` for added readers), along with `scandal_revision_*` and `scandal_take_*` for every registered function. Use `version` to pin Lance replay to a particular snapshot. Unversioned replay can select the latest manifest.
- **Pushdowns & features:** Static, complex, and struct-extract filters (expression pushdown is gated on recursive `FunctionStability::CONSISTENT`, with `CONSISTENT_WITHIN_QUERY` allowed only as folded values, rather than DuckDB’s broad error/can-throw overload flag); dynamic join prefix-range and join Bloom filters; computed projections and nested struct subfield projection; scalar, grouped, and `DISTINCT` aggregates plus metadata-only fast path; Top-N (including computed keys and prefixes); `LIMIT`; `UNNEST`; late materialization (`file_row_number` / `position`) and `scandal_take_*` (`Gather`); `filename`, `hive_partitioning`, `allow_empty`, `union_by_name`, and connection-scoped shared `Store`; `TableScanStatistics` exposing resident bounds, `no_nulls`, and measured or estimated distinct counts without fabricating NDV from integer range widths (keeping `EXPLAIN` working even when Iceberg manifests are inaccessible); progress reporting (`TableScanProgress`, `0` to `100` by completed bytes); `EXPLAIN ANALYZE` counters; query interrupts.
- **Current limits:**
  - `scandal_delta`, `scandal_lance` and `scandal_iceberg` take a single location. File listing options including `filename`, `hive_partitioning`, `allow_empty` and `union_by_name` apply only to file readers.
  - `scandal_take_*` shares one Gather and dispatches remote reads through DuckDB’s async pool. The table-in-out callback has no resumable interrupt state, so a worker waits for its requested batch.
  - An inner equality join between an explicit position column and a UBIGINT input column uses the position reader. Other join conditions stay in DuckDB. A position identifies a row within a pinned snapshot.
  - DuckDB 2.0 converts legacy Bloom and prefix range filters to expression filters before execution. Only integer keys expose a range bitmap to ScanDAL. String, date and decimal keys use DuckDB’s vector lookup.
  - A whole projection needs matching result types and scalar semantics for every expression. Checked integer arithmetic, narrowing casts and unsupported functions stay in DuckDB. A runtime hint on grouped output may remove groups by their keys. It cannot filter individual contributions to a measure.
  - Top-N requires stable, infallible keys. A partial order retains all boundary ties for DuckDB. A limit with advisory filters stays in DuckDB because only the host can count final matches.
  - DuckDB receives single-value partitions for file names and Hive keys. Its `get_partition_stats` and `set_partitions_to_scan` callbacks work with an indexed partition list. Lazy listings have no complete resident list of per-file counts and bounds. DuckDB has no callback to request a missing partition statistic during optimization. ScanDAL prunes files at execution.
  - `statistics_extended` exposes typed resident bounds, including struct children. Floating bounds need evidence excluding NaNs. Wide decimals and unsigned 64-bit integers use their DuckDB types. Vortex has no primitive 128-bit integer for a DuckDB HUGEINT key.
  - `get_partition_data` supplies insertion order. DuckDB has no table function callback advertising a general sorted output. `set_scan_order` takes a row group traversal request.
  - SQL and separately loaded extensions cannot register Rust `FileFormat` or `TableFormat` implementations at runtime.
  - DuckDB picks a worse join order for TPC-DS Q17, Q25, Q29 and Q72 on Parquet when given more accurate estimates.

### Python Polars (2.2)

The [Python package](../python/scandal) combines the registered formats with
[`scandal-polars`](../crates/scandal-polars). Each source binds a local
listing or a table snapshot and returns a `pl.LazyFrame`. Polars receives the schema
and the batch arrays through the Arrow C Data Interface. Buffer ownership passes to
Polars without copying where the physical types agree.

The process shares a scan pool sized from `pl.thread_pool_size()` and capped at
available parallelism, a soft memory bank and a metadata store. Each worker pulls
a read only when ready to perform it. Polars calls one generator serially per scan.
Workers can scan and export concurrently, with one pending batch per seat.
The iterator restores sequence order and cancels the scan on drop. Binding,
starting a scan and waiting for batches release the GIL.

The Polars adapter opens local files. Each worker performs one synchronous
range read at a time. On high-latency storage this caps concurrent requests
at the number of workers. A remote host needs asynchronous range reads with
independent I/O capacity. ScanDAL prices coalescing from observed transfer
times and sizes when the host pulls a read.

Polars' `register_io_source` supplies projected names (including predicate inputs),
a predicate, a prefix length and a batch size hint. The package splits top-level
row-local conjunctions and retains the original Polars expressions for residuals.
ScanDAL evaluates typed comparisons, Boolean combinations, null and NaN checks,
intervals, literal membership and string tests representable by LIKE. Decimal
thresholds use the column scale. Float comparisons use canonical NaNs and equal
signed zeros. Polars applies residuals to each batch or, for windows and reductions,
to the whole input. A simultaneous prefix applies before the predicate.

For a height-only query Polars keeps the first field in the source schema. A
private Null field occupies that position and is dropped from the public frame.
This lets `select(pl.len())` request an empty physical projection. A request for
the first data column still reads its values.

#### Choosing a Polars hook

| Hook | Availability and execution |
| --- | --- |
| `polars.io.plugins.register_io_source` | Public, unstable. Both local engines call the generator on ordinary collection. The wrapper exposes `io_source` to identify a binding. Its private constructor `LazyFrame._scan_python_function` provides no parent plan. |
| `pl.scan_external_reader` | Public, with unstable file readers. Both engines pass a projection, optional row index and signed pre-slice, filters and pipeline count. The reader can provide a file row count. The Top-N filter serializes as a display expression with one column and a `dynamic_pred` ID. Python cannot read the bound or evaluate the marker. |
| `LazyFrameResolver.lazy()` | Public, unstable. Both engines resolve a schema, projection, limit, filters, filter-only columns and version to another LazyFrame before execution. An empty projection requests height. No parent or runtime filters are exposed. |
| `PythonDatasetProvider` | Internal Rust dataset expansion at planning time, shared by local plans. It takes schema, projection, limit, filter columns, PyArrow predicate and version. No public Python registration. |
| `LazyFrame.set_sorted` | Public assertion on both engines. ScanDAL reports a compatible leading order declared for the whole input, with known null placement or proof of no nulls. The IO plugin has no cardinality, statistics or per-column order callback. |
| `LazyFrame.collect(engine=...)` | Public engine selection, unstable engine API. A caller can also set `pl.Config(engine_affinity=...)`. The private `post_opt_callback` receives an optimized `NodeTraverser`. Its `set_udf` returns a DataFrame and uses the in-memory executor even when streaming is requested. |

#### Join planning

The package returns a LazyFrame subclass. When two direct scans with disjoint
schemas join on same-type named columns, a following semi-join on a payload
column can filter its owning input first. Both joins must be unordered and
many-to-many. Construction sees validation and order options that the visitor
omits. The rule leaves both joins lazy and preserves the original input sides.
Polars can still share a common scan between the build and the probe.

Polars streaming can publish a range, bitset or Bloom filter from the completed
build to native Parquet readers. The Python source receives only static
predicates. A file reader's row-count method supplies no equivalent planning
hint. To avoid decoding unmatched payloads the plugin needs a probe-side
callback carrying the build filter, key mapping, comparison semantics and
readiness notification, plus a way to report scan cardinality to the planner.

#### Synchronous collection

The ScanDAL frame's ordinary `collect()` checks for a sliced sort, optionally
under a simple projection, on the built-in local engines. It sees the full
sort and slice through the same visitor as the explicit engines. The external
reader marker lacks the limit, directions and tie keys. Reordering groups
would change source order and cannot justify discarding a row on its own.
Background collection, custom engines, callbacks and functions that return a
base Polars frame bypass this automatic rule. No Polars class is modified.

`scandal.collect(lf, engine="streaming")` and `scandal.StreamingEngine()` inspect
the optimized root through `PyLazyFrame.visit()`. A recognized plan becomes a
bound scan and a Polars finish on the requested engine. Default
`scandal.collect(lf)` uses the same root recognition. Explicit in-memory collection
uses `scandal.InMemoryEngine()` and the callback to replace matching subtrees.
No callback replaces an arbitrary branch in the streaming graph. That needs a
Polars hook accepting a streaming source in place of a subtree.

The rules check visitor version (16, 2), source identity, typed expressions
and operator options. An unsupported expression, residual predicate or source
prefix prevents the combined rewrite. Ordinary IO pushdowns still apply.
The adapter has no cost model.

* Sliced sorts pass every supported key to `Wanted::TopN`. Polars sorts the
  candidates and applies the offset and length. NaNs compare equal above other
  numbers and signed zeros tie. Each key carries its direction and null placement.
  Stable sorts retain all boundary ties in input order.
* `Emit::Aggregate` produces partial groups for Polars to merge. Counts exclude
  nulls and include NaNs. Float extrema ignore NaNs while a non-null count
  distinguishes all-NaN from all-null inputs. Integer sums wrap at the Polars
  result width, promote 8- and 16-bit integers to Int64 and return zero for
  empty groups. Floating reductions that depend on accumulation order, decimal
  sums and `maintain_order` grouping stay in Polars. Ordered partial groups
  would need the first visible ordinal for every key.
* `Emit::Project` uses the predicate binder and the wrapping arithmetic kernel
  shared with DataFusion. A filtered slice requests `Wanted::First` through
  the slice end. Dense file slices use a physical row interval. Single-column
  `explode` uses `Emit::Unnest` for dropping both null and empty lists,
  keeping null lists, or keeping both.
* For a semi-join on same-type integer, float or string columns, a materialized
  frame or direct ScanDAL build supplies key bounds as `Wanted::Candidates`.
  A scan build materializes its keys once. Polars rechecks tuple equality and
  preserves requested left order. Inner joins omit `validate` from the visitor.
  Pruning an unmatched duplicate could hide a uniqueness error. General join
  filtering needs visible validation and a runtime build-key publication hook.
* Literal gathers over unfiltered files use `Gather` within a proven dense
  prefix of the same pinned plan. Negative indices require the exact length.
  Late reads through joins need revision-bound physical ordinals from Polars.

The [SF10 comparison](../benchmarks/polars/README.md) checks ScanDAL against
native Parquet with both Polars engines.
