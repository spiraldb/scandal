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
4. **Pull reads as late as possible:** Call `Scan::next_read(now)` only when a reader slot is actually ready to start I/O. Use `ReaderQueue::fill` and `Scan::more_reads()` to bound how many reader tasks are spawned. Recheck after steps and read completions. A `None` from `next_read` and any call to `more_reads` arm the `reader` wake, so give it to code that pulls reads. Connected to an idle worker that checks `more_reads` itself, it wakes that worker on its own step. Workers that share threads with network reads must yield between steps, even when idle ones are woken at once; otherwise more scans than threads leave no thread to start a read.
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

ScanDAL only reads. The sections below record how each shipped host binds, executes, and pushes work down, along with its exact limits.

### Apache DataFusion (56) — `crates/scandal-datafusion`

Reference implementation: [`crates/scandal-datafusion/src/host.rs`](../crates/scandal-datafusion/src/host.rs).

#### Architecture

- **Shared scan:** Execution partitions share one `Scan` with broadcast wakes (`notify_waiters`, not targeted wakes, because DataFusion may keep a partition stream without polling or dropping it).
- **Local I/O:** Tries an inline Linux `NOWAIT` read first, handing short reads with their initialized prefix to Tokio blocking workers. Blocking workers loop while reads remain wanted, keep one checked handle per file, and re-check the revision before releasing bytes.
- **Remote I/O:** Runs `object_store` futures with `If-Match`/version checks. Pass the runtime worker count at bind to avoid per-bind cgroup reads.
- **Memory accounting:** Scans, gathers, footers, and manifests share a `Memory` bank keyed by the DataFusion task memory pool and mirrored into one non-spillable `MemoryReservation`.

#### Entry points

- `register_rules(builder)` installs physical and logical rules (`PositionJoin`, `ScandalUnnestRule`, `RestoreFetch`, `PushTopN`, `AggregatePushdownRule`, `ScalarInputs`, `DeferProbe`, `PreaggregateJoinCounts`).
  - Rules match concrete built-in function types (`SubstrFunc`, `GetFieldFunc`) rather than string names and reject volatile UDFs through `ExpressionConverter::try_convert`.
  - `DeferProbe` applies only to a multi-input coalescer or sort-preserving merge directly above a scan consuming that join’s filter ID, preventing deadlock on nested partitioned joins.
- `register_table_functions(&ctx, formats)` installs both SQL table functions and external table factories from `Formats` (use `scandal_formats::defaults()` for the full bundle):
  - **SQL functions:** `scandal_parquet(path)`, `scandal_vortex(path)`, `scandal_arrow(path)`, `scandal_lance_file(path)`, `scandal_duckdb(path, table)`, `scandal_delta(path [, version | 'timestamp', epoch_ms])`, `scandal_iceberg(path [, snapshot_id | ref | 'timestamp', epoch_ms])`, `scandal_lance(path [, version])`, and `scandal_<name>(path)` for added readers.
  - **External tables (`SCANDAL_<name>`):** `CREATE EXTERNAL TABLE` registers existing files (or a single table snapshot) under a table name through a `TableProviderFactory` per format. For example: `CREATE EXTERNAL TABLE events STORED AS SCANDAL_PARQUET PARTITIONED BY (year INT) LOCATION 'events/' OPTIONS ('filename' 'path', 'position' 'pos')`.
  - Reader options use their declared names (such as `OPTIONS ('snapshot_id' '10')` for `SCANDAL_ICEBERG`). File listings accept multiple locations; untyped Hive keys default to strings; a declared `WITH ORDER` supplies its leading column.
- `ScandalTable` Rust API: `open`, `open_with_store`, `open_in`, `open_in_with_formats`, `open_in_with_store`, `open_partitioned`, `open_table(state, path, name, &options, formats)`, `open_table_with_store`, `open_table_with_session`, `with_arrow_schema`, `with_projection_pushdown`, `with_sort_order`, `with_position`, `position_revision`, `at_revision`, and `take`.

#### Pushdowns and features

- **Filters:** Exact and fallible-guarded filters (`FloatOrder::ZerosEqual` for comparisons, `TotalOrder` for Top-N, `TotalOrderFloatExtremum` for float `MIN`/`MAX`, preserving DataFusion’s `fail_on_overflow` arithmetic), plus dynamic join filters with deferred probe fan-in.
- **Projections and lists:** Column, computed, and nested struct subfield projections (reading only requested leaves), plus `UNNEST`.
- **Aggregates:** Scalar and grouped aggregates with per-measure `FILTER`, `DISTINCT` for `COUNT`, `SUM`, `AVG`, `MIN`, and `MAX`, and left-join right-side count preaggregation.
- **Ordering, limits, and Top-N:** Top-N (including expression keys), shared global `LIMIT` and `OFFSET`, declared `with_sort_order`, inferred Parquet and Vortex column orders, and equality constants in `EquivalenceProperties`.
- **Storage and metadata:** Directories, globs, `object_store` URLs, union-by-name listings, cross-scan `Store`, execution metrics from `Scan::stats`, stream cancellation, and cardinality/column `Statistics` from `kernel::cardinality` and resident `ZoneTable`s (including non-null proofs from exact filters).
- **Random access:** Physical-position `Take` (`Gather`) and automatic `PositionJoin` rewrite for bare inner equalities on a bound position column.

#### Current limits

- **Distinct aggregates:** Distinct `COUNT`, `SUM`, and `AVG` require compatible DataFusion list states and a final union. DataFusion keeps the aggregate when those measures have different filters.
- **Limits and offsets:** Physical `with_fetch` applies per partition, so a tighter local fetch stays in DataFusion while the shared scan holds one global bound. Filtered or sparse prefixes apply one global skip after counting survivors.
- **Ordering and partitioning:** Sorted input and physical positions hold within each scan partition; the sort hook discharges a global sort only on one partition. There is no reverse traversal, Top-N candidates arrive in physical order (so ranking keys do not establish output order), streaming partial groups can repeat, list lengths can vary, and shared scan partitions have no fixed row ranges.
- **External tables:** Require a nonempty file listing or a single table snapshot (snapshots supply their own partition metadata). Declared file columns must match the reader schema. Primary/unique constraints, column defaults, and unbounded streams are rejected.
- **Memory accounting:** DataFusion 56 has a memory pool but no value-buffer allocator. The single non-spillable `MemoryReservation` can overdraw for earliest-delivery progress, leaving less room for other operators, and buffers retained after handoff are outside the bank.
- **SQL table functions:** Require a multi-thread Tokio runtime and do not accept Hive, `filename`, or `allow_empty` options (use `CREATE EXTERNAL TABLE` or `open_partitioned` for Hive keys and filenames; empty file listings fail without a schema source).
- **Arrow export:** One Arrow schema per stream (`with_arrow_schema` can request compatible dictionary or run-end types). No per-batch encoding negotiation, constant/sequence array type, or batch sequence field.
- **Position joins:** Preserve probe order with one gather cursor per probe partition. Missing addresses drop rows, so a fetch on the result cannot cap the probe. Rust `Take` accepts multiple announcements; SQL `PositionJoin` consumes one probe batch slice at a time.
- **Live filters on reductions:** Runtime filters can prune groups by direct grouping columns, while predicates on scalar measures, grouped measures, and Top-N winners stay in DataFusion.

### DuckDB (v2.0) — `crates/scandal-duckdb`

Reference implementation: [`crates/scandal-duckdb/adapter/src/table_scan/scan.rs`](../crates/scandal-duckdb/adapter/src/table_scan/scan.rs).

#### Architecture

- **Workers and wakes:** Each DuckDB pipeline task owns a `Worker` seat across callbacks, including blocked returns resumed through DuckDB’s interrupt state.
- **Local I/O:** Runs inline on pipeline workers after `Continue` and `Idle` (forwarding reader demand on output handoff) through DuckDB’s `FileSystem`, checking Unix `(dev, ino)` at open and delivery and sharing only handles certified for concurrent positional reads.
- **Remote I/O:** Runs on DuckDB’s `AsyncPool` (falling back to pipeline workers if no async threads exist) with `CachingMode::CACHE_REMOTE_ONLY` and `RequestSizing::BY_READER`, keeping ScanDAL’s coalesced ranges while DuckDB owns remote cache policy (cold remote opens still incur DuckDB’s `HEAD` before the suffix `GET`).
- **Native export and ordering:** `ArrayExporter` writes Vortex batches directly into DuckDB `DataChunk`s without an Arrow detour, preserving `Dictionary` (`ReusableDict`), `Constant`, `RunEnd`/`RLE`, `Sequence`, and zero-copy string views. Scans declare `INSERTION_ORDER` and publish `Batch::sequence` through `get_partition_data`.
- **Memory and serialization:** `DuckDbAllocator` serves Vortex buffers from `duckdb_malloc`, with Vortex aligning values inside the allocation, and local read buffers from DuckDB’s default allocator; the shared `Memory` bank (keyed by DuckDB’s buffer manager), idle buffer pool, and conversion cache count towards DuckDB’s `EXTENSION` memory. `TableScanSerialize` / `TableScanDeserialize` serialize pushed filters, projections, Top-N, reductions, and unnest state via protobuf so common-subplan elimination does not merge distinct scans.
- **Common subplans:** DuckDB merges identical scans by their serialized bind data. ScanDAL supplies the ordered file list, arguments, the active query and every file revision observed at bind; the merged scan pins unopened files on first use. Table binds include a digest of the listings, sizes and ordered metadata names and revisions observed during opening. Missing or unstable metadata pins keep a bind private. Table URLs with userinfo, queries or fragments disable replay.

#### Scalar execution

ScanDAL keeps the parts of a predicate or aggregate it can use for pruning,
layout or a specialized kernel. These include comparisons, LIKE prefixes,
field extraction, byte and list lengths, minute keys and decimal arithmetic.
For other scalar subtrees the adapter copies the bound DuckDB expression
and replaces distinct column references with input slots. Lambda parameters
stay local to DuckDB and captures use the same slots as ordinary arguments.
DuckDB's binary representation identifies the call across bind copies and
serialized reductions.

A pipeline task owns its bound expressions and `ExpressionExecutor` instances.
Each callback lends the task and live `ClientContext` to the bridge while the
worker runs. Parking releases the borrow. Cancellation checks run between
vectors and task destruction frees the executors. An exception discards the
failed executor before a guarded retry. Output slots have separate scratch
because a projected vector can retain a reference into it.

Only consistent, unordered expressions without parameters are eligible.
Volatile calls stay in DuckDB. DuckDB can infer extra conjuncts before filter
ordering, so the early hook leaves throwing terms in a multi-term filter
for the finished plan. ScanDAL uses `CanThrow` for its existing guard and
unused-entry checks and `PropagatesNullValues` for nullable dictionary codes.
The worker checks the replayed signature before execution.

The column exporters populate the input chunk. A terminal projection passes
those arguments through the scan and executes directly into DuckDB's output
vector, including results such as `HUGEINT`. A filter, group key or aggregate
input needs a scan array, so the adapter imports that result into host memory.
Equal keys produced by different dictionary codes share a slot before an
order-sensitive reduction.

#### Entry points

- `scandal_duckdb::initialize(&db)` installs the optimizer extension and the default executable bundle (`scandal_parquet`, `scandal_vortex`, `scandal_arrow`, `scandal_lance_file`, `scandal_duckdb`, `scandal_delta`, `scandal_iceberg`, `scandal_lance`).
- `db.register_formats(session, formats)` registers `scandal_<name>`, `scandal_revision_<name>`, and `scandal_take_<name>` for every format in `formats`.
- Pass `version` to pin Lance replay to a fixed snapshot; unversioned replay can pick the latest manifest.

#### Pushdowns and features

- **Filters:** Static, complex, and struct-extract filters (gated on recursive `FunctionStability::CONSISTENT`, with `CONSISTENT_WITHIN_QUERY` allowed only as folded constants), plus dynamic join prefix-range and join Bloom filters.
- **Projections and lists:** Whole and per-column computed projections, nested struct subfield projections, and `UNNEST`.
- **Aggregates:** Scalar and grouped aggregates accept per-measure `FILTER` and single-branch `CASE` with supported, non-throwing expressions. DuckDB keeps aggregates with differently filtered `DISTINCT` sets. Scans also support metadata-only aggregates and single-value partition reporting for `filename` and Hive constants.
- **Top-N and limits:** Top-N (including computed sort keys through projections and partial key prefixes) and `LIMIT`.
- **Random access:** `file_row_number` / named `position` column, explicit `scandal_take_*` (`Gather`) sharing one gather across pipeline workers with overlapped remote `AsyncPool` fetches, and automatic lowering of inner equality joins on a bound `position` column to the take operator.
- **Storage, statistics, and observability:** `filename`, `hive_partitioning`, `allow_empty`, `union_by_name`, connection-scoped shared `Store`, `TableScanStatistics` (resident bounds including struct children, `no_nulls`, and measured or estimated distinct counts without fabricating NDV from integer widths; keeps `EXPLAIN` working when Iceberg manifests are inaccessible), `TableScanProgress` (`0` to `100` by completed bytes), `EXPLAIN ANALYZE` counters, and query interrupts.

#### Current limits

- **Table formats and file options:** `scandal_delta`, `scandal_lance`, and `scandal_iceberg` take a single location. File listing options (`filename`, `hive_partitioning`, `allow_empty`, `union_by_name`) apply only to file readers.
- **Position reads and joins:** `scandal_take_*` shares one `Gather` and overlaps remote fetches on `AsyncPool`, but DuckDB’s table-in-out callback has no resumable interrupt state so a worker waits for its requested batch. Automatic position-join lowering matches an inner equality join between an explicit `position` column and a `UBIGINT` column; other join conditions stay in DuckDB. Positions identify rows within a pinned snapshot.
- **Join filters:** DuckDB 2.0 converts legacy Bloom and prefix-range filters to expression filters before execution. Only integer keys expose a prefix-range bitmap to ScanDAL; string, date, and decimal keys probe through DuckDB’s vector lookup.
- **Projections and reductions:** Whole-projection pushdown requires every output to bind. The executor bridge uses DuckDB 2.0.0 private interfaces and requires serializable expressions with representable scan inputs. Scan consumers also require a representable result type. Runtime hints on grouped output can prune groups by key, not individual measure contributions.
- **Top-N and limits:** Top-N requires stable, infallible keys; a partial key prefix retains boundary ties for DuckDB. A `LIMIT` alongside advisory filters stays in DuckDB because only DuckDB counts final matches.
- **Partition stats and pruning:** DuckDB receives single-value partitions for `filename` and Hive keys, while `get_partition_stats` and `set_partitions_to_scan` expect an indexed partition list. Lazy listings have no complete resident per-file list and DuckDB has no callback to fetch missing partition stats during optimization, so ScanDAL prunes files at execution.
- **Typed bounds:** `statistics_extended` exposes typed resident bounds (including struct children). Float bounds require evidence excluding NaNs; wide decimals and unsigned 64-bit integers use their DuckDB types; Vortex has no primitive 128-bit integer for a DuckDB `HUGEINT` key.
- **Sort order:** `get_partition_data` supplies insertion order. DuckDB has no table-function callback advertising a general sorted column output (`set_scan_order` takes a row-group traversal request).
- **Runtime registration:** SQL and separately loaded extensions cannot register Rust `FileFormat` or `TableFormat` implementations at runtime.
- **Planner interaction:** DuckDB picks a worse join order for TPC-DS Q17, Q25, Q29, and Q72 on Parquet when given more accurate estimates.

### Python Polars (2.2) — `crates/scandal-polars`, `python/scandal`

The [Python package](../python/scandal) combines the registered formats with
[`scandal-polars`](../crates/scandal-polars). Each source binds a file
listing or a table snapshot and returns a `pl.LazyFrame`. Polars receives the schema
and the batch arrays through the Arrow C Data Interface. Buffer ownership passes to
Polars without copying where the physical types agree.

Separate local and network pools each follow `pl.thread_pool_size()` up to
available parallelism. Scans share a soft memory bank and metadata store.
Retained reads and output buffers use the session allocator supplied by Polars. Each worker pulls
a read only when ready to perform it. Polars calls one generator serially per scan.
Workers can scan and export concurrently, with one pending batch per seat.
The iterator restores sequence order and cancels the scan on drop. Binding,
starting a scan and waiting for batches release the GIL. For join producers
without residuals, one pull groups complete Arrow chunks until the batch
hint is reached or the scan ends. The group can exceed the hint by part of
one chunk. Polars imports the chunks through the Arrow C Stream Interface.
The plugin slices the result to the requested size without copying values.

DataFusion and Polars use [scandal-store](../crates/scandal-store) for range
reads, version checks and asynchronous table lookups. Local Polars scans
perform synchronous positional reads and check bound file identities before
and after execution, including metadata-only results. Object stores use a shared reader queue
per scan. ScanDAL sets concurrency independently of the worker count and
prices coalescing from observed transfers. Each remote binding scopes its
cache to its own clients. Listing revisions pin the bytes of each object.
Table metadata resolves inside the binding's storage authority.

Polars' Python IO plugin supplies projected names (including predicate inputs),
a predicate, a prefix length and a batch size hint. The package splits top-level
row-local conjunctions and retains the original Polars expressions for residuals.
ScanDAL evaluates typed comparisons, Boolean combinations, null and NaN checks,
intervals, literal Series membership and string tests representable by LIKE.
With the default Polars size limit, workers evaluate fixed, valid Rust regexes.
They can reject rows missing a required literal before running the full regex.
It binds struct fields, total numeric casts, same-type arithmetic, timezone
conversions and calendar parts. Decimal thresholds preserve the unscaled
integer through precision 38 and compare at the stored scale. Float comparisons use canonical NaNs and equal
signed zeros. Polars applies residuals to each batch or, for windows and reductions,
to the whole input. A dense prefix restricts physical rows before filtering.
For a visible prefix across sparse coordinates or a fallible residual,
ScanDAL projects the supported tests as a private Boolean column. Polars
evaluates residuals on all required rows before applying that mask.

The plugin slices oversized output batches after Arrow export and residual
evaluation. This preserves the scan's page boundaries. Polars 2.2 has no row
estimate slot or runtime join filter input on the Python source. Its external
readers can supply exact file heights for slicing and counting. The streaming
batch reader consumes one Python iterator per source through a serial port.
It has no interface for independent, sequenced Arrow pulls by pipeline.

For a height-only query Polars keeps the first field in the source schema. A
private Null field occupies that position and is dropped from the public frame.
This lets `select(pl.len())` request an empty physical projection. A request for
the first data column still reads its values.

On a private single-use scan, a simple projection immediately above the scan
can discard predicate inputs. With matching requested columns, a fully bound
predicate and no prefix, ScanDAL checks those fields against file schemas but
omits them from Arrow. Typed nulls fill their slots until Polars drops them.
A residual keeps all requested fields.

#### Choosing a Polars hook

| Hook | Availability and execution |
| --- | --- |
| `polars.io.plugins.register_io_source` | Public, unstable. Both local engines call the generator on ordinary collection. The wrapper exposes `io_source` to identify a binding; its private constructor `LazyFrame._scan_python_function` provides no parent plan. |
| `pl.scan_external_reader` | Public, with unstable file readers. Both engines pass a projection, optional row index and signed pre-slice, filters, and pipeline count. The Top-N filter serializes as a display expression with one column and a `dynamic_pred` ID; Python cannot read the bound or evaluate the marker. |
| `LazyFrameResolver.lazy()` | Public, unstable. Both engines resolve a schema, projection, limit, filters, filter-only columns, and version to another `LazyFrame` before execution. Empty projection requests height; no parent or runtime filters are exposed. |
| `lazyframe_resolver.v1` and `file_reader.v1` | Private Python constructor, versioned C contracts. Both engines pull Arrow streams on blocking threads. Polars 2.2.0 sends no source-count hint and discards `row_estimate`. Join ordering runs before resolver expansion. |
| `PyLazyFrame.new_from_dataset_object` | Private. Polars calls `to_dataset_scan` before join ordering and can use statistics from `new_from_external_reader_builder`. All readers of a physical scan share a fresh `multi_scan_context` per execution. |
| `LazyFrame.set_sorted` | Public assertion on both engines. ScanDAL sets it when the whole bound input proves a compatible leading order with known null placement or proof of no nulls. The IO plugin has no cardinality, statistics, or per-column order callback. |
| `LazyFrame.collect(engine=...)` | Public engine selection, unstable engine API (also selectable via `pl.Config(engine_affinity=...)`). The private `post_opt_callback` receives an optimized `NodeTraverser`; its `set_udf` returns a `DataFrame` and runs on the in-memory executor even when streaming is requested. |

Polars 2.2.0's optimized plan visitor exposes neither a resolver nor its
FFI scan. This prevents the rules below from identifying the binding.
A first visit can also hold the GIL while a resolver worker needs it to
load the reader plugin. The v1 filter document omits arithmetic, struct
fields, NaN tests, temporal functions and regex searches. A Python
`LazyFrameResolver` receives the full expression through `FilterExpr.expr`.

For a Python dataset, Polars treats `ScanOptions.row_count` as exact and can
answer a count without opening the reader. It can use the `len` column in `table_statistics`
for an estimate, but even loose min/max must cover every file because Polars
uses them to skip reads. A listing's endpoint samples cannot prove those bounds.
Polars preserves join order when coalescing differently named keys. Only
its Parquet reader advertises batch skipping for runtime join filters.
The post-optimization callback exposes the Python reader builder. Calling
`PyLazyFrame.visit()` directly can hang while dataset expansion needs the GIL.

#### Join planning and synchronous pushdowns

Polars has no public hook that tells a source its join keys, its parent's
ranking or which inputs only a filter needs. ScanDAL reads the private
optimized plan instead, for visitor version `(16, 2)` alone. Under any other
version, automatic Top-N, key transfer and filter-only columns switch off.
Results stay the same, but joins and ranked queries read more. A Polars
upgrade that changes the visitor needs a matching ScanDAL release.

Ordinary synchronous collection and the ScanDAL engines can transfer integer
keys between scans. The optimized visitor traces equal, unchanged keys through
column aliases, row-local filters, unsliced sorts, sorted hints, caches and
ordinary group keys with group-local reductions. Inner and semi joins allow
both directions. Left and anti joins can filter the right input. A right join
can filter the left input. Only the preserved side carries keys past an outer
join. Full joins, cross joins, windows, slices and computed keys stop transfer.
The visitor omits uniqueness validation, so the frame must also establish that
every join uses `validate="m:m"`. Row indices, unions and unknown provenance
disable the rule.

The IO plugin uses `LazyFrame._scan_python_function` with a callable that
Polars can copy through its binary plan codec. When two distinct direct
scans join with transferable semantics, each occurrence gets its own callback
on the original bound table. This lets Polars push separate predicates into
different joins on the same table. The collection keeps its advice private.
Shared scans use advice valid for every occurrence and never publish a
branch's subset. A prefix or residual predicate disables transfer on that scan.

After successful exhaustion a scan publishes a bit set or conservative range
as `Wanted::Candidates`. Projected keys and payload can travel together while
a partner runs. ScanDAL prices published advice on the remaining work and
can recheck decoded keys before delivery. Advice arriving during a pull also
narrows the keys that group contributes to outgoing sets. Earlier groups stay
in the set. No scan waits for advice. Null probes always survive. Polars owns
the join, tuple equality and requested order.

- **Automatic on `ScanFrame`:**
  - Ordinary `lf.collect()` on Polars’ built-in local engines (`auto`, `streaming`, `in-memory`) inspects direct ranking chains (`sort(...).head(n)`, `top_k`, `bottom_k`, optionally under simple projection) and pushes them to ScanDAL Top-N. Background collection, custom engines, callbacks, and functions returning the base `pl.LazyFrame` bypass this check; no Polars class is modified. Use `lf.as_polars()` for APIs such as `pl.align_frames` that require the exact Polars class.
  - On `ScanFrame.join`, when two direct scans with disjoint schemas join via an unordered, unvalidated (`m:m`) inner join on same-type named columns, a following semi-join on a payload column filters the owning scan first.
- **Opt-in engines (`scandal.collect`, `StreamingEngine`, `InMemoryEngine`):**
  - `scandal.collect(lf)` and `scandal.StreamingEngine()` inspect the optimized root via `PyLazyFrame.visit()` (checking visitor version `(16, 2)`, source identity, typed expressions, and options) and rewrite recognized whole plans onto the requested engine.
  - `scandal.collect(lf, engine="in-memory")` and `scandal.InMemoryEngine()` also use `post_opt_callback` to replace matching subtrees under other Polars operations (each replaced subtree materializes a `DataFrame`). Streaming has no callback to replace an arbitrary subtree with a streaming source.
  - **Top-N:** Sliced sorts pass every supported key (with direction and null placement; canonical NaNs, equal signed zeros) to `Wanted::TopN`; Polars performs the final sort and slice, retaining boundary ties in input order for stable sorts.
  - **Aggregates:** `Emit::Aggregate` emits partial groups for Polars to merge: `len`, `count` (excludes nulls, includes NaNs), wrapping integer `sum` (promoting 8/16-bit integers to `Int64`, zero for empty groups), and `min`/`max` (ignoring float NaNs while tracking non-null counts). Float/decimal sums and `maintain_order` grouping stay in Polars.
  - **Conditional aggregates:** A measure can filter its input or use `when(...).then(...)` with a null default. Integer sums also accept a zero default. Filtered `len` includes matching nulls and filtered `count` excludes them.
  - **Projections, slices, and `explode`:** `Emit::Project` shares DataFusion’s wrapping arithmetic kernel (`+`, `-`, `*`, comparisons, null/NaN checks). Filtered slices use `Wanted::First` through slice end; dense file slices use physical row intervals. Single-column `explode` uses `Emit::Unnest` for dropping null and empty lists, keeping null lists, or keeping both (`keep_empty=True, empty_as_null=False` stays in Polars).
  - **Semi-join advice:** For a semi-join on same-type integer, float, or string columns from a materialized frame or direct ScanDAL build, ScanDAL passes whole-build key bounds as `Wanted::Candidates` while Polars rechecks tuple equality and preserves requested left order.
  - **Literal `gather`:** Unfiltered dense file prefixes use `Gather` on the pinned plan (negative indices require exact length). Late reads through joins need revision-bound physical ordinals from Polars.

The [SF10 comparison](../benchmarks/polars/README.md) checks ScanDAL against native Parquet with both Polars engines.
