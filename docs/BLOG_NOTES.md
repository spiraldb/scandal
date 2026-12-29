# ScanDAL Architecture Notes

Concise technical notes on the current ScanDAL engine. See [`DESIGN.md`](DESIGN.md) for the full design and [`FORMATS.md`](FORMATS.md) / [`HOSTS.md`](HOSTS.md) for integration guides.

## 1. One sans-I/O core across formats and hosts

ScanDAL separates columnar scanning into three boundaries:

- **Formats** implement `FileFormat` or `TableFormat` and lower files or table snapshots into an immutable `Plan` tree (`Concat`, `Struct`, `Leaf`, `Dict`, `List`, `Validity`, `Deletes`, `Unopened`, `Packed`). Metadata parsing lives in pure synchronous `Cell<T>` recipes over byte `Span`s and other cells. Decoding lives in `Codec`, which separates one-time `open` from selective `decode` over a `Run` and declares legal split points (`Cuts::Anywhere`, `Cuts::Whole`, `Codec::block_end`).
- **ScanDAL (`scandal-core`, `scandal`, `scandal-list`)** runs zero threads, futures, timers, or syscalls. It owns the evidence lattice, time-based cost model, predicate ordering, coarse-to-fine refinement (`Plan::with_refine`), speculative read-ahead, range coalescing, soft `Memory` accounting, cross-scan `values::Store` caching, and random-access `Gather`.
- **Hosts (`scandal-datafusion`, `scandal-duckdb`, `scandal-polars`)** supply workers, storage reads, monotonic nanosecond timestamps, memory limits, expression lowering, and batch export.

Table formats (`scandal-delta`, `scandal-iceberg`, `scandal-lance-table`) resolve data and delete files through the same `Formats` registry, so a single table can combine different registered file formats under one scan.

## 2. Key mechanisms in the core

- **Unified evidence lattice:** Zone maps (`ZoneTable`), page indexes, Bloom filters and Murmur3 buckets (`Evidence::Membership`), sort orders (`Evidence::Sorted`, `Evidence::FieldOrder`), shared dictionaries (`ColumnPlan::dict`), snapshot-verified candidate indexes (`Evidence::Index`), and monotone dynamic advice (`Advice`) all meet into one per-field `Domain` in any arrival order, preserving SQL three-valued logic, enclosing struct validity, host `FloatOrder`, and row deletes.
- **One cost unit (nanoseconds):** `scandal_core::Link` fits startup latency and transfer rate live from host read timestamps. One time model orders filter conjuncts (keeping fallible tests behind guards), prices optional proofs and page-index refinements, and gates speculative companions behind exposed waits.
- **Late pull-read formation:** Pending needs stay as weak references at zero read-buffer charge until the host calls `Scan::next_read(now)`. Only then does ScanDAL drop cancelled needs, serve hits from `live::Index`, coalesce adjacent spans of one object revision, charge soft `Memory`, and issue a `Read` token.
- **Deadlock-free soft memory:** Concurrent scans in a host pool share one `Memory` bank. Each scan's earliest unfinished delivery and its transitive dependencies may always borrow; speculative work waits for a refund or promotion.
- **Typed page decoding and direct output:** Codecs can return ordinary Vortex arrays or write selected values directly into typed `Destination` buffers (and defer dictionary index expansion with `destination::Packed` and `IndexStream`) when avoiding intermediate materialization pays off.
- **Physical positions and `Gather`:** `Directory` assigns disjoint `2^40`-strided address ranges to files without eager footer reads. `Plan::deletes` hides deleted rows without renumbering addresses. `Gather` serves arbitrary batches of physical positions across overlapping batches while sharing block decodes.

## 3. Supported formats and hosts

- **File formats:** Parquet (`scandal-parquet`), Vortex (`scandal-vortex`), Lance V2.1/V2.2 (`scandal-lance-file`), checkpointed `.duckdb` files (`scandal-duckdb-format`), Arrow IPC (`scandal-arrow`), plus reference formats (`scandal-tablet`, `scandal-toy`).
- **Table formats:** Delta Lake (`scandal-delta`), Iceberg v2/v3 (`scandal-iceberg`), and Lance tables (`scandal-lance-table`).
- **Hosts:** Apache DataFusion 56 (`scandal-datafusion`), DuckDB v2.0 (`scandal-duckdb`), and Python Polars 2.2 (`scandal-polars` and `python/scandal`).

## 4. Benchmarks and known cases

Paired SF10+ multi-file comparisons (TPC-H SF10, 100M-row ClickBench, TPC-DS SF10, and Iceberg on local and simulated object storage) are tracked in [`benchmarks/results.json`](../benchmarks/results.json) and rendered to [`benchmarks.html`](benchmarks.html). All published suite cells are currently pending.

Known host planner interaction: DuckDB picks a worse join order for TPC-DS Q17, Q25, Q29 and Q72 on Parquet when given more accurate estimates from ScanDAL.
