# Scan engine sweep

December 16, 2026 · Xeon 2.80 GHz · local NVMe · eight CPUs

## What changed in SQL

[Individual observations](scan-sweep.csv) include the native runs on both builds. Times below are geometric means of per-query median latencies in milliseconds. Wins count strict comparisons against the native reader measured alongside the stack. Small differences can easily change sign.

| Host | Format | Suite | 10a89a70 | Stack | Change | Native | Wins |
|---|---|---|---:|---:|---:|---:|---:|
| DataFusion | Vortex | TPC-H | 45.18 | 42.28 | −6.4% | 46.19 | 11/22 |
| DataFusion | Vortex | ClickBench | 13.76 | 12.70 | −7.7% | 18.33 | 8/9 |
| DataFusion | Parquet | TPC-H | 75.76 | 75.88 | +0.2% | 82.61 | 14/22 |
| DataFusion | Parquet | ClickBench | 19.38 | 18.80 | −3.0% | 26.12 | 6/9 |
| DuckDB | Vortex | TPC-H | 40.13 | 35.86 | −10.6% | 40.27 | 16/22 |
| DuckDB | Vortex | ClickBench | 15.79 | 14.81 | −6.2% | 15.28 | 5/9 |
| DuckDB | Parquet | TPC-H | 65.78 | 63.69 | −3.2% | 62.17 | 7/22 |
| DuckDB | Parquet | ClickBench | 27.01 | 26.93 | −0.3% | 29.17 | 5/9 |

The clearest gain was Vortex. ClickBench Q23 fell from 89.2 to 71.7 ms on DataFusion and 80.9 to 67.6 ms on DuckDB. DuckDB Parquet still trails native TPC-H overall. Regressions include DataFusion Parquet Q7 (131.8 to 142.8 ms), DataFusion Vortex CB-Q29 (93.9 to 99.9 ms) and DuckDB Parquet Q1 (77.1 to 79.9 ms).

### Why dense Parquet selection matters

On DuckDB TPC-H Q1 the initial selective decoder regressed to about 130 ms. Unpacking a touched block of 32 codes at a time still took 121 ms in a short diagnostic. A 997 Hz software CPU-clock profile of that experiment across all four readers put 10.37% of samples in the dictionary page loop and 6.85% in the per-position cursor. The baseline and experiment recorded about 34k and 41k samples respectively, with no reported lost samples. These are process-wide CPU samples. They cannot establish off-CPU wait time.

The revised all-present bitmap path uses bulk unpack and vectorized compaction once the number of selected positions could touch every block. Sparse masks can skip whole blocks. Null levels still map logical positions to present codes. The decoder validates the codes it consumes. DataFusion Parquet Q1 improved from 144.2 to 134.4 ms in the paired sweep. The block crossover remains a heuristic.

## Host and cache checks

The host benchmark scans six million rows. One early 16-worker run failed with a cancelled host read. Inspection found a pump per partition draining a shared scheduler. A retiring partition could stop a pump with a sibling's request. The corrected harness shares one pump across the asynchronous partitions of each scan. A join set cancels sibling tasks on early errors. Both revisions completed the same corrected harness. Concurrent timing is variable and a successful run cannot prove absence of all cancellation races.

| Operation | Format | Baseline ms | Stack ms |
|---|---|---:|---:|
| NVMe Arrow stream, 8 workers | Vortex | 20.76 | 18.66 |
| NVMe Arrow stream, 16 workers | Vortex | 17.28 | 18.22 |
| NVMe Arrow stream, 8 workers | Parquet | 45.31 | 51.73 |
| NVMe Arrow stream, 16 workers | Parquet | 46.64 | 50.39 |
| Simulated 30 ms storage, dynamic join at 0.1% | Vortex | 101.70 | 102.18 |
| Simulated 30 ms storage, dynamic join at 0.1% | Parquet | 110.80 | 118.69 |
| Simulated 30 ms storage, LIMIT 100 | Vortex | 96.71 | 96.45 |
| Simulated 30 ms storage, LIMIT 100 | Parquet | 68.34 | 68.07 |

The 16-worker cases share the same eight CPUs. Both formats released all active bytes in the LIMIT checks. Warm split and aggregate KV hits avoided all GETs on both builds. The warm conjunct hit on Vortex went from one GET to zero. Parquet still had one 0.062 MiB transfer and took 32.47 ms even with a bitmap hit. Reusing a predicate result does not supply projected payload.

## Reproduction

Use the same generated SF1 and ten-million-row ClickBench files in both worktrees. Build the benchmark targets with the samply profile, 16 codegen units and debug information disabled. Pin processes to CPUs 0–7 and set VORTEX_SCAN=v1. Run stack, baseline, baseline, stack. Each SQL process measures three warm repetitions after warmup. DataFusion uses final batch latency. DuckDB materializes the result. Values in the CSV are in process order within each build. The host and KV controls are separate paired runs.

```sh
datafusion_tpch_clickbench --store nvme --df-pushdown-filters true --cb-rows 10000000 --first-batch --partitions 8 --iters 3 --sf 1 --engine df-parquet,vortex-datafusion,scandal-df-pq+opt,scandal-df-vx+opt
duckdb_tpch_clickbench --data-dir target/bench-data --threads 8 --iters 3 --suite all
host_embed_bench --iters 3
kv_cache_bench --iters 2
```

These are development measurements. Some validation builds ran on other CPUs during the sweep. The SQL binaries predate the final NaN fallback guard, exclusive-reader revision checks and empty-batch handling. A separate three-repetition replay on the final binaries covered Q1, Q7, CB-Q0, CB-Q1, CB-Q23, CB-Q24 and CB-Q29 on both hosts. It confirmed the direction of the DataFusion Parquet Q7 regression (131.8 to 137.9 ms) and DuckDB Vortex CB-Q23 gain (84.2 to 67.2 ms). These samples are separate from the six-sample summary. The later host run includes the core guard. Tests cover the final behavior. The SQL sweep does not measure the cost of the remote-reader changes.

## Coverage and decisions

### Scan and storage

* The scan state machine matches physical plans. It can chain resident field work and directly issue typed filter binding, dictionary binding and optional read collection. Admission accepts only a filter continuation. There is no second payload walk to guess whether a format is cheap. Variable inputs and expensive format work retain compute dispatch. Projection and decode can already execute in the same turn when no input is missing.
* Terminal projection borrows the output expression, avoids populating a dying cache and slices contiguous selections. The dictionary cache is lazy. Conjunct sampling coordinates trials across workers. Physical field plans remain cached by their sources. Resolving projection masks can still occur twice because a proof or a staged list can change the required fields.
* Ready compute and I/O continuations have separate queues. Shared accounting and metered wakeups remain where retirement, sponsorship or the last worker changes other workers' ability to run. Waiter notification traverses live registrations. Broadcast retains its ordering barrier. LIMIT tracks incremental coverage in the ordered buffer and signals cutoff changes. Repeated prefix walks motivated this change. Swapping in another tree such as bbtree would leave those walks intact.
* Cancellation records touched stripes, groups withdrawals and checks shared retention ownership. Unmetered host buffers keep their owner wrapper because even an uncharged read may carry a foreign destructor. Driver polling has a fast positive readiness check. The idle transition still synchronizes with publication. Host accounting uses distinct host pools with shared device grants. Completion keeps a second lock acquisition where publishing the result can invoke foreign code. Metered slab retention follows its owners and budget so admitted sibling reads keep their grants.
* Sharding uses different hash bits from bucket selection. Variable-size S3-FIFO uses one capacity domain so a valid large item fits. Known-size block caches can shard within both tier limits. Clock promotions stay in place and eviction rotates across shards before taking pinned data. Flight followers use shared lookup. Explicitly resident KV lookups avoid a future. Roaring encoding, second-hit marking and fingerprint checks avoid redundant work.
* Row sets cache run lengths, merge ordered positions, avoid materializing bitmap runs and intersect point ranks directly. Probe kernels reuse monotone search progress, handle null ordering and avoid an ALP patch rescan. Dictionary masks share bounded lookups. Zone extrema use batched row-key encoding.

### Readers

* Vortex opens through common file planning, uses a shared typed zone table and caches decoded facts per file. Resident proof columns serve repeated requests. Scalar facts are still available once per table for cross-field evidence. A clipped row range cannot promote a local proof to the whole file. File statistics check the path, dtype and nullable ancestors. NaN-including extrema require compatible states. Passthrough output preserves file statistics when supported.
* Segment retention follows physical sharing and list ownership. Slots reuse deserialized children, split keys cover every selected column and ALP probing uses typed metadata. Removed the unused canonical cache, dummy segment source, variant stub and announcement code. The public Vortex bridge remains live.
* Parquet keeps the pinned library's sparse index machinery. Validated locations and shared schema and dictionary state reduce rework. Seek hints follow projected leaves and resident indexes. Page selection seeks to the window, checks the boundary cache before slicing and consumes indexed pages incrementally. CRC verification stays on the pooled path. Packed levels, wider AVX2 unpacking, integer expansion, selected UTF-8 and borrowed dictionary comparisons remove intermediate work.
* One flat dispatch uses parquet-rs with specialized dictionary and selected-view paths. Plain decoding still serves mixed and dictionary payloads. The post-decode list shell swap is gone. Parquet probes live separately from chunk lowering. The worker, registry and passthrough writer remain large. Moving unrelated methods or splitting the public LazyNode contract would add migration cost without retiring a second decision path. The boundary cache retains a lock for its shared capacity. Iceberg distinguishes resident delete positions from deferred mask creation and uses a masked constant for defaults.

### Hosts

* Tokio separates the one-item compute checkpoint from coalescing and time-based yielding. A finite host grant gets a bounded reduction opportunity to avoid parking the sole releaser. The pump borrows inline requests and allocates cache output after a hit. A long-lived host can supply its executor. The fallback has two threads because a shared scan may outlive a caller's transient runtime.
* DataFusion uses task batch settings and finite memory pools where it creates the scheduler. An unlimited pool does not require reservations. Arrow export reuses context and target order, rejects null parent rows and retains reconciliation for nested placeholders. Dynamic predicates request their own inputs, IN values convert in batches, and AVG can reuse count arrays. Integer arithmetic keeps DataFusion's overflow semantics while compatible enclosing expressions stay visible.
* DuckDB conversion maps are small and reusable. Shared and recursive exports still need synchronization. Nullable dictionary codes use an added null slot when eligible. Cached dictionary storage must be flat even for constant and run-end values. Boolean export and join filters pack bits in bulk. The scan drains empty data batches before returning to C++. DuckDB-owned buffers can outlive the call, so arbitrary external vector wrappers cannot be overwritten on the next call.
* Single-file bind proofs retain a local handle, validate the revision and size on a new handle, or retain an exclusive unversioned handle. A mutable unversioned endpoint is only as stable as the underlying handle. Directory members are rediscovered at execution. A path and file length cannot validate a cached local footer. The native Vortex readers remain comparison controls. DuckDB's context-free malloc API supplies neither a general aligned allocation contract nor query memory accounting. The aligned Rust fallback and FFI unwind boundaries remain.
