# The owner's design

Every design and review is checked against this page first. A design may say what a line costs. It may not drop, weaken or replace one: that is a question for the owner.

| Requirement | What follows |
| --- | --- |
| Everything fetched or decoded has an idempotency key | Both byte ranges and decode work are keyed so identical work can be deduplicated and reused. |
| Formats work out keys and scopes, and the engine drops by scope | Formats may supply both keys and scopes; the engine evicts and releases cached values when their scope ends. |
| Formats are fully declarative | ScanDAL owns all orchestration. Format APIs stay simple and describe structure, dependencies, evidence and decoding without scheduling or control flow. |
| Explore just enough to feed I/O, and issue I/O just enough to feed work | Keep enough work queued that execution does not stall waiting for I/O, without working so far ahead that unneeded work is done before pruning or limits rule it out. |
| Workers choose work by queue lengths and drain speeds | Adapt stage choice from live queue lengths and drain speeds so queues stay small while remaining populated. |
| ScanDAL spawns no threads and owns no resources | Hosts receive I/O requests to orchestrate and choose how to run them: DataFusion uses object_store or local Rust files; DuckDB goes through DuckDBFS, driven either by async tasks or by workers when the table function is polled. |
| Hosts pull reads when ready to start one | Coalescing, cancellation, memory charging and request formation happen only when the host asks, never into an outbox queue of formed requests sitting idle. |
| ScanDAL controls I/O concurrency, selection, size and memory | ScanDAL decides how many reads are outstanding, which spans to issue, how large each read is and its memory budget. The host decides who executes reads and may state an upper limit. |
| Concurrency and worker counts are discovered adaptively at runtime | Never hard-code reader counts or fit parameters to one machine, hardware configuration, access pattern or benchmark. |
| Roles are steady, and I/O is one of them | Workers stay in the same role across consecutive turns (for example, I/O, frontier and CPU roles in steady state) to minimize work stealing and contention. |
| One cost-weighted lattice of evidence covers all row selection and exclusion | Any plan node may contribute zero or more pieces of evidence that tighten the lattice. Return on cost orders conjuncts, uses zone maps early and skips expensive indexes when few rows remain. |
| A projection segment starts once the lattice covers it | As soon as every row of a projection segment is decided in the lattice, the segment is eligible to read and decode without waiting for unrelated rows. |
| Bytes may be fetched ahead of a decision; decoding waits | When reads are about to run dry, the engine may fetch likely payload bytes before the decision settles, while keeping decoding behind the decision. |
| A dictionary column is a first-class plan node | Represent dictionary-encoded columns directly as a dictionary plan node (Plan::Dict) rather than hiding them inside opaque leaves. |
| Deletes are a plan variant whose deletion mask is itself a plan | Model row deletion as its own plan variant carrying a child plan rather than attaching a materialized row set to plan nodes. |
| Separate validity is a plan | Represent out-of-line validity masks as a plan node so validity shares the same scheduling, caching and expression rules. |
| Aggregates are always pushed down | Give ScanDAL full visibility of aggregate requests so it can short-circuit through zone maps or other metadata techniques whenever possible. |
| Expressions split along plan structure into codes, values, offsets and elements | Use dictionary and list plan nodes to split filters and output expressions and push each part down to the domain where its inputs live. |
| Hosts pass output expressions, aggregates and unnest into ScanDAL | Expose output projection expressions, aggregates and unnest pushdown through the scan emit contract so ScanDAL plans and splits them uniformly across hosts. |
| Explicit states and no futures in the core | Keep core state machines explicit and synchronous so the separate frontiers stay visible instead of hidden inside async futures. |
| Mistakes are prevented by the API and architecture | Encode ownership, lifetimes and invariants in types and structure so recurring defect classes cannot be written rather than patching them. |
| Surprising results indicate an underlying defect in the model | Diagnose the false assumption behind unexpected behaviour or performance before changing code or adding special cases. |
| Common formats, queries and happy paths come first | Prioritize mainstream formats, queries and normal execution paths before edge-case recovery or exotic encodings. |
| No global lock; scale to very high core counts | Avoid global serialization across workers—for example via work-stealing or lock-free adaptive queues—so throughput scales to ultra-high core counts. |
| Worker counts beyond the core count are out of scope | Measure and optimize scaling from one worker up to the hardware core count; oversubscribed worker counts do not drive design decisions. |
| Work units are sized dynamically: start big and split tails at plan-hinted boundaries | Plans expose natural split points such as pages within a Parquet column chunk, and splitting may occur even after an initial cheap open or decode step. |
| Work division is settled by focused experiments and adversarial design review | Neither late region splitting nor the earlier fixed units are assumed. Use tight experiments rather than full benchmark sweeps to prototype and attack competing designs. |
| Require no on-disk format changes; default files come first | Support optional extra metadata where available, but prioritize unmodified default files because ScanDAL cannot mandate format changes. |
| Core concepts never overlap; placement must be obvious to a format author | Keep the core conceptually clean with no duplicate mechanisms. Even when a format implements several hooks, it should be unambiguous where each fact belongs. |
| Fix large regressions before adding features, then evaluate probes | Resolve large performance regressions first; next evaluate whether probe pushdown and late materialization earn their place, and port probe use cases if they do. |
| Sorted merges are deferred | Omit sorted-run merge and compaction from the current engine and revisit it later. |
| Probes serve index lookups (physical position and primary key) and random access | Support physical pointers (such as row group plus row offset) for cheap lookups, primary keys where addresses must survive compaction, and random access workloads such as shuffled model training. |
| Judge features by the workloads that need them, not only traditional benchmarks | Do not reject a capability—such as probes or random access—just because TPC-H or ClickBench does not exercise it. |
| A position may be a row offset or a format-defined address | Allow a scan to emit either a row offset or format-specific addressing information that is passed back to the same source for late materialization, as DuckDB table functions do. |
| Probes may be separate drivers sharing host memory and threading conventions | Random access (which may not need cursors) and sorted probes do not have to be forced into the scan driver; share the scan engine only where the execution model genuinely fits. |
| Consolidate shared concepts and expose differences only when needed | Unify common mechanisms such as pricing across zone maps and other pruning evidence where they behave the same, and expose distinct concepts only when a format or host requires them. |
| Host integrations supply resources and push everything down; ScanDAL makes all scan decisions | A host supplies CPU, drives the engine from its threading model, runs requested I/O, lowers expressions, exports batches to host vectors and pushes down everything possible—adding host optimizer rules (such as DataFusion Top-N) that recognize shapes and hand them over without pricing—so ScanDAL decides uniformly across all engines. |
| Memory limits are soft for now | A read or decode may overshoot and values held by cells need not be strictly charged; strict memory bounds are deferred to a much later version. |
| Keep host file access behind a minimal API if practical | Integrate tightly with each host's file access while avoiding ad-hoc per-adapter file-handle caching differences where possible; desirable if it fits cleanly, not strictly required. |
| One evictable store keeps reusable metadata across files and scans | Footers, page indexes, dictionaries and delete pages share one reuse mechanism that evicts under pressure and serves later scans, aimed at reuse rather than an exact memory cap. |
| Remote file replacement checks are deferred | Handling remote files replaced during or between scans will later use optional per-object etag and version metadata (as in object_store) with conditional If-Match reads and no extra requests. |
