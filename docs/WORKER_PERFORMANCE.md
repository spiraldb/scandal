# Worker dispatch measurements

Run the ignored production-worker test in isolation. Use the same test source on the parent revision (`19969ed`) and the candidate. Save both executables from the Cargo output before switching versions. Run the same test arguments on each executable in alternating order. No SQL engine or external dataset is required.

```sh
export CARGO_PROFILE_SAMPLY_CODEGEN_UNITS=16
export CARGO_PROFILE_SAMPLY_DEBUG=line-tables-only
export CARGO_PROFILE_SAMPLY_INCREMENTAL=false
cargo +ohm test -p scandal --features tokio --profile samply --test worker_matrix -- \
    --ignored --exact perf::subsystem_matrix --nocapture
```

## What the measurements include

The driver reuses a pool of fixed threads or a Tokio runtime. Each sample starts before binding and layout construction. Setup includes worker creation. First output measures the earliest nonempty batch materialized by a worker. Total includes collecting all worker outputs, but excludes sorting and oracle checks. All paths use a reusable execution context. For the initial experiment each worker copied rows into a growing vector. Set `SCANDAL_PERF_COPY=1` to exercise that sink. The default retains materialized Vortex batches and defers the scalar copy to the oracle. Sink allocation, unequal work distribution and host scheduling can dominate short samples.

Flat and lazy scans emit 256 groups of 4,096 generated row IDs. The filter keeps IDs at or above 524,305. It splits only one group. Direct partitions those groups statically and uses the same leaf and Vortex expression without scheduling. It helps estimate overhead. The million-child case instead reads an ordered 2,055-row prefix and fails on an unnecessary fourth expansion. The test checks each worker's order and the combined multiset. It cannot establish global arrival order from a collection of per-worker vectors.

## Local experiment

Apple M5 Max, macOS 27.0.1, Ohm 1.100.0-16, optimized development profile above. Sampling at 2 kHz with samply showed allocator activity under Vortex buffers and worker polling, and frequent admission and compute dispatch. The experiment keeps leaf decoding intact. It shares immutable compute handles, retains slot storage on synchronous paths, checks a local admission limit before reading shared state, and defers waiter construction until blocking is possible.

With row copies timed, the first eight invocations ran in ABBA BAAB order with A as the parent. Each invocation rotates the paths with two warmups and twelve measured rounds. The table reports median total microseconds across 48 samples per cell, parent → candidate. Smaller is better.

| Driver | Path | 1 worker | 2 | 4 | 8 |
| --- | --- | ---: | ---: | ---: | ---: |
| Fixed | Flat dense | 560 → 542 | 499 → 445 | 422 → 448 | 469 → 468 |
| Fixed | Lazy dense | 562 → 548 | 517 → 473 | 379 → 356 | 472 → 460 |
| Fixed | Flat filtered | 616 → 588 | 773 → 701 | 562 → 514 | 514 → 494 |
| Fixed | Lazy filtered | 611 → 590 | 799 → 720 | 576 → 526 | 520 → 492 |
| Tokio | Flat dense | 545 → 533 | 481 → 446 | 422 → 369 | 457 → 445 |
| Tokio | Lazy dense | 542 → 529 | 505 → 471 | 394 → 376 | 447 → 440 |
| Tokio | Flat filtered | 623 → 606 | 757 → 702 | 561 → 512 | 528 → 498 |
| Tokio | Lazy filtered | 631 → 609 | 775 → 714 | 571 → 523 | 529 → 492 |

The four-thread fixed dense flat case regressed 6.1% in this sample. Medians of the four individual invocations ranged from 383–497 µs on the parent and 358–476 µs on the candidate. The distribution has two clusters. A second run with reversed launch order measured 401 → 449 µs (+12.2%). With one Tokio worker the repeat also saw a 16.7% dense flat increase alongside a 20.3% increase in the direct control.

## Isolating the sink

A separate ABBA BAAB run retained materialized batches in both binaries. The scalar flattening pass ran after timing. Here are median elapsed microseconds over 48 samples per cell.

| Driver | Path | 1 worker | 2 | 4 | 8 |
| --- | --- | ---: | ---: | ---: | ---: |
| Fixed | Flat dense | 245 → 231 | 346 → 273 | 204 → 169 | 296 → 284 |
| Fixed | Lazy dense | 245 → 234 | 378 → 293 | 212 → 180 | 311 → 289 |
| Fixed | Flat filtered | 554 → 529 | 732 → 670 | 485 → 463 | 465 → 424 |
| Fixed | Lazy filtered | 552 → 533 | 756 → 693 | 499 → 474 | 467 → 436 |
| Tokio | Flat dense | 243 → 233 | 305 → 244 | 196 → 163 | 287 → 263 |
| Tokio | Lazy dense | 244 → 235 | 322 → 260 | 207 → 177 | 303 → 271 |
| Tokio | Flat filtered | 555 → 526 | 693 → 662 | 490 → 459 | 471 → 427 |
| Tokio | Lazy filtered | 552 → 527 | 712 → 677 | 501 → 473 | 475 → 424 |

The four-thread fixed flat dense result changes direction with the sink. This experiment cannot isolate the relative effects of allocation, copying and work distribution. Eight workers also take longer than four on every dense path in this small workload. Keep the copying regression visible in rollout decisions. These measurements do not establish scalability, database performance or a win against the original release.

## Worker ownership and shared probe kernels

Compared the refactor with `1921fa9c` on a shared Linux x86-64 host using the optimized profile above and Ohm 1.100.0-16 with `-Zohm-defaults=no`. For each configuration, take the median elapsed time per build, then the geometric mean of candidate-to-baseline ratios across configurations. Positive percentages mean slower.

| Worker path | Alternating builds | Concurrent builds, swapping CPU groups |
| --- | ---: | ---: |
| Direct control | +11.3% | +2.2% |
| Flat | +10.9% | +2.0% |
| Lazy | +11.4% | +3.4% |
| Million-child prefix | +35.0% | +1.7% |

The first run used ABBA BAAB on CPUs 8–15. The control also slowed, so the repeat ran both executables together on CPUs 0–7 and 8–15, swapping placement in ABBA order. Both used 48 samples per configuration per build. The prefix opened exactly three children throughout. The timing differences varied with placement and load. Small regressions remain possible.

On CPU 12, alternating the ignored `merge_scaling` and `probe_zone_scaling` tests for eight invocations per build gave −3.6% and −1.1% respectively. Merge task, page, window and row counts matched. Probe metadata slots, decoded rows, tasks and zone counts matched. Parquet's `sparse_membership_scaling` initially measured +5.7%. A longer repeat with 80 invocations per build and five measured rounds per invocation gave +1.0% with identical page, read and byte counts. All 21 reported GET and byte comparisons in `parquet_sorted_probe_e2e` matched across builds.

## Vortex indexed probes

Compared with `11b2d88d` (the same tree as `ff56e420`) on CPU 12 using the same build and aggregation method. Ten ABBA BAAB sequences gave 40 invocations per build. The serialized Vortex `runend_probe_scaling` test used 1,024 lookups per configuration. Median time per lookup fell in all 16 configurations, with a geometric mean change of −6.6%. These cover whole and sliced leaves, nullable and non-nullable runs, and run lengths from 1 to 16,384 rows. Each lookup checked the exact matching range. All seven reported comparisons in `sorted_probe_e2e` matched on rows, zones, GETs and bytes.

The separate `probe_zone_scaling` random probe control measured +0.8% overall. The two cold 512-chunk cases measured +3.5% and +3.3%. Metadata slots, decoded rows, tasks and zone counts matched throughout. This control does not use the Vortex sorted leaf. The timings cannot rule out small regressions.

## Moving format decisions into Scandal

Compared optimized builds against `b4062bbb` on the same shared Linux host. Each pair used the same CPU with builds alternating in ABBA BAAB order. The table reports the median of each executable's reported times. Negative changes mean less elapsed time.

| Workload | Baseline | Candidate | Change | Physical work |
| --- | ---: | ---: | ---: | --- |
| Vortex nested split planning | 2.26 µs | 2.12 µs | −6.4% | 8 windows in both |
| Vortex wide split planning | 25.31 µs | 24.10 µs | −4.8% | 64 windows in both |
| Sparse positional deletes, 1,024 fetches | 49.62 ms | 45.65 ms | −8.0% | 500 matches among 1,000 survivors per fetch |
| Dense positional deletes, 32 fetches | 61.12 ms | 32.36 ms | −47.1% | 500,000 matches among 1,000,000 survivors per fetch |
| DuckDB demand scan, unknown length | 3.35 ms | 3.39 ms | +1.1% | 30 GETs, 1,454,080 bytes in both |
| DuckDB demand scan, known length | 3.38 ms | 3.33 ms | −1.5% | 30 GETs, 1,454,080 bytes in both |

On CPU 12, `measure_cold_split_windows` ran 40 times per build with 501 fresh split plans per fixture. Constructing empty child results for flat chunks initially cost 34% on the wide layout. The final version walks consecutive chunk lengths directly. The positional delete comparison used 20 invocations per build with 500,000 sorted positions through the Iceberg adapter. The core `position_mask_work` test retains the same selections for timing just the intersection. Independent searches avoided a slowdown from carrying the previous search position across sparse lookups.

On CPU 9, `paired_wide_scan` ran 12 times per build with 41 samples per input. The eager control changed by +0.8% and −1.8% respectively. These small differences do not establish a speedup.

The in-memory `benchmark_rejected_async_window` compared early and residual filtering within the same executable. Across 24 invocations of 101 alternating pairs, early filtering reduced the median from 134 µs to 98 µs and skipped the payload read. Both returned zero rows. The fixture reads 8 bytes per column and measures worker overhead, so the timings do not predict storage latency.

## Page refinement, cache reuse and window selection

Compared optimized `samply` builds against `c2fdddb8` on CPU 12 of a shared host. Temporary timing loops ran in ABBA BAAB order. Times are medians of the per-invocation medians. Counts below give invocations per build × trials per invocation.

| Workload | Samples | Baseline | Candidate | Physical work in both |
| --- | --- | --- | --- | --- |
| Parquet Bloom acquisition | 12 × 17 | 105.55 ms | 105.45 ms | Identical requests, bytes and dispatch counts before first completion in all 20 cases |
| Parquet worker handoff | 12 × 17 | 4.08 ms | 4.04 ms | One read covered all four key indexes |
| Decoded segments, 100,000 mixed accesses | 32 × 7 | 19.61 ms | 19.63 ms | 25,139 decodes, 24,995 evictions, 4,096 pinned bytes and 32,768 transient bytes |
| Vortex nested cold splits | 32 × 501 | 3.78 µs | 3.75 µs | 8 windows |
| Vortex wide cold splits | 32 × 501 | 41.84 µs | 40.67 µs | 64 windows |

A separate comparison isolated the boundary page FIFO move using the same CPU and launch order with `opt-level = 3` for Scandal and Parquet in the `ci` profile. Across 16 invocations per build and 15 trials each, 400,000 synthetic accesses took 69.70 → 68.27 ms. Both builds recorded 199,992 hits and 200,008 misses. The misses represented 28,673,146,880 bytes of potential decompression per trial. The loop performed no storage reads. Timing noise precludes a speedup claim for the cache, split and page acquisition comparisons.

The [mixed key page regression](../crates/scandal-parquet/src/format/tests/acquisition/refinement.rs) stalled on the baseline. After consuming the resident proof once, the worker advanced to the cold payload offsets and returned all 29 matching rows without rereading key metadata.

### Constructing window selections

Timed only `window_selection` construction with no I/O. Each build ran 12 invocations with 16 repetitions for sparse inputs and 32 for alternating sorted indices. Times are medians of the per-invocation averages. Matching cardinalities were checked outside timing. The sparse window started at `2^33 − 512` with 100 evenly spaced positions across 100 million rows.

| Selection | Baseline | Candidate |
| --- | --- | --- |
| Sparse sorted exclusions | 30.81 ms | 0.19 µs |
| Sparse Roaring inclusion | 26.43 ms | 5.79 µs |
| Sparse Roaring exclusion | 30.30 ms | 6.06 µs |
| 1M alternating sorted indices, inclusion | 2.20 ms | 1.12 ms |
| 1M alternating sorted indices, exclusion | 2.98 ms | 1.13 ms |

Pointwise `RoaringTreemap` iteration slowed dense selections. Scandal now fills bitmap runs in bulk and bounds the prefix walk before falling back to a tree seek. The first three fixtures cover one million rows starting at `2^33 − 512`. The late alternating fixture covers the last million rows before `u64::MAX` (exclusive). One point in each of 64 earlier high-word partitions forces a tree seek.

This independent comparison ran the old Vortex `selection.row_mask` and complement path alongside Scandal in one optimized `samply` binary on CPU 12 of the same shared host. Workspace crates used 32 codegen units and no debug symbols. Times are medians of six invocation means, each with 32 calls per path per case in ABBA BAAB blocks. Neither path performed storage I/O. Exact `RowSet` equality and cardinality were checked outside timing.

| Dense Roaring selection | Vortex | Scandal |
| --- | --- | --- |
| Alternating inclusion | 6.24 ms | 2.56 ms |
| Alternating exclusion | 6.21 ms | 2.56 ms |
| 99.9% included | 12.40 ms | 53.60 µs |
| 99.9% excluded | 12.29 ms | 53.24 µs |
| Four disjoint runs of 125,000 rows, inclusion | 6.24 ms | 23.28 µs |
| Four disjoint runs of 125,000 rows, exclusion | 6.21 ms | 22.80 µs |
| Late alternating inclusion | 6.24 ms | 5.95 ms |
| Late alternating exclusion | 6.20 ms | 5.96 ms |
