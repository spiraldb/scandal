# What should ScanDAL measure next?

A reader should be able to decide whether to change a reader, a setting or a file layout. The most informative result is often the point where the preferred choice changes. Start with those comparisons. Keep [all SQL results](../docs/queries.html) as a regression record and a way to challenge the examples.

## Critical review of the current evidence

This is a review of the measurements and the claims a skeptical reader could challenge. The audience questions are hypotheses to test with readers. We have no user study or traffic data here. The examples below use [the six selections](published.json) published in `609097ad` from engine revision `8cb0c595`. They describe that capture only.

| Reader's objection | What the data actually supports | Editorial decision |
| --- | --- | --- |
| “I use LIMIT for previews. Why should I switch readers?” | For 1,024 taxi matches, DataFusion Parquet took 18.4% longer locally and ran 2.76× faster on public S3. The query aggregates its matches, so its first output cannot tell us when a preview would paint. | Lead with the reversal. Add a streaming result and measure cancellation before claiming a faster preview. |
| “A 33.6× faster cache sounds too good.” | On simulated storage, Vortex’s warm median fell from 33.97 to 1.01 ms. Ten batches including cold traffic took 381.03 vs 157.54 ms, a 2.42× gain. Parquet spent 1,727.93 vs 1,715.69 ms overall. | Show both formats and the total beside the warm result. A short trace cannot establish a production p99. |
| “Does 3.11× justify enabling a particular rule?” | Q24 on Vortex improved from 38.638 to 12.429 ms with the full DataFusion rule set. Q1 on Parquet went from 8.832 to 13.032 ms. The 22-query TPC-H geometric means barely moved. | Put the scope of the switch next to the result. Keep targeted historical studies separate. Require a plan and a one-rule comparison for attribution. |
| “Will the cloud bill fall if elapsed time falls?” | With simulated latency, Q6 used 82 vs 196 GETs but requested 52,147,218 vs 48,057,547 bytes. Q2 used 100 GETs on both sides, with peak concurrency of 94 vs 8. | Show request counts, bytes and elapsed time together. Requested bytes alone cannot support a billing claim. |
| “A 2.17× faster merge sounds like a throughput win.” | With simulated delays, smaller pages cut time to first batch from 304 to 140 ms and increased total time from 306 to 2,175 ms. The harness excludes writing the output file. | Give first batch and completion equal prominence. Keep the output boundary explicit. |
| “Can I expect this S3 number next Tuesday?” | The four warm DataFusion Parquet LIMIT samples ranged from 52.8 to 201.2 ms for ScanDAL and 112.7 to 258.0 ms for native. Setup is outside the timer. Runs went from GCP to public S3. | Publish the range and raw samples. Separate cold start, steady state and real network variability. Repeat on a same-region deployment. |

A suite average hides three things a buyer cares about. A 2× gain on a 1 ms query saves less time than a 10% improvement on a second-long query. A warm median can exclude precisely the cold call a user waits for. A speedup against native Vortex can coexist with a regression against ScanDAL with a rule disabled. Show both clocks, identify the denominator and keep losses visible.

## Publication order

1. **Workloads** answers a decision with two contrasting conditions. Link to the full measurements and show how the winner can change. Choose the question and comparison before looking at a new run. Preserve the example even if the reversal disappears.
2. **By feature** connects a mechanism to a control, a related end-to-end workload and the chapter that explains it. Label the evidence as a measured setting change, a whole-reader comparison or a historical study.
3. **SQL results** keeps every measured query, per-suite geometric means, absolute medians and slower-query counts. Keep TPC-H and ClickBench separate. Retain the nine-query selection label and disclose missing pairs. The results are development measurements, outside official benchmark certification.
4. **Raw evidence** links the run manifest, timings, result checks and exact revision. Keep historical figures dated or explicitly labeled historical. Retire a headline when the relevant baseline disappears.

## First three experiments

### 1. When should I enable the optimizer?

Start with the current [DataFusion harness](../crates/scandal-bench/benches/datafusion_tpch_clickbench.rs), [targeted rule checks](../crates/scandal-bench/benches/optimizer_rules_bench.rs) and [per-rule switches](../crates/scandal-datafusion-adapter/src/optimizer.rs). Keep the reader, input, build, worker count, cache policy and query fixed. Capture three configurations per candidate rule. Run all rules off, all on and all on except the candidate. Add candidate-only when interactions matter.

| Rule | Positive case | Control that can erase the advantage | Evidence to retain |
| --- | --- | --- | --- |
| Top-K zone ordering | Order by a clustered key, limit 10 | Shuffle the key or request most rows | Plan ordering, cutoff updates, zones skipped and bytes |
| Aggregate pushdown | Min/max with exact summaries | Remove usable statistics or add a residual predicate | Physical aggregate, partials used and rows decoded |
| Nested field projection | Read a ZIP inside a wide struct | Read every sibling | Requested field mask, physical columns and bytes |
| Sorted probe join | Sparse semi-join against sorted keys | Dense keys, shuffled build side and anti-join | Join mode, matching ranges and output rows |
| Unnest pushdown | Project one field from repeated records | Retain the entire element | Physical plan, expanded rows and allocations |

Run the target and counterexample first on local NVMe for both formats, then repeat the I/O-sensitive cases with 30 ms simulated latency. Record the feature flags used to build each binary. Mark unsupported configurations explicitly. Store the optimized plan or a stable extracted record of each rule firing. A rule can be enabled without matching. A plan change can be real without saving time.

Publish the incremental speedup as time without the candidate divided by time with it. Retain the bundle speedup separately. Do not add contributions across interacting rules. Link Q24, Q2 and the largest observed regressions to their actual plans before tagging them with individual rules.

### 2. When do fewer matching rows mean fewer reads?

Use one deterministic event dataset with a narrow numeric filter and a wide string payload. Keep the output IDs and checksums constant across layouts. Compare clustered and shuffled matches at 0%, 0.1%, 1%, 10%, 50% and 100%. Run a narrow projection and a wide projection on Parquet and Vortex. Start with one file on NVMe and simulated 30 ms storage. Hold compression, page sizes, memory limits and worker counts fixed within pairs.

Report requested bytes, range reads, pages decoded, time to first batch and total time. Plot the two layouts against match rate. Include the full scan and any point where late materialization loses. Use a force-early control on the same reader before attributing the change to materialization. The [earlier scheduling experiment](../docs/performance/predicate-work.md) motivates the layout comparison.

### 3. Is a preview cheaper than a full read?

Keep the taxi filters and add a streaming projection. Request 1, 1,024 and all matches. Compare first output, consumer stop and full drain. Include a cancellation after one batch and measure bytes still fetched afterward. Separate setup and file opening from query time. Compare one large file with many small files at the same total size.

Use local storage, controlled latency and a same-region object store. Keep the public S3 path as a separate cross-cloud experiment. Record region, object count, file sizes and retry counts. Verify the returned rows satisfy the filter and the requested count. For unordered limits, allow different valid subsets. Add a deterministic ordering for exact comparison.

## Next, in priority order

| Reader decision | Experiment | What would change the recommendation? |
| --- | --- | --- |
| How much cache should I allocate? | Replay one seeded trace with no cache, constrained memory and enough for the hot set. Vary key skew and cold bursts. | A high hit rate with flat end-to-end time, or a cold penalty that outweighs the savings. |
| How many simultaneous scans can one process serve? | Hold cores and memory fixed. Compare one, four and sixteen clients mixing previews with full scans. | Throughput rises while interactive latency, peak memory or starvation gets worse. |
| How large should merge pages be? | Sweep page sizes and overlap. Include disjoint runs and highly interleaved inputs. Repeat with an output sink. | A page size wins only before the sink or only for the first batch. |
| When should I tune file layout instead of the reader? | Hold the data fixed, vary partition count, sort order and row-group size. Compare a compaction pass with a reader swap. | A layout change saves more bytes or elapsed time for both readers than switching engines. |

## How a result earns a place on the front page

- **Correctness first.** Store the expected cardinality and a content check, or an explicit invariant for nondeterministic output. Reject incomplete comparisons, mismatched datasets and stale binaries. Never turn a missing baseline into a zero.
- **Control ordering.** Rotate paired variants within a session and repeat in independent processes. For initial local studies use at least three processes with five measured pairs each, after a separate warmup. Repeat noisy object-store experiments in several time windows. Publish per-process medians and ranges. Treat differences smaller than run-to-run spread as unresolved. Reserve tail percentiles for longer traces with sample counts.
- **Choose the denominator before capture.** Use the same format and host for a reader swap, the same reader for a feature switch and the same workload for a resource sweep. Report milliseconds alongside speedup. Use an equal-query geometric mean within a suite, never an average across backends or unlike workloads.
- **Identify the bottleneck.** Keep first output, total elapsed time and physical work from the same execution where possible. Disclose CPU model, workers, build profile, cache state, source and data revisions, memory budget, storage model and excluded work. Distinguish simulated delays from public cloud observations.
- **Make it reproducible.** Extend the [capture and publication pipeline](README.md) with validated samples, negative tests and a generated view. Use `python3 -m unittest discover -s benchmarks` and `python3 benchmarks/bench.py render --check` offline. Keep timing out of pass/fail CI. Recheck featured comparisons after reader, optimizer or dataset changes.
- **Test the site with readers.** Ask an engine integrator to decide whether to enable Top-K, a data engineer to pick a layout and an operator to estimate the cost of a cold preview. Have them point to the baseline, a losing case and the raw samples. If they cannot, revise the page before adding another chart.
