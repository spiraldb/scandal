# Benchmark the work ScanDAL can remove

The central question is **what can the host ask ScanDAL to do that its current plan leaves on the table?** Start with the same SQL and inspect the host plan. Identify the missing operation, pass it into the scan, then measure both the work that disappeared and the end-to-end cost. A change of storage or a suite average alone cannot answer that question.

The goal is to make ScanDAL faster across the board. Keep regressions visible in the full results and turn them into engineering work. Choose the featured experiments for the capability they demonstrate. Storage, file layout, worker count and cache state are dimensions of those experiments.

## What a reader should see

1. [Overview](../docs/benchmarks.html) gives the operation, the unit of work avoided and a measured result. Each row opens the relevant experiment.
2. [By feature](../docs/features.html) shows the query, original and rewritten plans in plain language, the baseline, physical evidence, result checks and source. Describe whether the host can already use the feature through another path.
3. [SQL results](../docs/queries.html) keeps all 22 TPC-H and nine measured ClickBench queries, per-suite geometric means, all slower cases and the separate DataFusion rules-off/on comparison. Use this record to detect regressions and find unexplained gaps.

## Adversarial review of the evidence

These are technical challenges to the current claims. They have not been tested in user interviews. The host studies, deterministic tests and the six Xeon suites published in `609097ad` are distinct sources. A timing in one cannot be explained by a counter from another.

| Challenge | What we can show today | What would settle it |
| --- | --- | --- |
| “DuckDB already aggregates. Why move it?” | In the [DuckDB mixed aggregate](../docs/performance/duckdb-aggregates.md), the previous ScanDAL table function delivered a million rows to DuckDB. After pushdown it delivered one. Eight-thread Parquet fell from 10.51 to 3.32 ms. | Repeat with one binary, changing only the rewrite. Show the physical plan, rows crossing the boundary and host CPU. Compare the best native plan separately. |
| “A zone map can prune. Can it answer?” | The [Vortex test](../crates/scandal-vortex/src/tests/vortex_custom_agg_e2e.rs) answers a filtered count, non-null count, sum and sum of squares with zero GETs after open. The writer stored exact partials. The [Parquet test](../crates/scandal-parquet/src/shredded_pack/tests.rs) uses footer counts and extrema. | Demonstrate both through a host. Count metadata traffic separately, remove one statistic, then move the predicate across a boundary. Min/max bounds alone cannot answer a sum. |
| “Maybe this is just a faster sort.” | In the [DataFusion Top-K runs](../docs/performance/evidence/hosts.md), the cutoff reached the reader. Four-worker local Vortex emitted a median 41,536 rows from a million and dynamically pruned 117 zones. Whole-reader time fell from 8.75 to 5.22 ms. | Hold the reader and heap fixed. Compare zone ordering and dynamic filtering independently. Count zones skipped before I/O and distinguish bytes already in flight. |
| “Could a selective filter alone explain this?” | The [late materialization test](../crates/scandal/tests/late_mat_s3_e2e.rs) returns the same ten rows with both policies. Deferring payloads cuts 24 MiB to 3 MiB under simulated latency. | Hold the match IDs fixed while changing physical clustering. Trace distinct payload pages and actual bytes. Report filter cost and additional round trips as well. |
| “Is the probe win just caching?” | The [sorted semi-join](../docs/BENCHMARKS.md) uses 32 keys against six million rows. Its historical 9.87× Parquet figure compares opt-in rules with default ScanDAL. The [row-ID experiment](../docs/benchmarks.html#probes) compares caches on the same probe path. | Hold the cache budget fixed and change only access strategy. Compare a scan plus join, sorted probes and direct row-ID lookup where IDs exist. Verify duplicate and missing keys. |
| “How do I know the rule ran?” | The [targeted harness](../crates/scandal-bench/benches/optimizer_rules_bench.rs) checks for rewritten operators or scan properties. The 62 current Xeon comparisons only record the full DataFusion switch. | Record the applied rules, optimized plan and runtime counters for each timed variant. Connect a query to an individual rule only with evidence for that execution. |

## Next captures, in order

### 1. Follow one aggregate from the host into the zone map

Start with DuckDB’s [H-MIXED query](../scripts/evidence_hosts.tsv) and DataFusion’s filtered aggregate. Use the same logical data and file revision for each pair. Vary hosts and formats in separate groups. Use only aggregates the format can answer exactly.

| Stage | Physical change | Primary measurement |
| --- | --- | --- |
| Host reduction | The host consumes projected values and computes the aggregate. | Rows and bytes leaving the scan, host CPU, completion |
| Pushed reduction | ScanDAL computes partials from decoded values. Disable statistic-based answers for this control. | Rows handed to the host, decoded values, scan CPU |
| Exact partials | Permit stored answers for fully covered zones. | Covered zones, metadata bytes, payload bytes per measure |
| Mixed coverage | Omit one partial or cut through one zone. | Which columns and boundary rows still need decoding |

First use count, min and max on Parquet. For Vortex, add sum and the custom partial only where supported. Start with the eight-zone fixture and predicates `k >= 512` and `k >= 513`. The second case must exclude key 512. Scale up until the avoided payload work dominates setup. Include nulls, deletes, missing statistics, overflow and empty input. Compare exact answers with a row-wise reference. Count open and footer cost even when execution reads no data pages. If the host already answers directly from metadata, report that plan and choose a second query that leaves work for ScanDAL.

### 2. Show how a Top-K cutoff eliminates future reads

Use the latest 32 events, then vary K and the correlation between file order and event time. With the same reader run with neither technique, each technique alone and both together. Keep the host heap and tie policy fixed. Record time to first valid cutoff, zones pruned before a GET, reads already issued, rows leaving the scan, sort input and end-to-end time. Compare the final ordered result with a full sort, including ties. An unordered LIMIT is a separate cancellation test.

### 3. Quantify late materialization

Use a narrow filter and a wide payload. Compare forced eager reads, forced deferral and ScanDAL’s adaptive policy. For each selection rate (0%, 0.1%, 1%, 10%, 50%, 100%), use the same matching IDs in clustered and shuffled layouts. Keep page sizes, codec, worker count and memory budget fixed. Report payload pages fetched, bytes decoded, filter reads, request waves and both first output and completion. The [earlier layout study](../docs/performance/predicate-work.md) motivates this control. Add a host query with a wide projection so the savings are visible above the scan.

### 4. Turn sparse keys into probes

Start with 32 keys in eight clusters. Sweep key count, locality, sort order, misses and duplicates. Compare the host’s default join with the same ScanDAL source, then enable only the sorted-probe rewrite. Count searches, key ranges skipped, payload pages read and emitted rows. Check semi-join, anti-join and null semantics separately. For known row IDs compare direct gather with scanning the same selected rows. Measure repeated access and cache pollution in a second experiment with a fixed trace and memory budget.

### 5. Extend the same method

- Nested projection and unnest pushdown. Select one ZIP code from a wide nested record. Track requested leaves, siblings decoded, expansion and allocation. Compare with projecting the full structure.
- Compressed filters. Hold the predicate and strings fixed, vary dictionary cardinality, and count predicate evaluations, decoded values and CPU.
- Reuse and scheduling. Compare the same selected pages under separate and coalesced reads. Record bytes, GETs, peak concurrency, cancellation waste and first output. Repeat under concurrent scans with a fixed memory budget.

## Measurement and release checks

- **Keep three baselines separate.** Compare the native host plan with ScanDAL for adoption, the same reader with one feature off and on for attribution, and the previous revision for regression detection. Where rules interact, run all enabled except the candidate as well. The [DataFusion switches](../crates/scandal-datafusion-adapter/src/optimizer.rs) are the starting point.
- **Verify each execution.** Save the query, input identity, optimized plan, fired rules, selected rows, output digest and counters together. Reject mismatches. Label unsupported and missing pairs. Never infer a rule from SQL text or a speedup.
- **Repeat under controlled conditions.** Start on local NVMe, then use a controlled 30 ms delay and real object storage for I/O-sensitive cases. Record region, transport, cache state, workers and memory limits. Rotate variants in independent processes. Start with three processes and five warm pairs per process, retain cold starts separately and repeat noisy cloud trials in different windows. Publish individual samples and ranges. Avoid tail claims from short traces.
- **Publish both units.** Show baseline and candidate milliseconds, speedup (baseline divided by candidate), and the physical work removed. Use a geometric mean only across comparable query pairs within one suite. A 24 to 3 MiB reduction is a byte saving. It does not establish an 8× speedup.
- **Treat losses as bugs to investigate.** Preserve all pairs in the results. For reproducible slowdowns save a minimized fixture and compare the first divergent plan or counter. Re-run after the fix. Check for setup, scheduling or CPU costs that remain after the feature removes work.
- **Keep results reproducible.** Extend the [publication pipeline](README.md) with validated samples, negative tests and generated views. Run `python3 -m unittest discover -s benchmarks` and `python3 benchmarks/bench.py render --check` offline. Keep wall-clock timing out of pass/fail CI.
- **Review with readers.** Ask an engine integrator what changed in the plan, a storage engineer what the file must expose, and an operator which work was saved. Each should be able to find the control, the measured result and a case where the feature cannot apply from the same page.
