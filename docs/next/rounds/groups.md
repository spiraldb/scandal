| Key | 10 groups | 1K | 100K | >1.20× DuckDB (≤100K) | >1.05× baseline (all) |
|---|---|---|---|---|---|
| i64 | 6.9 / 3.7 / 4.8 | 5.4 / 3.8 / 4.8 | 6.9 / 4.9 / 18.1 | 0 / 24 | 0 |
| i64 × 2 | 20.5 / 5.1 / 5.0 | 23.0 / 5.9 / 11.7 | 33.3 / 8.0 / 20.2 | 1 / 24 | 0 |
| string | 15.4 / 5.2 / 8.7 | 16.5 / 7.0 / 9.2 | 32.0 / 18.5 / 17.5 | 1 / 24 | 0 |
| i64 + string | 23.1 / 7.4 / 10.5 | 24.1 / 7.4 / 12.9 | 40.9 / 10.8 / 22.4 | 0 / 24 | 0 |
| dictionary | 7.4 / 1.9 / – | 7.6 / 1.9 / – | 11.2 / 5.1 / – | – | 0 |

COUNT ns/input row at 1,048,576 rows, baseline / revised / DuckDB. Comparisons include COUNT, SUM, MIN and AVG at both batch sizes. A dash means no comparable DuckDB dictionary operator.
The 20% target held in 94/96 cells through 100K groups. Across all 112 DuckDB comparisons the baseline missed 73 in this session (84 in the previous study) and the revision missed 2. None of 140 cells regressed over 5%.
The harness in `/mnt/nvme/sn/bench/groups/sprint` uses the original resident inputs, k = (7919 × row) mod groups, b = 13k, s = “k” plus k, value = row mod 97. Each measure runs separately. Cardinalities checked first. See `results` for timings and `paired.counts` and `duck.all` for counters (0–3 in measure order).
Alternating ecafc438 and revised Ohm 1.100.0-18 builds, defaults disabled, release, no LTO, 16 units. Median of five thread CPU samples to partial output including lazy gathers. DuckDB 2.0 one thread, three JSON GROUP_BY samples. Same quiet.sh session.

### Where the work went

COUNT instructions / L1 data misses / last-level data misses per input row, baseline → revised → DuckDB. Callgrind simulates 32 KiB and 8 MiB caches with 64-byte lines. Hardware counters unavailable. Scandal includes partial output. DuckDB shows inclusive physical Sink only, with inputs already in vectors.

| Key | 64K, 10 | 64K, 1K | 1M, 100K | 64K distinct |
|---|---|---|---|---|
| i64 | 42/0.44/0.19 → 28/0.26/0.13 → 50/0.15/0.00 | 43/0.46/0.20 → 28/0.27/0.14 → 50/0.24/0.00 | 46/1.70/0.41 → 35/1.51/0.33 → 77/5.88/0.07 | 80/2.85/0.89 → 54/1.79/0.52 → 159/7.92/0.91 |
| i64 × 2 | 57/1.51/0.57 → 40/0.51/0.26 → 52/0.18/0.00 | 114/2.40/0.55 → 45/0.63/0.27 → 120/6.37/0.54 | 137/3.07/1.74 → 52/1.92/0.57 → 95/6.63/0.07 | 212/5.01/1.36 → 63/1.99/0.67 → 173/8.65/0.91 |
| string | 118/0.67/0.39 → 61/0.29/0.27 → 100/2.01/0.53 | 124/1.72/0.43 → 63/0.94/0.28 → 102/5.97/0.54 | 142/2.32/1.01 → 73/1.69/0.40 → 78/6.07/0.07 | 218/4.27/1.36 → 105/2.04/0.84 → 160/8.15/0.91 |
| i64 + string | 128/1.46/0.64 → 68/0.51/0.38 → 119/2.06/0.53 | 136/2.53/0.68 → 67/0.77/0.39 → 120/7.20/0.54 | 217/3.95/3.14 → 74/2.02/0.57 → 96/7.22/0.16 | 238/5.03/1.44 → 58/1.88/0.54 → 174/9.46/1.04 |
| dictionary | 56/0.13/0.13 → 23/0.07/0.07 → – | 57/0.15/0.14 → 24/0.08/0.08 → – | 63/1.39/0.22 → 27/1.29/0.13 → – | 129/2.63/0.92 → 47/1.59/0.45 → – |

- **Integers.** DuckDB [sums the bit widths of bounded ranges](https://raw.githubusercontent.com/duckdb/duckdb/main/src/execution/physical_plan/plan_aggregate.cpp) and uses PerfectAggregateHashTable for 10 and 1K single keys and the 10-group pair. Its input casts happen upstream. Scandal reads resident min and max statistics or reduces both over the batch. No extra zone reads. One mixed-radix index handles negative bases and null digits. COUNT drops the ID vector. Above 4096 slots, compact IDs keep measure writes in encounter order.
- **Tuples.** The old two-column packing loop wrote and reread two full word arrays even for ten groups. For wider products a narrow leading integer can still identify the entire key. Every hit checks the rest, and a conflict retries with the full tuple. This benefits both correlated pairs here. Independent columns need the general table.
- **Strings.** DuckDB's `string_t` compares length and prefix first. Short strings fit inline. Longer strings can require a payload comparison. Here EXPLAIN shows upstream compression to UINTEGER at 10 groups and UBIGINT at 1K and 100K. PhysicalProjection::Execute costs another 36 instructions/row at 100K. The sink gets compressed integers. FindOrCreateGroupsInternal uses salted pointers and vector comparisons. It costs 66 instructions/row, including 10 in RowMatcher::Match.
- **Probing.** Scandal keeps the full hash, ID and population in a 16-byte entry. Seven bytes plus length are lossless under the bijective mixer. Longer values check views and prefixes before payload equality. Rehashing moves stored hashes. Constants are peeled, dictionaries memoize hashes and sliced runs use dictionary indices.
- **Measures.** Direct IDs feed one all-valid i64 field into COUNT, SUM, MIN and AVG together, sharing the checked sum and population. Hash and dictionary paths use the same loop over saved IDs. Overflow retries the general reducer. Other types, masks and different expressions retain per-request reduction.
- **Distinct.** Use singleton partials once uniqueness is established. Distinct codes preserve input order even with aliases. At 64K distinct, dictionary SUM fell from 549 instructions per row to 55 and last-level misses from 3.20 to 0.50. Keeping input order avoids the dictionary uniqueness proof.
- **Vortex f76caba.** No i64 MIN or AVG reaches its slow list fallback. Without registered grouped MIN or combined Mean kernels, accumulator_grouped.rs slices, accumulates, flushes and appends a scalar per group. At one group per row that explains the prior ~2,000 ns. Masked floating AVG now retains null positions in 16-lane sums. Singleton floating extrema, boolean and temporal MIN and native f32 total order also use slots. Strict masked SumV2 still uses its registered grouped kernel. Unclassified inputs such as f16 and custom functions can still reach the list fallback.

### Remaining gaps

- At 65,536 rows with 10 integer pairs, SUM took 6.72 vs 5.38 ns (1.25×). Instructions were close (56 vs 55). L1/last-level data misses were 0.64/0.39 vs 0.34/0.10. Scandal reads both i64 columns for bounds and grouping and emits a checked partial. DuckDB receives narrowed vectors and bounds. The excess above the target is within 5% noise.
- At 65,536 distinct strings, COUNT took 40.05 vs 30.25 ns (1.32×). Scandal still allocates and clears a 2 MiB table to establish uniqueness. Clearing alone accounts for 33 instructions and 0.52 last-level misses per row. DuckDB has more total instructions and simulated misses. Those counts do not explain the entire timing gap. COUNT runs first. Later string measures took 19–24 ns.
- At 100K strings SUM took 23.47 vs 20.25 ns. Saving IDs then updating states adds 22 instructions and 0.26 last-level misses per row over COUNT. DuckDB adds 3 and 0.13. The revised kernel meets the target here.

Scandal uses resident array statistics when available. The scan does not forward separate zone bounds for grouped keys. This run measures exact batches. Adaptive policy, DataFusion and ClickBench were unchanged and not remeasured. See ecafc438 and [earlier exploration](group-exploration.md).
Ohm CI profile passed 43 grouping tests (one timing test ignored), 12 Next grouping tests and 2,000 generated cases (6,250 variants, zero skipped). `loc.py` counts 3,564 → 3,702 in group_by/ and 91,116 → 91,254 in crates/scandal (+138).
