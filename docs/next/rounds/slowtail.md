# Sharing a scan with skew

A further worker must save more row time than dispatch costs. At file
description the available workers share the open and expected stretches,
and each cut pays for testing, assembly and delivery. At delivery the ready
queue gives the competing work, the row count is exact and the tests are paid.
Both calls use the same per-operation timings and dispatch measurement
(initially 1 ns per row operation, 1 µs per turn). A page is decoded once.
Ordered delivery and prefixes keep their sequence. Workers take whole host
batches where available, otherwise ranges by surviving rank. Only the last
worker releases the inputs, including when an output parks for credit.

DuckDB Vortex C36, C37 and C39 each deliver from three stretches. On C39
the counts were 406,063, 194,225 and 122,400, each with an empty work queue.
One worker had 57 of 122 export samples on joined38, now at most 25 of 118.
In one C39 CPU profile, trunk / joined38 / candidate had 33 / 156 / 7 samples
in DuckDB ExecuteTask (mostly libc directly under it) and 183 / 200 / 124 in
partial aggregation. The extra executor work varied. Three C36 profiles
totalled 33 / 75 / 28 ExecuteTask samples and 381 / 385 / 347 in partials.
The full reported CPU increases did not repeat consistently.

Three alternating ab.py pairs, eight workers. Candidate ratios, wall / CPU.

| DuckDB Vortex | trunk | joined38 |
|---|---:|---:|
| C36 | 0.98 / 0.97 | 0.51 / 0.97 |
| C37 | 0.94 / 0.96 | 0.66 / 0.95 |
| C39 | 1.00 / 1.04 | 0.71 / 0.91 |

Fresh-process triples on eight cores, rotating the starting build. Three
rounds for C36–42 on both hosts and formats, DuckDB SF1 Q26/29/50/88
Vortex and Q36 Parquet, DataFusion Lance T11/16. One round elsewhere on
Vortex (both hosts TPC-H and ClickBench, DuckDB SF1 TPC-DS), three total
if wall exceeded either baseline by 15%. All 246 cases matched by hash.
Trunk uses the equivalent Lance binding for T11/16. Raw data in bench/skew.

All median wall losses above 15% are DuckDB Vortex. Times in ms.

| Query | trunk | joined38 | candidate |
|---|---:|---:|---:|
| T11 | 26 | 24 | 29 |
| T13 | 80 | 118 | 117 |
| Q52 | 25 | 26 | 31 |
| Q88 | 124 | 153 | 170 |

Lance T11/16 took 0.70/0.76 of trunk and 1.00/1.02 of joined38.
Vortex Q26/29/50 took 0.41/0.63/0.54 of trunk and 0.99/0.94/1.00 of joined38.
