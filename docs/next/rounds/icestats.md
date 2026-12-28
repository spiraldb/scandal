# Iceberg statistics

Directory addresses reserve 2^40 positions per file. File record counts describe the
population inside those slots. An all-null partition covers a whole slot for exclusion
but contributes only the file's records to a planner's null count. The two coordinate
systems must agree on file order. A live count does not make LIMIT an address.

DataFusion resolves the retained manifests during scan planning. Missing metrics do
not prove a field absent from the file. Bounds are directional, including promoted
and truncated values. Deletes can change extrema and the number of nulls. The declared
count of a unique vector per file gives a live count. Position files can overlap
or target other paths. In that case the physical total is only a planning hint.
Manifests cannot supply row-group distributions or distinct counts.

DuckDB binds the selected metadata JSON before it knows which manifests its filter
will need. Its writer summary gives a hint only. EXPLAIN must work with the list
and manifests inaccessible.

Lance supplies live rows where the fragment counts allow it. Fully bound dense
schema unions have exact populations. Lazy listings extrapolate the schema file
and use whole-directory partition bounds. Neither first-file column statistics
nor gap lengths stand in for missing metrics.

## Local

Iceberg on SF1 and ten million hits, eight workers on cores 8–15 at nice 10.
Three rotating runs per arm, median wall ms including registration and planning.
Both Iceberg binaries use the same Ohm release profile, 16 codegen units, no LTO.
Before is 640b5ff8f. df is DataFusion 56 reading the same data files directly.
The 65 answer hashes agree across all arms and repetitions. Plans recorded
separately. Other builds shared the machine. Raw data in bench/icestats.

| TPC-H | Before | After | df | ClickBench | Before | After | df | ClickBench | Before | After | df |
|---|---:|---:|---:|---|---:|---:|---:|---|---:|---:|---:|
| T1 | 135 | 129 | 193 | C0 | 32 | 35 | 38 | C22 | 458 | 465 | 429 |
| T2 | 132 | 73 | 116 | C1 | 53 | 57 | 55 | C23 | 313 | 387 | 437 |
| T3 | 138 | 132 | 149 | C2 | 67 | 69 | 57 | C24 | 91 | 62 | 63 |
| T4 | 104 | 96 | 101 | C3 | 76 | 73 | 64 | C25 | 139 | 165 | 97 |
| T5 | 198 | 130 | 191 | C4 | 105 | 104 | 124 | C26 | 55 | 61 | 78 |
| T6 | 65 | 69 | 96 | C5 | 180 | 175 | 187 | C27 | 278 | 279 | 298 |
| T7 | 380 | 131 | 235 | C6 | 51 | 58 | 38 | C28 | 1366 | 1428 | 1272 |
| T8 | 177 | 151 | 191 | C7 | 55 | 60 | 52 | C29 | 77 | 93 | 70 |
| T9 | 282 | 246 | 306 | C8 | 128 | 136 | 167 | C30 | 171 | 182 | 178 |
| T10 | 255 | 171 | 222 | C9 | 172 | 168 | 186 | C31 | 242 | 235 | 222 |
| T11 | 109 | 56 | 111 | C10 | 82 | 89 | 97 | C32 | 686 | 701 | 643 |
| T12 | 117 | 119 | 135 | C11 | 89 | 106 | 106 | C33 | 719 | 760 | 742 |
| T13 | 236 | 255 | 287 | C12 | 196 | 193 | 199 | C34 | 678 | 686 | 748 |
| T14 | 106 | 97 | 79 | C13 | 269 | 280 | 283 | C35 | 111 | 113 | 124 |
| T15 | 120 | 122 | 162 | C14 | 182 | 182 | 198 | C36 | 99 | 112 | 104 |
| T16 | 70 | 70 | 105 | C15 | 111 | 112 | 123 | C37 | 64 | 61 | 77 |
| T17 | 230 | 108 | 129 | C16 | 249 | 248 | 307 | C38 | 72 | 78 | 79 |
| T18 | 566 | 201 | 280 | C17 | 245 | 250 | 317 | C39 | 172 | 180 | 176 |
| T19 | 95 | 85 | 113 | C18 | 457 | 433 | 606 | C40 | 53 | 55 | 56 |
| T20 | 106 | 102 | 119 | C19 | 54 | 58 | 48 | C41 | 51 | 56 | 62 |
| T21 | 400 | 219 | 239 | C20 | 306 | 279 | 250 | C42 | 51 | 57 | 61 |
| T22 | 68 | 67 | 95 | C21 | 291 | 298 | 253 |  |  |  |  |

Geometric means in ms, in the same order, are 155/117/153 wall and 491/338/457 CPU
for TPC-H, 143/148/149 and 473/479/602 for ClickBench. ClickBench has no joins.
The ordered join inputs change on T2,5,7,8,9,10,11,12,16,17,18,19,20,21. T3,4,13,14,15,22
change distribution only. All final trees match df except T21. Our final left anti
join collects 73K candidates on the build side while df partitions and builds on
3.79M late lines. T20 uses the same tree but partitions the two-key semi join.
In the plan captures T7 carries 11.7K through each of four joins, down from 1.83M.
T18 builds on the aggregate, filtering orders to 57 and the other lines to 399.
T21 ships 75.9K through the first three joins. Dynamic filtering depends on arrival order.

## Where df wins

Separate three-run stage timings give the following execution times in ms, ours/df.
These isolate the loss from planning, without attributing every cycle to a kernel.

* T14 uses the same tree. Its lineitem scan transfers 54.5 MB vs 58.6 MB for 76K matches.
  Registration and planning cost 16/10 and execution 67/55.
* On C1,2,3,7,19,29 planning costs about the same for both arms. Iceberg opens
  the data footers during execution. Even C19 visits 31 files. C2 executes in 33/18, C3 in 32/19.
  C6 needs 80 footers to certify extrema. df has those at planning and folds the query.
* C20,21,22 spend 216/163, 213/191 and 358/297 in execution. The URL tests visit
  all 80 files. [Request traces](readbytes.md) distinguish physical transfers from returned pulls.
  C25 tests ten million phrases to return ten rows, 69/45. C31 reads five columns
  across all files for 1.37M rows after selection, 152/132.
* C28 feeds 8.68M strings to a separate regex projection before grouping. df evaluates
  it inside partial aggregation. Execution takes 1008/826. C32 groups ten million
  distinct keys, passing all ten million partials to the final group, 529/446.
* The small C11,30,33,36,39 losses did not repeat consistently in the stage runs.
  No stable cause established.

## Distant files

One pass per scale at 30 ms and 100 MiB/s per stream. Each cell is requests /
observed round trips / wall ms. Requests include HEAD. A wave starts on the first
request outside the previous 30 ms latency window. This counts exposed waves,
which can include worker and bandwidth stalls. Timing alone cannot prove dependencies.

| Scale | Query | Before | After | df |
|---|---|---:|---:|---:|
| 1 | T3 | 48/14/796 | 48/14/797 | 62/19/932 |
| 1 | T4 | 35/10/578 | 35/10/561 | 48/12/592 |
| 1 | T7 | 65/17/1328 | 66/19/1032 | 82/29/1327 |
| 10 | T3 | 406/53/2554 | 406/44/2273 | 500/76/4427 |
| 10 | T4 | 303/31/1501 | 303/31/1603 | 405/37/3012 |
| 10 | T7 | 483/58/4893 | 485/46/2117 | 580/73/4965 |

The harness registers tables serially, one metadata GET each. Manifest lists
then precede manifests, in parallel across scans. This gives 5/4/7 dependent
planning trips for T3/4/7. T7 references nation twice. df takes 6/4/10 trips
for serial schema HEAD and tail GET, then heads the listed files and reads the
remaining footers. At SF1 the Iceberg data waves follow the join builds,
customer → orders → lineitem on T3, orders → lineitem on T4 and nation →
customer → orders → supplier → lineitem on T7. Footer, filter and payload
pulls serialize within files. T3 and T4 transfer 77/49 MB vs df's 61/40 MB.
The reported remote wall losses did not recur. Remote scheduling is unchanged.

The 50 targeted tests pass, including 2,000 random Iceberg snapshots and 2,000
DataFusion stream cases. The ignored 1 GB delete benchmark was not run.
