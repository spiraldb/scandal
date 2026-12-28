# DuckDB on Parquet, SF10, eight workers
Q21 inventory has 1,084 groups. The resident catalog rules out 1,046.
f8106ca0f publishes Describe and Visible gates even for rejects. Admitting a gate rings again.
Any worker can take that turn before the sleeper runs. Settlement also rings for a nonempty frontier.

| Baseline publication | Parks woken | Re-parked | First admitted a gate | Ran a turn |
|---|---:|---:|---:|---:|
| Expose frontier |1590|589|715|286|
| Gate becomes runnable |1060|441|280|338|
| Planning publishes work |457|238|131|88|
| Turn settles |296|123|90|83|
| Other including close |78|26|11|14|
| Total, also 27 Done and one read |3481|1417|1227|809|

Current Scandal drives local runs inline. Its 19 park wakes came from last discovery
(10), run publication (6) and subtree publication (3), with 17 Done and two re-parks.
Next judges resident zones together before admission. Only survivors need visits.
The partition counts visits, output retains source positions. A changed generation
gets a fresh proof. Prefixes and per-group key windows keep on-demand evaluation.
Q21 has 71–108 parks for 125–127 reads. CPU/wall vs current Scandal .876/.827.

Sales filters, millions of rows. S = current Scandal, N = Next. Tests count the
physical input to each predicate, including rows outside the remaining selection.
Best enumerates fixed orders on the touched groups with exact SQL intersections,
unit row cost and every filter applied. Codes count all U32 mask inputs in the query.

|Q|Tests S/N/best|Date join input S/N|Date rejected S/N|Codes S/N|
|---|---|---|---|---|
|33|40.118/36.728/36.675|36.244/36.244|35.761/35.761|1.307/37.692|
|54|45.410/37.421/36.826|36.613/36.253|35.050/34.967|.414/37.339|
|69|72.980/39.852/37.910|36.490/36.443|35.070/35.025|.470/39.425|
|98|31.257/29.065/29.065|28.801/28.801|28.537/28.537|.102/28.903|
|8|28.801/28.801/28.801|28.801/28.801|28.007/28.007|.591/29.392|

Date first minimizes tests except Q33 catalog (address) and Q54 web/catalog (item).
Q69 tests cd_demo_sk on two edges (range, join). No repeated test rejects zero overall.
Q54 web customer advice drops 5/25,193 in eight trials. With .000198 row cut and
zero page rejection it loses the remaining 51 bids. S expands nullable dates because
DuckDB's join returns non-null booleans. N tests .418–.524M entries then gathers codes.
SF10 Q69/Q98 warm kernels, median ns/code, 30 loops per sample. Unpack 1.32/1.29,
nullable scatter .24/1.89 on 11-bit pages. A U32 copy costs .16/.15 for reference.
Packed lookup to bytes 1.08, packing bytes .06, validity .01, full-span intersection <.001.
Separate loops do not add. The packed-bit gather with two variable shifts takes 2.12 on both,
about 84/61 ms extrapolated. Whole selection samples include more than the gather.
Byte table setup .02 per row, fused lookup and fixed-word packing .71 on both.
Eight pairs Q69/98 CPU .951/.962 (A/A .992/.995), wall .960/.957. All hashes match.

Updated 55269df9f gate. Catalog zones cannot answer queries about
membership covering just one group. Ordered heap cases tighten after proof with deletes.
Workspace 2629, minimal 1060, DuckDB 335+75, docs, both clippies, fmt, Loom 29,
generators 2k and both parking schedules 50k. Count readers at fetch, cancellation at late join.
260 against f8106ca0f matched. CPU/wall/reads/bytes .994/.987/1.001/.998 before kernel.
35 initial gaps over 10% rechecked in six pairs plus A/A. CPU max 1.075. Wall rechecks
DF P C1 .991 and DuckDB P T18 1.022 (A/A 1.012/.996). DF C1 CPU 1.058. See bench/gap2.
DuckDB Parquet vs native, three pairs ×20, hashes match. CPU/wall geometric 1.083/1.029,
arithmetic 1.105/1.049. Five worst CPU ratios and exclusive samples including startup follow.
SF10 Q15 1.865 string gather 9%, Zstd 7%, heap sizes 5%. SF1 Q15 1.408 Zstd/string 5% each.
SF1 Q45 1.382 Zstd 6%, string/validity 4% each. Q15 and Q45 join orders differ.
SF10 Q64 1.267 Zstd 18%, hash probe and dictionary decode 7% each.
SF1 Q62 1.251 dictionary decode 6%, gather 5%. Unresolved libc 18–30% across the five.
The byte table is built only when a call has at least as many codes as entries. Fewer codes read bits.
260 against 77a926e51 with it, one pass, all hashes match, wall/CPU .996/.993. Six suspects
in six pairs plus A/A, CPU at most 1.005. 1742 tests of scandal, -parquet and -next, Clippy, fmt.
