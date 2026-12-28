# One price inside a file

T17 CPU recovered. C23 still misses the strict remote byte gate in one pair.
Compare 1ae25754f (joined36 control, identical Rust sources), bdbbe2a77 and 1662dba08.
Ohm -Zohm-defaults=no, release LTO off, 16 units. Raw logs under bench/oneprice3.

## T17 diagnosis and correction

Callgrind 3.22, compare --scan-only --plan --engines cursor --partitions 1,
one worker each for Tokio and Rayon. Whole run 2,593 → 2,840 → 2,594 million Ir.
`dict_filter::eval_indices<u32>` alone went from 104 calls and 225M self Ir
to 200 and 437M, then back to 104 and 225M. No perf or kernel changes.
Temporary native counters at test_rows, proof settlement and worker dispatch
give these counts per lineitem scan (two scans, 49 groups each, one worker).

| Before correction | range in → out | hash in → out | range first |
|---|---:|---:|---:|
| trunk | 128862 → 127133 | 5999486 → 6088 | 1/49 |
| oneprice | 6001215 → 5914350 | 5914350 → 6088 | 49/49 |

Both ran each test 49 times at version 1, no retry tickets. Eight map trials
per scan decided zero rows. Decoded pages 147/98, dispatches 596/498 on both.
Part tested 200000 → 7870 → 204, six pages and 20 dispatches on both.
At eight workers trunk led with range on eight groups, oneprice on all 49.
Test::first merged the l_partkey inputs and kept the first member by position.
One read leaves two evaluations. Point 4 orders those by CPU per row removed,
respecting guards. This alone restored 6128348 evaluations from 11915565.
Only common costs cancel. Charging just CPU even for partial overlap made
C23’s full key look free beside EventTime. The first correction tried the time
prefix on 10 groups vs 28 on trunk and opened 45 vs 42 WatchID pages.
Count the extra key in cost per cut. The new test covers both overlaps and guards.

## Count undelivered strips

One place per file until its layout replaces it with all strips, including unvisited.
Forecast additional strips in unopened files using the current file’s layout.
Before a layout use one. Retire at delivery and subtract the suffix cut by LIMIT.
The existing relaxed counter needs no path walk. A proof shared by N visits costs
one step against N avoided tests. Each wait already costs L / undelivered strips.
The original 1 GB/s twenty_conditions passes. A thousand waits now sum to 30 ms
at first exposure. Removed after_wave and only its two assertions from
a_thousand_keys_charge_the_next_map_for_judging. Pull and map checks remain.
Production lines in price, finish, evidence, decide and plan are 617+115+480+410+564
= 2186 vs 2428. Six comparisons become Test::first and Saving::net.
Inclusive File::pick Ir per decision 48610 → 31792 over 20000 calls.

## Paired checks

Parquet SF1, C6/C41 on 100 files, C21/C23 dq10. ab.py -w 8 -r 6 -s 500,
compare and duckdb_native_suites, cursor. Median candidate/trunk CPU/wall/bytes.
Order T17 T3 C6 C21 C23 C41 T6. All 14 local and four remote answers matched.
DF .991/.975/1 1.008/1.028/1 .992/1.009/.983 1.007/1.006/1 .994/.992/.996 1.004/1.026/1 .979/.986/1
Duck .995/1.001/1 .999/.970/1 .978/.950/1.123 1.003/1.001/1 1.003/.996/.991 .975/1.001/1 .994/.988/1
T17 old/old CPU and wall ranges DF .963–1.194 and .970–1.589, Duck .957–1.019
and .887–1.132. All timing medians inside. Duck C6 bytes varied .796–1.690×,
absolute counts within oneprice2/duckC6a.log spread. No clear increase there.
DF 30 ms 100 MiB/s once, reads/bytes after bind. C21 163/147681006 and
k=42 across 32 files 63/3128373 unchanged. C41 338→337/15149315.
C23 170/210547233 → 172/213878696 (+1.58%). One pair cannot establish persistence.
Passed 140 scheduler tests, scan/workers/gather 2000 each, parking 50000. No full suite.
