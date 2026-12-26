| File | Query | Before CPU × | M instructions P/B/S | CPU ms P/S | Regions | Frontier / empty ms | >5% cost |
|---|---|---:|---:|---:|---:|---:|---|
| hits PQ | all fields | 1.35 | 3291.1/4598.5/3392.4 | 570.0/583.6 | 9 | 96.34/6.71 | — |
| hits PQ | 1% | 1.16 | 48.73/51.92/50.87 | 8.91/9.82 | 9 | 1.74/0.458 | frontier |
| hits PQ | 50% | 1.21 | 49.80/55.22/52.49 | 9.13/10.13 | 9 | 1.55/0.328 | frontier |
| hits PQ | LIKE | 1.08 | 68.15/61.04/60.13 | 11.60/12.20 | 9 | 1.98/0.327 | frontier |
| hits PQ | count | 3.45 | 0.343/1.46/0.452 | 0.080/0.125 | 9 | 0.107/0.026 | frontier + Serial |
| hits PQ | group sum | 0.45 | 123.2/46.01/41.25 | 24.84/9.09 | 9 | 0.917/0.101 | — |
| hits VX | all fields | 2.18 | 432.6/1067.0/311.7 | 100.3/87.71 | 1 | 3.28/1.68 | — |
| hits VX | 1% | 1.29 | 21.00/23.65/22.88 | 3.78/4.66 | 2 | 0.963/0.422 | frontier |
| hits VX | 50% | 1.35 | 26.22/31.04/27.63 | 4.44/4.80 | 2 | 0.861/0.234 | frontier |
| hits VX | LIKE | 0.93 | 37.03/27.91/27.43 | 6.35/5.86 | 2 | 1.77/0.230 | — |
| hits VX | count | 3.35 | 0.356/1.32/0.080 | 0.073/0.022 | 1 | 0.065/0.005 | — |
| hits VX | group sum | 0.98 | 109.5/51.70/51.04 | 18.54/14.70 | 123 | 5.42/0.722 | — |
| lineitem PQ | all fields | 1.40 | 5843.2/8265.1/5889.0 | 882.7/899.2 | 49 | 31.15/12.49 | — |
| lineitem PQ | 1% | 1.21 | 7.36/7.79/7.63 | 1.26/1.33 | 2 | 0.555/0.068 | frontier |
| lineitem PQ | 50% | 1.77 | 65.88/106.6/61.99 | 11.62/11.62 | 26 | 1.71/0.485 | — |
| lineitem PQ | LIKE | 1.25 | 333.6/318.7/256.4 | 60.35/62.14 | 49 | 13.11/2.95 | — |
| lineitem PQ | count | 4.65 | 1.68/8.44/2.26 | 0.332/0.457 | 49 | 0.357/0.119 | frontier + Serial |
| lineitem PQ | group sum | 1.27 | 767.3/885.8/796.3 | 148.3/161.5 | 49 | 7.82/1.73 | frontier + recipes |
| lineitem VX | all fields | 1.45 | 247.1/393.0/180.2 | 99.81/106.8 | 12 | 3.59/1.97 | recipes |
| lineitem VX | 1% | 1.07 | 5.28/5.69/5.46 | 0.949/0.985 | 2 | 1.22/0.038 | — |
| lineitem VX | 50% | 1.36 | 6.24/7.45/6.31 | 1.16/1.18 | 13 | 0.891/0.088 | — |
| lineitem VX | LIKE | 1.15 | 147.9/97.44/87.01 | 24.17/24.98 | 12 | 4.48/0.997 | — |
| lineitem VX | count | 4.08 | 1.98/7.83/0.065 | 0.321/0.021 | 1 | 0.057/0.005 | — |
| lineitem VX | group sum | 1.84 | 514.9/757.4/544.1 | 101.0/150.0 | 23 | 4.64/0.244 | recipes |

P is the present scandal-next Scan. B is Serial before batching, S is Serial now. Before CPU is B/P in its own session.
PQ and VX are Parquet and Vortex. Whole ClickBench hits_0 and TPC-H SF1 lineitem, one worker, bytes in memory, footer opened once.
Run scandal-next-vortex example lattice with scandal-next/counters, FILE then counts, cpu, profile or present/serial QUERY.
Ohm 1.100.0-18, defaults off, release without LTO. Counts first, then quiet.sh. Median thread CPU of three alternating pairs after warmup.
Callgrind collected only lattice::measure including query binding. CPU includes dropping batches. Verification and merging partials are outside both.
WatchID and l_orderkey ranges kept 9,999/499,999 and 60,169/2,999,666 rows. Dictionary LIKE on SearchPhrase '%a%' and l_shipmode '%AIR%' kept 2,792 and 1,714,972.
Filters project RegionID or l_linenumber. Sums group those columns by CounterID or l_returnflag. All 24 outputs matched by Arrow values or merged integer states.
Present lacks aggregate emit, so it projects both fields for the same group kernel or projects zero fields for count. Serial pushes both down.

The last column estimates the source of excess CPU or instructions over P. Frontier samples include binding and region decisions.
Empty replays the same asks, dependencies, reads and More with empty recipes and checks identical counters. Separate samples include instrumentation and are not additive.
Before batching, page evaluation and joining repeated per cut. Full projection used 7,068/6,552/23,472/4,665 recipes in table order.
Before batching, full projection frontier CPU was 168/85/83/31 ms and empty replay 11/7/32/6 ms. Both page recipes and repeated planning mattered.
Now 3,852/768/9,701/881 recipes. Compatible leaves share one decode per selection, opens stay keyed, direct packs go straight to emit.
A wider projection can keep a whole leaf. Dictionary lengths no longer block direct output. Grouping keeps adjacent varying zones together.
Group inputs stop at the nearer chunk boundary. Crossing it added 723M instructions in take_chunked for VX lineitem sum.
Small predicates pay for repeated discovery and pricing. PQ count still enters every row group. VX lineitem projection uses fewer instructions but more CPU. The 48% sum CPU gap exceeds the 6% instruction gap. Its cause within grouping is unresolved.
No general 5% guarantee. Whole-file PQ projection still reads 442,504 and 254,092 extra bytes. Serial issues separate holes.

## Readers and prices
Seeds 0–39 with footer, 160 queries per format, all matched present and oracle. Reads / bytes / recipes, P then S, zero duplicate key hits.
PQ 501 / 3,873,638 / 23,061 and 1,673 / 3,751,590 / 28,223 (was 43,241 recipes).
VX 363 / 6,334,564 / 7,550 and 4,055 / 6,086,452 / 7,990 (was 25,568). No net excess bytes on any seed, including 0.
The two VX 12 cases now save 28,648 and 6,248 bytes. The latter still reads 452 bytes outside P.
Standings::cost(&[Span]) returns signed marginal bytes. Serial subtracts held and flying extents including More. Standings::link gives bandwidth and exposed ns.
Serial charges uncovered wait less transfer from the host clock, zero here. The parallel core is separate. Delegate cost to one Prices::cost snapshot per choice. Supply its bandwidth and max(0, latency − useful work before queues drain).
Ask::Fail handles description errors. Standings replaces local purchases. Addresses remain for dependencies and narrowing. The with_answers stand-in and certified adapter live in condition/zones.rs pending the plan merge.
## Checks and size
Arrow, DuckDB, Lance, nested and differential Parquet, differential Vortex, core seam and rank passed. No host switch or parallel timing.
338 library tests passed, one existing ignore. SCANDAL_CASE_COUNT=2000 generated_cases passed all 6,250 executions.
loc.py against 5156738f, deletion list 3,797 then 3,809 at HEAD, now 3,560 (scan, explore, resolve, reads, handle, sync, batch and evidence* remain).
Removed seam/naive.rs (248 at HEAD), lay.rs (253) and duplicate types. The seam fell from 663 to 99 relative to HEAD. The core seam grew 47 versus MERGE_HEAD.
Lattice 1,625 + recipes 572 + selection 110 = 2,307. lattice/ grew from 1,201 to 1,277 with every module retained. Paid, purchased extents and the synthetic failure recipe went.
