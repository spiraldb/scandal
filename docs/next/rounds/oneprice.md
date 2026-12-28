# One price inside a file

Review of b81154356 against 1ae25754f. Logs in bench/oneprice4, timings in finalpairs.
Six tests failed first (1–4, 9, 11). The five files have 2182 production lines.

## Neon review

1. Confirmed. Once LIMIT fills, count ranked strips still awaiting delivery.
2. Confirmed. Forecast through layout installation, then count strips with candidates.
3. The sign was reversed. Queued bytes hid a started wait. Price both at L less age.
4. Confirmed. Even a zero-byte wait now has an input identity.
5. Confirmed. A free cold proof and a cold subscriber get the same initial chance.
6. Confirmed. Prepay actual keys only. The 500 B map now wins before codes and entries.
7. Confirmed. Gather has no live block count. Ready length still misses parked blocks.
8. Confirmed. Credit only overlapping wait and charge first use in the uncommitted tail.
9. Confirmed. Stop rejection credit at the test, or delivery for an omitted test.
10. Confirmed. Charge the extra inputs of a partial overlap only on surviving pages.
11. Confirmed. Price measured advice at each insertion through all owed work.
12. Confirmed. A resident refinement must still make the read cheaper.
13. Confirmed. Append a guarded step after all earlier guards during insertion.
14. Confirmed. Rejection also saves earlier work, weighted by survival to each step.
15. Confirmed. The winning payload spends one visit’s transfer and setup.
16. Confirmed. Replace the scalar checks with a differential over orders and options.
17. Confirmed. History owns the cold proof estimate for callers and subscribers.

## Decision quality

Prediction before the runs was mean loss below 5% with a longer tail for options.
4,000 strips, two to five predicates including one advisory test, plus delivery. Shared keys,
partial overlaps, guards, separate row and page cuts and one optional proof.
Enumerate legal actions recursively. Score the committed move with optimal play
thereafter. Also verify the quoted saving against its three outcomes in that order.
Trunk Finish in scratch on identical cases, mean/p99/worst loss 2.959/49.822/311.489%.
Ordered strip 0.748/16.732/220.426%. Savings matched branch costs on the chosen order.
Measured rates without exploration. Insertion keeps earlier relative order. The oracle can reorder.
Callgrind 3.22, release twenty_conditions at 1 GB/s. Inclusive File::pick
724890089 Ir / 20000 decisions = 36245 per choice, below trunk’s 48610.
The shared-read test distinguishes cutting rows from actually avoiding a page.
The shortcut assumed codes could ride with entries, saving a wait. A seat is uncertain.
Worst 188.25 vs 58.75. Exact misses reject nothing. The proof would reject 7/8
but costs 256. Without buying it, the oracle still credits that population to
the 31-unit exact test. Ordering by the miss sample alone puts 158-unit advice first.

Only toy selective_reads failed at first (index + page 21.605 ms vs 21.843 coarse).
Removing already excluded strips from the count restored all 18 unchanged cases.

## Trunk gate

Ohm release, LTO off, 16 units. Parquet, TPC-H SF1, dq10 C21/C23 and 100 files
C41/C6. ab.py -w 8 -r 6 -s 500, paired control per query. CPU/wall/bytes medians.
DF T17 .968/.919/1, C21 .999/.969/1, C23 1.013/1.011/.996,
C41 .965/1.045/1, C6 .971/.999/.990. Duck T17 1.023/1.082/1, T19 .975/1.006/.950.
Only C23 wall exceeded control (.434–.995). Its 1.1% is below 3%. No CPU miss.
All seven local and four remote pairs matched answers. DF 30 ms 100 MiB/s once,
reads/bytes after bind. k=42 on 32 files 63/3128373 and C41 337/15149315 unchanged.
C21 163/147681006 → 162/147601205. C23 172/213878696 → 168/208581025.
Passed workspace 2616, no-default 1060, DuckDB 334+75, docs, 29 Loom, both Clippies and formats.
Scan, workers, Gather and legacy 2000 each, parking 50000. Host aggregates 40×50 each.
Targeted generators replaced the broad list build. DataFusion aggregates used release,
others fuzz. See genrun, legacyrun, hostrun and duckrun. The duplicate build was stopped.
