# One price inside a file

Review of b81154356 against 1ae25754f. Logs in bench/oneprice4.
The six red cases for 1, 2, 3, 4, 9 and 11 failed before the change.
The five production files have 2179 lines through the test boundaries.

## Neon review

1. Confirmed. Once LIMIT fills, count ranked strips still awaiting delivery.
2. Confirmed. Forecast files through layout installation, including pending opens.
3. The sign was reversed. Queued bytes hid a started wait. Price both at L less age.
4. Confirmed. Even a zero-byte wait now has an input identity.
5. Confirmed. A free proof and a cold subscriber get the same initial chance.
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
4,000 strips, two to five predicates including one advice, plus delivery. Shared keys,
partial overlaps, guards, separate row and page cuts and one optional proof.
Enumerate legal actions recursively. Score the committed move with optimal play
thereafter. Also verify the quoted saving against its three outcomes in that order.
Trunk Finish in scratch on identical cases, mean/p99/worst loss 2.959/49.822/311.489%.
Ordered strip 0.748/16.732/220.426%. Savings matched branch costs on the chosen order.
This tests sampled rates without exploration. Insertion keeps earlier relative
order and can miss a better order. The oracle can reorder after either outcome.
Callgrind 3.22, release twenty_conditions at 1 GB/s. Inclusive File::pick
737508089 Ir / 20000 decisions = 36875 per choice, below trunk’s 48610.
The shared-read test distinguishes cutting rows from actually avoiding a page.
The dictionary case checks the first purchase. Another strip can buy a map later.
Worst 188.25 vs 58.75. Exact misses reject nothing. The proof would reject 7/8
but costs 256. Without buying it, the oracle still credits that population to
the 31-unit exact test. Ordering by the miss sample alone puts 158-unit advice first.

## Trunk gate

Ohm release, LTO off, 16 units. Parquet, TPC-H SF1, dq10 C21/C23 and 100 files
C41/C6. ab.py -w 8 -r 6 -s 500, paired control per query. CPU/wall/bytes medians.
DF T17 .972/.970/1, C21 1.006/.993/1, C23 .997/.919/.994,
C41 .952/.924/1, C6 .998/1.018/1. Duck T17 .993/.984/1, T19 .981/.944/1.
No slower median outside control spread. Duck T19 wall below .958–1.019.
All seven local and four remote pairs matched answers. DF 30 ms 100 MiB/s once,
reads/bytes after bind. k=42 on 32 files 63/3128373 and C41 337/15149315 unchanged.
C21 163/147681006 → 162/147601205. C23 179/230933283 → 167/206299769.
