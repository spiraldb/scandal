| File | Query | Rows | Scan reads/bytes/recipes | Serial reads/bytes/recipes | Serial regions |
|---|---|---:|---:|---:|---:|
| hits PQ | full | 1000000 | 20/117569994/5190 | 905/117569994/3852 | 9 |
| hits PQ | 1% | 9999 | 18/8404067/82 | 18/8404067/83 | 9 |
| hits PQ | 50% | 499999 | 18/8404067/82 | 18/8404067/83 | 9 |
| hits PQ | LIKE | 2792 | 18/1193119/109 | 18/1193119/129 | 9 |
| hits PQ | count | 1 | 0/0/9 | 0/0/1 | 1 |
| hits PQ | group sum | 7 | 18/591569/63 | 11/449648/64 | 9 |
| hits VX | full | 1000000 | 202/91800352/4424 | 458/90775208/768 | 1 |
| hits VX | 1% | 9999 | 4/8018776/17 | 12/8018744/25 | 2 |
| hits VX | 50% | 499999 | 4/8018776/17 | 12/8018744/25 | 2 |
| hits VX | LIKE | 2792 | 4/902152/12 | 7/902140/22 | 2 |
| hits VX | count | 1 | 0/0/15 | 0/0/1 | 1 |
| hits VX | group sum | 7 | 5/262420/51 | 8/263472/508 | 123 |
| lineitem PQ | full | 6001215 | 49/177147542/8770 | 1519/177147542/9701 | 49 |
| lineitem PQ | 1% | 60169 | 2/116896/22 | 4/80406/24 | 2 |
| lineitem PQ | 50% | 2999666 | 27/607400/310 | 52/618813/336 | 26 |
| lineitem PQ | LIKE | 1714972 | 102/3371923/1374 | 196/3371923/1395 | 49 |
| lineitem PQ | count | 1 | 0/0/49 | 0/0/1 | 1 |
| lineitem PQ | group sum | 3 | 98/2166973/1127 | 196/2166973/1668 | 49 |
| lineitem VX | full | 6001215 | 429/155494352/3745 | 617/155493176/881 | 12 |
| lineitem VX | 1% | 60169 | 3/244556/8 | 3/244556/9 | 2 |
| lineitem VX | 50% | 2999666 | 10/1468040/41 | 14/1468024/42 | 13 |
| lineitem VX | LIKE | 1714972 | 36/4507408/130 | 36/4507408/100 | 12 |
| lineitem VX | count | 1 | 0/0/91 | 0/0/1 | 1 |
| lineitem VX | group sum | 3 | 25/3757076/309 | 37/3757208/155 | 23 |

All 24 matched by Arrow values or merged integer states. Both engines receive aggregate requests.
ClickBench hits_0 and TPC-H SF1 lineitem, Parquet (PQ) and Vortex (VX), one worker, file in memory, footer opened once.
WatchID and l_orderkey ranges project RegionID and l_linenumber. LIKE tests SearchPhrase '%a%' and l_shipmode '%AIR%'.
Sums group RegionID by CounterID or l_linenumber by l_returnflag. Counts exclude footer reads. Use scandal-next-vortex example lattice with scandal-next/counters, FILE counts. Ohm 1.100.0-18, defaults off, release without LTO.

## Physical work
The frontier requested bytes already held by the 524,288-byte Parquet tail. The frontier now prices and requests only the missing prefix.
On hits, group 8 from LocalEventTime through CLID overlapped the tail by 442,504 bytes in `[117569998,118012502)`.
On lineitem, group 48 l_comment overlapped by 254,092 bytes in `[177147546,177401638)`. Both differences are now zero.
Serial still requests disjoint ranges separately. VX lineitem group sum CPU is under separate investigation.
Plan::groups makes density explicit by accepting only fields and evidence. COUNT(*) on Parquet went from 9 or 49 recipes to one.
File metadata can also prove visibility and settle scalar measures before visiting groups. Only whole selected, visible, proved zones qualify. Checked sums require safe prefixes.
Delete flags have their own plan, slot keys and costs. A fallible condition waits for visibility. Infallible tests and maps can remove the need for flags.
The wrapper walk preserves coordinates through child 0 and places the side column at 1. Validity itself remains future work.
Evidence paths bind once per query. Each group keeps its column tree and quotes each page once, invalidating on refinement.
Shared dependencies and marginal costs still reflect current standings. Across four batches, two columns needed two quotes in total, down from eight.

## Targeted CPU
ClickBench PQ, Scan / Serial median thread ms from three alternating pairs after warmup, same binary under quiet.sh after counts.
Count 0.065 / 0.028, 1% 9.593 / 9.357, 50% 8.903 / 9.292. Both filters are within 5% in this session. No general speed guarantee.

## Concepts
15 local names including lattice.rs and the Id alias, down from 17. Query now belongs to scan and Claim became operations on Zone.
Lattice, Facts, Round, Choice, Evidence, Group, Column, Aggregate, Reduction, Answers, Place, Id, Address, Slots, Layout.
I count 65 concepts including shared vocabulary, grouping each enum with its variants and counting each representation of rows together.
14 query and data concepts include query, projection, limit, rank, field, path, condition, advice, generation, expression, split, residual, selection and row set.
15 physical concepts include plan, shape, child, leaf, piece, run, codec, dictionary, zone table, cell, need, retained bytes, wrapper, delete flag and visibility.
10 decision and output concepts include ledger, trial, demand, offer, action, link, standings, partial, grouping and accumulator.
11 execution concepts include frontier, region, node, declaration, scope, work, ask, recipe, value, source and span.
Production lines including lattice.rs rose from 1,787 to 1,920. Visibility and retained prefixes account for part of the increase.
Next library 379 passed, one existing ignore. Core library, seam, rank, device tests and three 300-seed oracles passed.
All 31 reader and host test targets passed with 148 tests and four ignored studies. Iceberg shared one positions read. Lance and DuckDB agreed after deletes.
SCANDAL_CASE_COUNT=2000 generated_cases passed all 6,250 executions. No separate DuckDB adapter workspace or scaling suite run.
