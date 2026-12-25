| Input checked | Rows | Columns | ClickBench SQL with all named columns |
|---|---:|---:|---:|
| clickbench_10m.parquet | 10M | 5 | 19/43 |
| clickbench_sql_10000000/parquet/hits.parquet | 10M | 10 snake_case | 1/43 unchanged |
| clickbench_partitioned/parquet/hits_{0..9}.parquet | 10 × 1M | 105 | 43/43 |

Known from Parquet footers and benchmarks/sql/clickbench_queries.sql, numbered from 1.
Use matching partitions 0–9 for the full workload. The single file lacks even AdvEngineID (C2).

**Known, Parquet at 16 partitions.** SF1 matches 22/22. ClickBench matches 37/43 literally on the 10M partition slice.
C18 has no order. C22/32/33/39/40 cut through ties. All six match with group keys appended to the order.
On the five-column file 13 match literally and C16/17/18/34/35 match with tie-breakers.
C19 fails planning on both sides because EventTime is Int64. No reader defect reproduced in these checks.
Comparison uses sorted text with Float64 to ten significant digits. Raw SQL, plans and logs in /mnt/nvme/sn/bench/queries.

| Suite | p | n | new/old | new/df | reads df/old/new | MB df/old/new | CPU s df/old/new | >1.10 old |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| C/P | 1 | 43 | 0.761 | 0.901 | 6796/6927/6295 | 4510/4469/4189 | 39.85/36.92/33.79 | 0 |
| C/P | 8 | 43 | 0.660 | 0.788 | 6670/6918/6341 | 4366/4449/4256 | 49.81/46.14/45.70 | 0 |
| C/P | 16 | 43 | 0.645 | 0.867 | 6701/6972/6390 | 4363/4480/4375 | 68.78/65.34/64.49 | 0 |
| TPC-H | 8 | 22 | 0.904 | 0.844 | 35904/66099/36962 | 11105/10854/10917 | 184.07/153.26/139.67 | 1 |
| TPC-H | 16 | 22 | 0.899 | 0.830 | 35904/80639/36878 | 11106/10920/10924 | 236.05/207.99/187.70 | 1 |
| 5/P | 1 | 18 | 0.987 | 0.727 | 300/812/294 | 228/106/107 | 5.33/4.96/5.02 | 3 |
| 5/P | 8 | 18 | 0.953 | 0.670 | 300/2375/331 | 228/109/110 | 7.60/8.12/6.90 | 3 |
| 5/P | 16 | 18 | 0.923 | 0.634 | 300/2306/341 | 228/113/113 | 8.58/10.19/9.12 | 3 |
| 5/V | 1 | 18 | 1.011 | 0.973 | 306/1472/1578 | 488/386/390 | 5.14/3.05/3.15 | 4 |
| 5/V | 8 | 18 | 0.883 | 0.587 | 234/2404/1485 | 484/389/390 | 6.95/5.49/4.52 | 0 |
| 5/V | 16 | 18 | 0.943 | 0.565 | 245/2367/1418 | 488/390/390 | 8.75/7.52/6.60 | 2 |

C = full ClickBench slice, 5 = single five-column file, P = Parquet, V = Vortex. df on V uses vortex-datafusion.
Per-query ratios, exact bytes, reads and CPU by partition count in cb.csv, tp10.csv, cbv.csv, small.csv, smallv.csv respectively.
Release Ohm with defaults disabled, LTO off, 16 codegen units, system allocator defaults.
quiet.sh, one warmup then five interleaved df/old/new collections per query. Ratios of median elapsed times,
including open and planning. Sums of process read calls, returned bytes and CPU seconds use independent medians.

**Reader finding, pilot.** Vortex C21 pushes LIKE in both plans, 646 hits. perf is denied (paranoid 4).
Linux profil CPU histogram (main executable, 16-byte buckets, nm symbols) sampled 234/538 in OnPair
decompression and none in compressed substring search. compressed.py failed (red-c21). compressed.patch
failed before the change (red-dict): first URL dictionary, 19,180 values, already vortex.varbinview.
Deleting eager conversion in flat::array leaves vortex.onpair (testdict). Search now sampled (dict-prof-cbv-16-C21-new.txt).
After change Vortex matches df on all 43 at 16 with the same six tie-breakers. This test uses the local data and is kept with raw output.
Vortex differential passed 2,000 files. generated_cases passed 2,000 seeds (6,250 executions).

| Vortex dictionary change alone, after/before | 1 | 8 | 16 |
|---|---:|---:|---:|
| C21 | .34 | .47 | .46 |
| C22 | .59 | .70 | .58 |
| C23 | .59 | .69 | .61 |
| C24 | .47 | .59 | .59 |

Known from pair-*.out, quiet, median of five per build (before then after). C21 at 16 reads 171.2→170.8 MB,
CPU .714→.339 s. Tradeoff: C13/34 at 8 +12%, C37 at 1 +14%. Repeated decoding on export is possible, unproven.

Single files, 18 runnable statements, geometric new/old and new/df at 1,8,16 (small.csv and smallv.csv).
Parquet .987/.727, .953/.670, .923/.634. Vortex 1.011/.973, .883/.587, .943/.565.
Vortex C27 1p: same 2.58 MB as C25, 0.119 vs 0.028 CPU s in profile (red-prefix).
Multi-key comparison dominates. Suspect eager evaluation of both keys. Left core unchanged.
Parquet C24 1p: red-contiguous failed on 34/301 samples in append_selected_views over a dense Range.
Dense loop passes the profile check. Isolated C24 ratios .96, .91, .97 at 1,8,16.
At 1, 15 reads and 5,832,060 bytes both, CPU .492→.474 s. C34 .86, 1.07, .99. See range-{dict,range}-*.out.
Parquet differential and generated_cases passed 2,000 each after the second change.

SF10 Q17 at 16: 1.115× old, +107 ms, both 744 MB. Inner join Partitioned vs CollectLeft.
HashTableLookupExpr 13.45% vs 7.26% sampled. Host omitted projected byte size.
narrow_build_side_can_be_collected failed (joinred, two hash repartitions) then passed (joingreen)
after calling DataFusion calculate_total_byte_size. Quiet Q17 ratios .86 at 8 and .84 at 16 (join-{range,join}-*.out).
At 16, 2112 reads and 744 MB both, CPU 10.42→8.27 s. Inner join now CollectLeft.
Geometric .905 across SF10 at 16, builds run in blocks so drift could explain some of the difference.
Final 16p row recheck matched SF1 and both ClickBench formats with the six tie-breakers (final-*.out).
Alternating build order for five Q17 pairs (ab-*.out) confirms .870 and .835. At 16, both
2114 reads and 744032024 bytes, CPU 10.27→8.14 s. Only Q17 crosses +10% at both 8 and 16 on SF10.
