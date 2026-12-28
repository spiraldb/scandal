# TPC-DS at eight workers

## SF1 Vortex

All 198 Next results match the stored reader answers. The nine CPU ratios above
1.5 against the cheaper stored control are all on DuckDB. One process per arm.
SIGPROF includes process setup. Paired CPU ratios compare the same scan with
and without testing a repeated dictionary code once per run.

Queries | CPU / better control | Work | Paired CPU
---|---|---|---
32, 40 | 1.70, 1.64 | Run expansion and index tests take 28/326 and 13/264 flat samples | .902, .901
21, 37, 82 | 1.89, 1.67, 2.02 | Inventory. Same bytes as current within 0.1%. Index tests take only 4, 2 and 2 samples | .962, .968, .910
74 | 1.58 | DuckDB joins 1,070,118 store rows to customer before grouping. Reader groups to 76,100 first | .980
88 | 2.08 | Eight time windows share a scan in the reader. Repeated scans read 41.8 vs 8.7 MB | .983
15, 30 | 1.58, 1.54 | Tuple heap sizing and allocation. The profile runs give only 1.50 and 1.26 against their cheaper control | —

The paired results for 74, 88 and 82 include parity. T4, T9, T20 and C21
give .950, 1.002, .914 and .994. The run check keeps the flat fallback when
a retained entry outside a slice would fail validation.

## SF10

DuckDB dsdgen, default Zstd Parquet groups and Vortex COPY, 24 tables.
Parquet takes 2.6 GiB and Vortex 2.7 GiB. No intermediate database.
Each measurement starts a fresh process. The pass includes the run check.
The join estimate is measured separately. CPU and wall ratios are geometric
means over complete triples. Peak process RSS is in MiB, including the host.

Host and format | Triples | CPU / reader | CPU / current | Wall / reader | Wall / current | Peak reader / current / Next
---|---:|---:|---:|---:|---:|---:
DuckDB Parquet | 99 | .995 | 1.027 | .969 | .940 | 2725 / 3067 / 2770
DuckDB Vortex | 99 | .803 | .930 | .943 | 1.128 | 2903 / 2893 / 2693
DataFusion Parquet | 97 | .689 | .859 | .606 | .697 | 4115 / 3551 / 4270
DataFusion Vortex | 96 | .367 | .776 | .455 | .786 | 4739 / 3506 / 4057

The serial pass took 20m06s. All 1,181 completed answers agree within
their host and format, including 395 Next results. Q18, Q65 and Q71
differ only within equal sort keys. DataFusion's Vortex reader exceeded
20s on Q72, so that triple stops there. Current Scandal timed out after
45s on DataFusion Q62 and Q99 in both formats. The Parquet Q62 process
reached at least 31 GiB outside the table above. In the first 3,000 samples
1,918 are in DataFusion collecting the build side of a hash join.

### Why the join side changes

The DuckDB scan reports integer distinct counts bounded by estimated output
rows. The test for a dense enough domain uses the input rows and input null
count. Only predicates owned by Scandal reduce the output estimate.

On Parquet Q11 the date scan estimates 727 rows (730 actual). Offering the
entire 73,049-key domain to the join gives 286,633 estimated store rows,
against 10,975,382 actual. Bounding distinct keys gives 11,460,492. DuckDB
can aggregate by customer key and year before joining wide customer records.
The uncombined join emits 10,715,999 rows. Row matching alone accounts for
2,048 of 21,204 profile samples against the reader's 645 of 14,252.
Q4 and Q74 have the same customer grouping. Q57 and Q37 switch hash sides.

### Other work

* DuckDB Parquet Q7 and Q27 keep the date equality in DuckDB. The scan
  cannot include it in its estimate. Q7 builds on 5,367,367 sales rows
  instead of 27,440 demographics rows. Q15 joins customer and address
  before date, while the reader applies the date join first.
* DataFusion Q29 builds the second partitioned join on catalog sales.
  Current builds on returns joined with store sales. Parquet peak RSS is
  975 vs 251 MiB, Vortex 1,171 vs 223 MiB, despite reading fewer bytes.
* Vortex inventory has work per range. DuckDB Q21 spends 779/2,116 samples
  proving conditions, 560 applying expressions and 336 executing join
  filters within those proofs. The host range expression binds per zone.
  The same proof stack accounts for 398/1,075 and 415/1,346 on Q37 and
  Q82, and 74/311 and 57/310 on Q32 and Q40. DataFusion Vortex Q21 spends
  138/622 proving and 136/622 testing, with 290K inventory rows on both arms.
* DuckDB Vortex Q88 repeats the SF1 scans, 432 vs 58 MB.
* DataFusion Parquet Q67 builds on 102K items. Current builds on 5.39M
  sales and probes in item order. The rollup emits 10.69M vs 5.79M partials,
  taking 15.83 vs 6.58 CPU seconds in partial aggregation. Next finishes
  in 7.61 vs 16.09 seconds. DataFusion Vortex Q87 also builds dimensions,
  reading 1.50M customer rows vs 653K and repartitioning an anti join.

### Scale and paired checks

Of the 20 cases over 1.5 CPU against the better control, 12 cross that
line only at SF10 against the SF1 Vortex and tpcds3 Parquet passes.
They are DuckDB Parquet 4, 7, 11, 15, 27, 57 and Vortex 57, DataFusion
Parquet 29, 67 and Vortex 21, 29, 87. The SF1 builds differ from SF10,
so crossing the line alone does not isolate scale.

DuckDB ab.py ratios with the output bound divided by without, eight workers.

Format | Queries | CPU | Wall
---|---|---|---
Parquet | 4, 11, 37, 57, 74, 82 | .694, .660, .705, .597, .621, .787 | .822, .796, .665, .681, .756, .724
Vortex | 57, 74 | .552, .543 | .688, .650
Parquet controls | T4, T9, T20, C21 | .979, 1.003, 1.009, 1.011 | 1.019, 1.004, .993, .996

Raw samples, plans and profiles are in the benchmark directories
`tpcds4` and `tpcds/sf10`.
