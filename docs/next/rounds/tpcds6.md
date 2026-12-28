# TPC-DS with interleaved controls

All 792 Next results match every completed control by row multiset.
787 complete triples, 2,371 answers. Five SF10 DataFusion timeouts.
Current Scandal on Q62 reached 18 GB on Vortex in 264 s. Its Parquet
Q62 and both Q99 runs stopped at 50 s. The Vortex reader on Q72 used
eight cores for 127 s. The two other arms agree in all five cases.

Eight workers, fresh processes, rotated first arm for each triple.
The SF1 DataFusion Parquet Q37 control repeated every ten queries ranged
from 70 to 102 CPU ms during concurrent builds. Geometric means for complete
triples only. R is the host reader, S current Scandal. DuckDB uses Vortex v1.

| SF | Host and file | n | CPU/R | CPU/S | wall/R | wall/S |
|---:|---|---:|---:|---:|---:|---:|
|1|DuckDB Parquet|99|1.025|1.069|.948|.936|
|1|DuckDB Vortex|99|.950|1.007|.942|1.016|
|1|DataFusion Parquet|99|.692|.692|.709|.620|
|1|DataFusion Vortex|99|.445|.622|.577|.694|
|10|DuckDB Parquet|99|.946|1.045|.923|.980|
|10|DuckDB Vortex|99|.732|.876|.730|.946|
|10|DataFusion Parquet|97|.666|.858|.595|.707|
|10|DataFusion Vortex|96|.358|.770|.440|.774|

Across the 787 triples Next uses .689 of reader CPU and .853 of current
Scandal CPU. SF1 gives .740 and .825, SF10 .640 and .883.

## Where CPU goes

* DataFusion Q67 builds on 102K items. Current builds on filtered sales
  and the rollup gets item order. The Parquet profile has 3,845 samples
  in the leading group column kernel against 1,502. Q29 builds on catalog
  sales instead of the selective returns join. Vortex spends 1,172 samples
  in the hash map build. See tpcds5 for the estimates behind these plans.
* DuckDB Q72 joins inventory to the two calendars before the sales join.
  The reader joins the calendars to filtered sales first. Both estimate 364
  dates. Parquet feeds 27.06M inventory rows against 2.60M. Probing the
  hash table takes 7,531 samples against 179, Vortex 7,498 against 181.
  The sales join takes the 364 dates first on the reader. Next joins
  them to the second calendar first (2,547 estimated pairs).
  The scan has no joint distribution for week, sale date and ship date.
* DuckDB Vortex Q88 reads 432 MB against 58 MB due to different joins
  under eight time windows. See tpcds5 on shared subplans.
* DataFusion Vortex Q93 mixes hash build (1,226 samples) with unpacking
  (370) and fixed-width gathers (249). Mask and gather work overlaps
  sn-small. Q57 spends 523 samples in group columns against 378.
* DuckDB Parquet Q64 and Q11 spend 1,904/16,369 and 508/12,855 samples
  appending dictionary codes. The hottest instructions on both gather
  by validity rank, check each code and append individual validity bits.

The shared Parquet decoder reserves the selected code slots and appends
their validity once. Nulls clear their slots. Rank still advances through
every defined row, including those filtered out. In ab.py the gather takes
.870, .763 and .772 CPU at 5%, 50% and 94% selected. SF10 DuckDB Parquet
Q64 takes .944 CPU, Q11 .972 and Q93 1.000 across five pairs, with equal
answers. The decoder serves both versions of Scandal. No change to the
host join orders or Vortex filtering.

## Losses by CPU milliseconds

bench/fairds/fair.py writes raw.jsonl. pairs.py runs ab.py -w 8 -r 3 for
each arm over 1.15. Of 159 pairs, 64 retain a median ratio over 1.15.
The table sorts median CPU differences in ms. Each arm has its own row. D/F are DuckDB/DataFusion,
P/V are Parquet/Vortex. The raw sweep and pairs use ab88305e0.

| Extra CPU ms | SF | Query | Control | Ratio |
|---:|---:|---|---|---:|
| 9899.8 | 10 | FV67 | S | 1.481 |
| 9420.6 | 10 | FP67 | S | 1.393 |
| 7722.5 | 10 | DP72 | R | 5.46 |
| 6763.1 | 10 | DV72 | R | 4.96 |
| 2122.5 | 10 | FV29 | S | 2.316 |
| 1908.7 | 10 | DP64 | R | 1.427 |
| 1240.4 | 10 | FP29 | S | 1.498 |
| 1190.8 | 10 | DV88 | R | 2.1 |
| 1070.2 | 1 | FP67 | S | 1.542 |
| 1043.5 | 1 | FV67 | S | 1.56 |
| 1025.4 | 10 | FV93 | S | 1.226 |
| 754.7 | 10 | FV38 | S | 1.346 |
| 720.6 | 10 | FV57 | S | 1.191 |
| 711.1 | 10 | FV87 | S | 1.339 |
| 694.8 | 1 | DP72 | R | 3.113 |
| 645.2 | 10 | FV17 | S | 1.462 |
| 491.5 | 1 | DV72 | R | 2.376 |
| 485.7 | 10 | DV29 | R | 1.432 |
| 444.7 | 10 | FP54 | R | 1.477 |
| 407.4 | 10 | FP54 | S | 1.487 |
| 375.6 | 10 | FP49 | S | 1.169 |
| 363.0 | 10 | DP93 | R | 1.163 |
| 320.3 | 10 | FP68 | S | 1.17 |
| 294.9 | 10 | DP33 | S | 1.179 |
| 279.8 | 1 | FP22 | R | 1.209 |
| 213.2 | 10 | FP73 | S | 1.189 |
| 189.7 | 1 | DV88 | R | 1.937 |
| 185.0 | 10 | DP98 | S | 1.155 |
| 175.7 | 10 | DP54 | S | 1.158 |
| 166.3 | 1 | DP64 | R | 1.222 |
| 148.6 | 10 | DP15 | R | 1.63 |
| 142.8 | 10 | DP69 | S | 1.179 |
| 140.1 | 10 | DV82 | S | 1.382 |
| 121.1 | 10 | DP8 | S | 1.161 |
| 118.1 | 10 | DV37 | S | 1.531 |
| 113.5 | 10 | DV21 | S | 1.45 |
| 91.0 | 1 | DV29 | R | 1.475 |
| 87.1 | 10 | DP99 | R | 1.184 |
| 82.5 | 1 | DP59 | R | 1.195 |
| 72.3 | 1 | DP93 | R | 1.31 |
| 70.0 | 1 | FV93 | S | 1.157 |
| 65.3 | 1 | DV7 | R | 1.252 |
| 61.4 | 1 | DP45 | R | 1.56 |
| 59.9 | 10 | DP21 | S | 1.182 |
| 59.4 | 1 | DV50 | R | 1.232 |
| 58.5 | 1 | DP2 | R | 1.235 |
| 53.2 | 1 | DP29 | R | 1.188 |
| 44.2 | 1 | DP15 | R | 1.643 |
| 33.6 | 1 | DP6 | R | 1.164 |
| 26.5 | 1 | DV21 | S | 1.445 |
| 25.7 | 1 | DV17 | S | 1.197 |
| 25.6 | 10 | DV32 | S | 1.26 |
| 25.1 | 1 | DV25 | S | 1.217 |
| 24.3 | 1 | DP62 | R | 1.21 |
| 20.4 | 1 | DP21 | R | 1.328 |
| 16.7 | 1 | DV20 | S | 1.241 |
| 16.2 | 1 | DV15 | R | 1.26 |
| 15.8 | 1 | DP83 | R | 1.175 |
| 15.4 | 1 | DV83 | R | 1.179 |
| 15.2 | 1 | DP41 | R | 1.449 |
| 13.8 | 1 | DV3 | R | 1.167 |
| 13.5 | 1 | DP40 | R | 1.202 |
| 13.4 | 1 | DV82 | S | 1.186 |
| 11.4 | 1 | DV90 | R | 1.254 |
