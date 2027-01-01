# Nested scans

In the [nested TPC-H queries](https://github.com/spiraldb/scandal/blob/develop/benchmarks/sql/nested.sql), each order contains a list of one to seven line items. Each format stores the same 15,000,000 SF10 orders and 59,986,052 lines across 16 files. The queries differ in what they need from the list.

| Query | Question | Required fields |
| --- | --- | --- |
| N1 | How many lines are there? | List lengths |
| N2 | How many units were ordered? | Quantity from each line |
| N3 | How many lines shipped by mail or ship meet the Q12 date conditions, by priority? | Order priority, ship mode and three dates |

N3 performs the filtering and grouping of TPC-H Q12 on data joined before the scan. The flat query also times the join. No query uses the line comment.

## Time and memory

Each pair of values gives **native / ScanDAL**. Speedup divides the native wall median by the ScanDAL wall median. Differences below 3% are ties. Peak RSS is the median of each process’s maximum resident memory, including the host.

| Host | Format | Query | Pairs | Wall (ms) | Speedup | Peak RSS (MiB) |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| DataFusion | Parquet | N1 | 15 | 1,396.2 / 118.7 | 11.77× | 512 / 139 |
| DataFusion | Parquet | N2 | 10 | 1,518.1 / 169.4 | 8.96× | 528 / 206 |
| DataFusion | Parquet | N3 | 10 | 1,883.0 / 437.2 | 4.31× | 554 / 477 |
| DataFusion | Vortex | N1 | 10 | 755.4 / 130.9 | 5.77× | 1,031 / 207 |
| DataFusion | Vortex | N2 | 10 | 936.7 / 209.5 | 4.47× | 1,107 / 215 |
| DataFusion | Vortex | N3 | 15 | 1,110.4 / 715.5 | 1.55× | 1,184 / 465 |
| DuckDB | Parquet | N1 | 10 | 1,390.0 / 62.5 | 22.23× | 1,210 / 148 |
| DuckDB | Parquet | N2 | 10 | 1,463.7 / 132.2 | 11.07× | 1,235 / 217 |
| DuckDB | Parquet | N3 | 10 | 1,657.6 / 325.7 | 5.09× | 1,244 / 417 |
| DuckDB | Vortex | N1 | 10 | 124.0 / 99.4 | 1.25× | 212 / 197 |
| DuckDB | Vortex | N2 | 10 | 634.5 / 231.1 | 2.75× | 683 / 201 |
| DuckDB | Vortex | N3 | 10 | 727.6 / 662.2 | 1.10× | 603 / 1,912 |

DuckDB on Vortex has the smallest time saving on N3. ScanDAL uses more than three times the peak memory there. In a separate run the scan accounted for 1.54 GB at its peak, even though the filter passed only 310,803 rows to DuckDB. Counting the same lines without using order priority left peak RSS within 1% of N3 in five alternating runs. The peak cannot be explained by the parent column alone. We have yet to isolate the largest allocations.

Median paired speedups varied by more than 10% across consecutive blocks of five pairs for DataFusion Parquet N1 (11.16×, 12.76×, 12.64×) and DataFusion Vortex N3 (1.79×, 1.60×, 1.63×).

## CPU and reads

The two values again give **native / ScanDAL**. CPU time sums all threads. Read calls and bytes are changes in the Linux process counters `syscr` and `rchar` over the timed interval. They include host reads and cache hits. Physical disk traffic may be much smaller.

| Host | Format | Query | CPU (ms) | Read calls | Bytes read (MB) |
| --- | --- | --- | ---: | ---: | ---: |
| DataFusion | Parquet | N1 | 7,800.8 / 470.7 | 185.0 / 185.0 | 914.23 / 17.10 |
| DataFusion | Parquet | N2 | 9,797.0 / 1,010.1 | 185.0 / 185.0 | 914.23 / 53.32 |
| DataFusion | Parquet | N3 | 12,317.5 / 2,731.1 | 185.0 / 479.5 | 919.30 / 345.30 |
| DataFusion | Vortex | N1 | 4,832.9 / 733.9 | 307.0 / 1,592.0 | 975.84 / 974.95 |
| DataFusion | Vortex | N2 | 6,502.6 / 1,437.0 | 315.5 / 1,520.5 | 975.84 / 974.95 |
| DataFusion | Vortex | N3 | 7,544.8 / 4,081.1 | 350.0 / 949.0 | 984.58 / 980.59 |
| DuckDB | Parquet | N1 | 10,778.5 / 443.9 | 144.0 / 142.0 | 924.35 / 16.97 |
| DuckDB | Parquet | N2 | 11,422.9 / 978.8 | 144.0 / 142.0 | 924.35 / 53.18 |
| DuckDB | Parquet | N3 | 12,912.2 / 2,511.4 | 144.0 / 410.5 | 924.35 / 345.17 |
| DuckDB | Vortex | N1 | 780.9 / 725.9 | 1,242.0 / 1,399.0 | 1,030.33 / 974.82 |
| DuckDB | Vortex | N2 | 3,950.3 / 1,553.8 | 1,213.5 / 1,306.0 | 1,004.74 / 974.82 |
| DuckDB | Vortex | N3 | 5,302.3 / 5,003.0 | 1,142.5 / 698.0 | 1,011.04 / 980.46 |

The Parquet files store the fields of a line in separate columns. For N1, ScanDAL reads about 17 MB to recover list lengths from the levels of one column. For N2 it reads about 53 MB, including quantities. The Vortex files in this run store each chunk of the list together. Both queries read about 975 MB through ScanDAL and use less CPU time than the native reader.

## Method

On 1 January 2027 we ran revision `d720154e3` with eight workers pinned to separate cores on a shared Linux VM (Intel Xeon, 2.80 GHz, local NVMe). A separate query ran on other cores during part of the DataFusion run. Each pair used the same files in a warm page cache and a fresh process per reader. The first reader alternated between rounds. Each block of measurements started with a warm-up pair excluded from the medians. We ran ten pairs per comparison, then added five pairs where the two groups of five differed by more than 10%.

DuckDB 2.0.0 starts timing after creating the views. DataFusion 56.0.0 includes registration and has scan counters enabled. Both stop at result collection. The Parquet baselines use each host's own reader and the Vortex baselines use Vortex V2 at `f76cabae`. We compared unordered rows with multiplicity in each host across all readers, formats and rounds. We also checked the three queries against flat `orders` and `lineitem`.

[Reproduce the comparison](https://github.com/spiraldb/scandal/blob/develop/benchmarks/README.md#short-lists-unequal-lengths-and-nested-events) · [Individual samples](https://github.com/spiraldb/scandal/blob/develop/benchmarks/nested-sf10.jsonl) · [Benchmark summary](../benchmarks.md)

## Other nested workloads

The [list queries](https://github.com/spiraldb/scandal/blob/develop/benchmarks/sql/lists.sql) cover StatPopGen's 4,151 genotypes per variant and PolarSignals profiles with lines inside locations. StatPopGen S0–S10 include list reductions and wide lookups. U1–U5 expand one or two lists. U6 expands locations and then lines, requesting only the line number from each line record.

The [additional queries](https://github.com/spiraldb/scandal/blob/develop/benchmarks/sql/nested.sql) use null, empty and unequal lists in N4–N5 and nested GH Archive events in N6–N7. These single-file development workloads are separate from the SF10 measurements.

The SF10 results do not generalize to every list. On the PolarSignals Vortex file, DuckDB U6 is slower through ScanDAL. The file stores the line fields together. Rebuilding the list with nulls in the unrequested fields takes extra work without reducing bytes read. On Parquet, those fields can be skipped. See [Lists and UNNEST](../../internals/lists.md) for how the scan reads selected fields and aligns lists.
