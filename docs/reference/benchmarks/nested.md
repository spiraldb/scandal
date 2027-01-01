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
| DataFusion | Parquet | N1 | 10 | 901.7 / 72.6 | 12.43× | 534 / 138 |
| DataFusion | Parquet | N2 | 10 | 1,230.4 / 149.2 | 8.24× | 545 / 206 |
| DataFusion | Parquet | N3 | 10 | 1,511.0 / 381.0 | 3.97× | 566 / 468 |
| DataFusion | Vortex | N1 | 10 | 683.9 / 120.9 | 5.66× | 1,054 / 223 |
| DataFusion | Vortex | N2 | 10 | 883.4 / 202.9 | 4.35× | 1,086 / 209 |
| DataFusion | Vortex | N3 | 10 | 1,041.2 / 578.9 | 1.80× | 1,188 / 412 |
| DuckDB | Parquet | N1 | 10 | 1,351.0 / 61.0 | 22.15× | 1,236 / 146 |
| DuckDB | Parquet | N2 | 10 | 1,421.4 / 126.4 | 11.25× | 1,237 / 203 |
| DuckDB | Parquet | N3 | 10 | 1,624.0 / 319.2 | 5.09× | 1,247 / 429 |
| DuckDB | Vortex | N1 | 10 | 122.6 / 102.6 | 1.20× | 213 / 195 |
| DuckDB | Vortex | N2 | 10 | 523.0 / 201.6 | 2.59× | 594 / 206 |
| DuckDB | Vortex | N3 | 10 | 710.5 / 647.8 | 1.10× | 590 / 1,910 |

DuckDB on Vortex has the smallest time saving on N3. ScanDAL uses more than three times the peak memory there. In a separate run the scan accounted for 1.54 GB at its peak, even though the filter passed only 310,803 rows to DuckDB. Counting the same lines without using order priority left peak RSS within 1% of N3 in five alternating runs. The peak cannot be explained by the parent column alone. We have yet to isolate the largest allocations.



## CPU and reads

The two values again give **native / ScanDAL**. CPU time sums all threads. Read calls and bytes are changes in the Linux process counters `syscr` and `rchar` over the timed interval. They include host reads and cache hits. Physical disk traffic may be much smaller.

| Host | Format | Query | CPU (ms) | Read calls | Bytes read (MB) |
| --- | --- | --- | ---: | ---: | ---: |
| DataFusion | Parquet | N1 | 6,948.3 / 421.6 | 185.0 / 185.0 | 914.23 / 17.10 |
| DataFusion | Parquet | N2 | 9,503.5 / 993.0 | 185.0 / 185.0 | 914.23 / 53.32 |
| DataFusion | Parquet | N3 | 11,691.6 / 2,621.7 | 185.0 / 475.0 | 919.30 / 345.30 |
| DataFusion | Vortex | N1 | 4,692.3 / 746.9 | 314.0 / 1,540.5 | 975.84 / 974.95 |
| DataFusion | Vortex | N2 | 6,169.2 / 1,414.6 | 317.5 / 1,485.5 | 975.84 / 974.95 |
| DataFusion | Vortex | N3 | 7,243.9 / 4,025.5 | 348.5 / 936.5 | 984.43 / 980.59 |
| DuckDB | Parquet | N1 | 10,546.1 / 428.2 | 144.0 / 142.0 | 924.35 / 16.97 |
| DuckDB | Parquet | N2 | 11,111.3 / 942.6 | 144.0 / 142.0 | 924.35 / 53.18 |
| DuckDB | Parquet | N3 | 12,670.2 / 2,435.1 | 144.0 / 408.5 | 924.35 / 345.17 |
| DuckDB | Vortex | N1 | 768.8 / 746.9 | 1,240.0 / 1,357.0 | 1,024.19 / 974.82 |
| DuckDB | Vortex | N2 | 3,724.9 / 1,551.3 | 1,181.5 / 1,281.0 | 1,003.72 / 974.82 |
| DuckDB | Vortex | N3 | 5,167.5 / 4,897.6 | 1,135.0 / 686.5 | 1,009.80 / 980.46 |

The Parquet files store the fields of a line in separate columns. For N1, ScanDAL reads about 17 MB to recover list lengths from the levels of one column. For N2 it reads about 53 MB, including quantities. The Vortex files in this run store each chunk of the list together. Both queries read about 975 MB through ScanDAL and use less CPU time than the native reader.

## Method

On 1 January 2027 we ran revision `87a0985df` with eight workers pinned to separate cores on a shared Linux VM (Intel Xeon, 2.80 GHz, local NVMe). Each pair used the same files in a warm page cache and a fresh process per reader. The first reader alternated between rounds. Each block of measurements started with a warm-up pair excluded from the medians. We ran ten pairs per comparison.

DuckDB 2.0.0 starts timing after creating the views. DataFusion 56.1.0 includes registration and has scan counters enabled. Both stop at result collection. The Parquet baselines use each host's own reader and the Vortex baselines use Vortex V2 at `f76cabae`. We compared unordered rows with multiplicity in each host across all readers, formats and rounds. We also checked the three queries against flat `orders` and `lineitem`.

[Reproduce the comparison](https://github.com/spiraldb/scandal/blob/develop/benchmarks/README.md#short-lists-unequal-lengths-and-nested-events) · [Individual samples](https://github.com/spiraldb/scandal/blob/develop/benchmarks/nested-sf10.jsonl) · [Benchmark summary](../benchmarks.md)

## Other nested workloads

The [list queries](https://github.com/spiraldb/scandal/blob/develop/benchmarks/sql/lists.sql) cover StatPopGen's 4,151 genotypes per variant and PolarSignals profiles with lines inside locations. StatPopGen S0–S10 include list reductions and wide lookups. U1–U5 expand one or two lists. U6 expands locations and then lines, requesting only the line number from each line record.

The [additional queries](https://github.com/spiraldb/scandal/blob/develop/benchmarks/sql/nested.sql) use null, empty and unequal lists in N4–N5 and nested GH Archive events in N6–N7. These single-file development workloads are separate from the SF10 measurements.

In U6 both adapters pass the requested line field through the two expansions. The PolarSignals Vortex file stores the line fields together, so requesting one field saves no reads. In the Parquet file, the line number is stored separately and the scan can skip the other fields. See [Lists and UNNEST](../../internals/lists.md) for how the scan reads selected fields and aligns lists.
