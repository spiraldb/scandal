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

{timing}

DuckDB on Vortex has the smallest time saving on N3. ScanDAL uses more than three times the peak memory there. In a separate run the scan accounted for 1.54 GB at its peak, even though the filter passed only 310,803 rows to DuckDB. Counting the same lines without using order priority left peak RSS within 1% of N3 in five alternating runs. The peak cannot be explained by the parent column alone. We have yet to isolate the largest allocations.

{variation}

## CPU and reads

The two values again give **native / ScanDAL**. CPU time sums all threads. Read calls and bytes are changes in the Linux process counters `syscr` and `rchar` over the timed interval. They include host reads and cache hits. Physical disk traffic may be much smaller.

{work}

The Parquet files store the fields of a line in separate columns. For N1, ScanDAL reads about 17 MB to recover list lengths from the levels of one column. For N2 it reads about 53 MB, including quantities. The Vortex files in this run store each chunk of the list together. Both queries read about 975 MB through ScanDAL and use less CPU time than the native reader.

## Method

On 1 January 2027 we ran revision `d720154e3` with eight workers pinned to separate cores on a shared Linux VM (Intel Xeon, 2.80 GHz, local NVMe). A separate query ran on other cores during part of the DataFusion run. Each pair used the same files in a warm page cache and a fresh process per reader. The first reader alternated between rounds. Each block of measurements started with a warm-up pair excluded from the medians. We ran ten pairs per comparison, then added five pairs where the two groups of five differed by more than 10%.

DuckDB 2.0.0 starts timing after creating the views. DataFusion 56.0.0 includes registration and has scan counters enabled. Both stop at result collection. The Parquet baselines use each host's own reader and the Vortex baselines use Vortex V2 at `f76cabae`. We compared unordered rows with multiplicity in each host across all readers, formats and rounds. We also checked the three queries against flat `orders` and `lineitem`.

[Reproduce the comparison](https://github.com/spiraldb/scandal/blob/develop/benchmarks/README.md#short-lists-unequal-lengths-and-nested-events) · [Individual samples](https://github.com/spiraldb/scandal/blob/develop/benchmarks/nested-sf10.jsonl) · [Benchmark summary](../benchmarks.md)

## Other nested workloads

The [list queries](https://github.com/spiraldb/scandal/blob/develop/benchmarks/sql/lists.sql) cover StatPopGen's 4,151 genotypes per variant and PolarSignals profiles with lines inside locations. StatPopGen S0–S10 include list reductions and wide lookups. U1–U5 expand one or two lists. U6 expands locations and then lines, requesting only the line number from each line record.

The [additional queries](https://github.com/spiraldb/scandal/blob/develop/benchmarks/sql/nested.sql) use null, empty and unequal lists in N4–N5 and nested GH Archive events in N6–N7. These single-file development workloads are separate from the SF10 measurements.

The SF10 results do not generalize to every list. On the PolarSignals Vortex file, DuckDB U6 is slower through ScanDAL. The file stores the line fields together. Rebuilding the list with nulls in the unrequested fields takes extra work without reducing bytes read. On Parquet, those fields can be skipped. See [Lists and UNNEST](../../internals/lists.md) for how the scan reads selected fields and aligns lists.
