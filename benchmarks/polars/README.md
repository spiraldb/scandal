# ScanDAL in Python Polars at SF10

Native Polars Parquet wins the 22-query total on both engines.
The same Parquet files take **55% longer streaming** and **18% longer
in memory** through ScanDAL. The selective scan is faster through
ScanDAL on both engines. Streaming Top-N has the biggest absolute
plain-scan loss, 3.82 s. Count has the biggest relative loss.

All 216 first-round collections and 182 reverse-order collections agreed
within the checks below. The LazyFrames implement the full queries from
the repository SQL. The published Polars scripts were unavailable offline,
so this is a measurement of [these query definitions](queries.py).

## Paired totals for Q1 through Q22

All native measurements use Polars Parquet. Seconds are sums across queries.
The last column counts ScanDAL wins, ties and losses by wall time.

| Engine | ScanDAL input | Native s | ScanDAL s | Wall ratio | Process CPU ratio | W / T / L |
|:--|:--|--:|--:|--:|--:|--:|
| Streaming | Parquet | 18.69 | 28.91 | 1.55× | 1.40× | 0 / 0 / 22 |
| Streaming | Vortex | 19.13 | 22.79 | 1.19× | 0.90× | 9 / 3 / 10 |
| Streaming | Lance | 18.73 | 24.32 | 1.30× | 1.21× | 6 / 4 / 12 |
| In-memory | Parquet | 38.14 | 45.09 | 1.18× | 1.15× | 6 / 3 / 13 |
| In-memory | Vortex | 36.87 | 37.27 | 1.01× | 0.85× | 12 / 5 / 5 |
| In-memory | Lance | 38.05 | 39.98 | 1.05× | 1.04× | 13 / 1 / 8 |

## Time by query

Each multiple is ScanDAL wall time divided by native Parquet wall time.
Lower is faster. The native milliseconds shown belong to the Parquet pair.
Vortex and Lance compare different storage formats against native Parquet.
[Individual timings](timings.csv) give the corresponding native baseline
and reader wall and process CPU times in milliseconds for each round.
Empty fields mean there was no repeat for that pair.

| Work | Stream native ms | Parquet | Vortex | Lance | Memory native ms | Parquet | Vortex | Lance |
|:--|--:|--:|--:|--:|--:|--:|--:|--:|
| Selective | 21 | 0.78× | 0.59× | 8.11× | 18 | 0.65× | 0.47× | 12.54× |
| Wide | 3295 | 1.28× | 0.79× | 0.98× | 3500 | 1.04× | 0.65× | 1.20× |
| String | 1239 | 1.51× | 1.53× | 1.40× | 1103 | 1.52× | 1.67× | 1.36× |
| Top-N | 658 | 6.80× | 4.37× | 6.12× | 9131 | 1.08× | 0.90× | 1.06× |
| Count | 18 | 16.49× | 10.83× | 14.54× | 13 | 16.14× | 8.73× | 16.18× |
| Q1 | 1616 | 1.34× | 0.91× | 1.52× | 2264 | 1.47× | 1.20× | 1.27× |
| Q2 | 210 | 1.33× | 0.95× | 0.91× | 333 | 0.89× | 0.67× | 0.85× |
| Q3 | 657 | 1.50× | 1.36× | 1.36× | 1000 | 1.04× | 0.95× | 0.91× |
| Q4 | 387 | 1.55× | 1.22× | 1.39× | 728 | 1.12× | 1.01× | 1.10× |
| Q5 | 778 | 1.79× | 1.03× | 1.24× | 1411 | 0.90× | 0.56× | 0.77× |
| Q6 | 373 | 3.59× | 2.97× | 3.07× | 414 | 2.77× | 2.39× | 2.46× |
| Q7 | 756 | 1.40× | 1.24× | 0.92× | 1197 | 0.97× | 0.94× | 0.70× |
| Q8 | 880 | 1.52× | 0.84× | 0.87× | 1179 | 1.02× | 0.48× | 0.73× |
| Q9 | 1511 | 1.63× | 1.22× | 1.23× | 3152 | 0.94× | 0.74× | 0.91× |
| Q10 | 794 | 1.25× | 1.12× | 1.40× | 1186 | 1.13× | 1.05× | 1.08× |
| Q11 | 90 | 1.67× | 0.97× | 0.91× | 131 | 0.99× | 0.72× | 0.88× |
| Q12 | 371 | 4.06× | 3.63× | 3.48× | 411 | 3.19× | 3.05× | 2.89× |
| Q13 | 975 | 1.45× | 1.03× | 1.26× | 2500 | 1.11× | 0.94× | 1.00× |
| Q14 | 511 | 1.36× | 0.79× | 1.01× | 620 | 1.10× | 0.70× | 0.95× |
| Q15 | 540 | 1.32× | 0.94× | 1.01× | 810 | 1.10× | 0.87× | 0.88× |
| Q16 | 177 | 1.36× | 0.96× | 0.99× | 207 | 1.19× | 0.96× | 0.94× |
| Q17 | 2027 | 1.20× | 0.95× | 0.92× | 5446 | 0.95× | 0.92× | 0.91× |
| Q18 | 1292 | 1.63× | 1.48× | 1.45× | 5348 | 1.44× | 1.02× | 1.34× |
| Q19 | 539 | 4.12× | 3.28× | 3.95× | 552 | 3.76× | 3.31× | 3.42× |
| Q20 | 899 | 1.32× | 1.00× | 0.98× | 1906 | 1.14× | 1.02× | 0.84× |
| Q21 | 3152 | 1.08× | 0.90× | 0.93× | 7132 | 1.00× | 1.01× | 0.85× |
| Q22 | 156 | 1.29× | 0.96× | 1.05× | 211 | 0.94× | 1.00× | 1.16× |

## What crosses the IO boundary

Streaming Top-N over native Parquet has a dynamic predicate on
`l_extendedprice` in the optimized plan. The Python scan has none.
It returns all 16 columns for 59,986,052 rows to find 100. With native
Parquet alone, collecting the same query with
`optimizations=pl.QueryOptFlags(predicate_pushdown=False)` removes the
dynamic predicate. There is no static filter. In a separate equal-result
pair this moves streaming from 609 to 2,043 ms and process CPU from
4.66 to 14.07 s. In memory the times are 9.90 and 9.83 s. The streaming
effect is substantial. The control does not explain the entire 3.82 s
wall gap in the main comparison.

Native count projects zero columns. The callback requests `l_orderkey`.
Streaming ScanDAL Parquet delivers 976 batches, reading 58.45 MB in 524
scan requests. Native Parquet materializing that single column separately
uses 1.17 CPU seconds. The complete native count uses 0.038 CPU seconds.

The installed Polars 2.2 `io/plugins.py` wraps one iterator. Its arguments
are column names, an optional expression, a prefix before filtering and
a batch size hint. The streaming graph has one `streaming-python-scan`
per source. The cached Rust Polars 0.55.2 code in the stream graph builder
and batch source advances one Python iterator serially. That code is a
reference for the mechanism, separate from the installed binary. Workers
within a scan can produce batches in parallel. Delivery still passes
through one ordered sequence of Python calls.

A richer integration could recognize ScanDAL's `PythonScan` using
`IOSourceScanFunction.io_source` from an execution engine's post-optimization
callback. It would hand over a whole sort with its slice, ordering and tie
keys, or the aggregate and group keys, and retain the Polars subtree for
unsupported shapes. Count and streaming Top-N justify investigating this
route. A live join filter would additionally need an execution-time channel
from the build side. Supplying estimates to influence join planning would
need an earlier optimizer interface. The Python hooks are unstable. The
measurements here use only the ordinary IO source.

## Reading the loss measurements

[Diagnostics](diagnostics.csv) has a row for each slower pair, with
milliseconds for times and counts for physical work. [replay.py](replay.py)
records the arguments and output frames of each callback, then collects the
same query from those frames and checks the result again. It also issues each
recorded Parquet request separately through native Polars, including input
columns required for filters. These are separate experiments off the timed
path. They help locate costs. They cannot isolate the exact savings from
a different optimizer.

* `scan_reads`, `scan_bytes`, `scan_rows` and `values_tested` come from scan
  counters, excluding binding. Rows sum over inputs. `yielded_rows` counts
  rows after fallback. `fallback` lists the tables whose entire callback
  predicate ran in Polars. `residual_wall` sums elapsed time in these batch
  filters. It can overlap the scan and other filters.
* `import_cpu` measures calling-thread CPU in Arrow to Polars frame
  construction. It excludes Rust export and wait time. `replay_wall` and
  `replay_cpu` include iteration of the prepared frames and all downstream
  operators, with no scan, import or residual. The CPU-to-wall ratios
  `native_cores` and `scan_cores` show average parallelism in the main runs.
* `native_request_cpu` sums process CPU for the separate native Parquet
  requests. It is a common reference across the three formats.
  `source_delta_cpu` estimates excess CPU for scanning, export and residuals
  by subtracting replay, import and native request CPU from the ScanDAL
  query CPU. `plan_delta_cpu` takes native request plus replay CPU and
  subtracts native query CPU. It estimates the cost of splitting at this
  boundary, including extra materialization, unavailable pushdown and
  downstream plan differences. These estimates can be negative. They are
  noisy when isolated scans have different scheduling, caches or batch sizes.
  Wall times of overlapping stages cannot be added.

### Where time goes

These are the likely contributors for the slower runs. Numbers here are
for Parquet unless a different reader is named. The CSV separates every
reader and engine. Dynamic predicates refer to selections visible at native
scans in the optimized streaming plans. Seeing one establishes a pushdown
opportunity. Only Top-N has a direct on/off measurement.

| Work | Evidence for the loss |
|:--|:--|
| Selective | Only Lance loses. Parquet tests 65,536 values and delivers 60,169 rows in one streaming batch. Lance tests 59.43 million values and reads 149.21 MB against 1.13 MB on Parquet. Both imports take under 1 CPU ms. |
| Wide | Streaming uses 5.0 cores against 7.2 native despite lower CPU time. Import takes 305 CPU ms and replay takes 51 ms wall for 976 batches. Ordered delivery and incomplete overlap matter here. The small in-memory Parquet difference is below the variation between native runs. |
| String | Scan cost on Parquet. The pushed literal tests all 60 million comments. Streaming import takes 69 CPU ms and replay 16 ms wall. Vortex uses less CPU but averages only 2.4 cores. |
| Top-N | Missing dynamic filtering dominates streaming. In memory both readers materialize wide input. Replay alone takes 3.77 s and import uses 136 CPU ms. The small in-memory gap has no clear pushdown cause. |
| Count | The callback requires an ordinary column and receives every row. Native uses metadata. |
| Q1 | 59.1 million rows reach aggregation. Streaming shows extra downstream and materialization cost. In memory the larger gap coincides with average parallelism falling from 7.4 to 5.6 cores. |
| Q2 | Both the scan and the split plan contribute. Native can dynamically filter partsupp. Import takes 21 CPU ms. |
| Q3 | Native streaming dynamically filters lineitem and orders. The split plan costs more CPU. The 40 ms in-memory loss is small and its cause is uncertain. |
| Q4 | Extra scan CPU on both engines. The date comparison is pushed but 38.5 million rows still cross the boundary. |
| Q5 | Native can dynamically filter lineitem and customer. The split plan adds more CPU than the source on Parquet. |
| Q6 | The quantity comparison uses a decimal literal with a different scale. The combined source filter runs in Polars on 60 million rows and emits 4.18 million. Residuals take 1.16 s streaming and 1.05 s in memory. |
| Q7 | The source emits 34.8 million rows. Native applies dynamic filters to three scans. Both extra scan work and the split plan contribute. |
| Q8 | The source emits 66.2 million rows. Native has dynamic filters on lineitem, customer and orders. Extra CPU appears downstream of the scan. |
| Q9 | The part regex runs in Polars. Native can dynamically filter lineitem and orders. The split plan costs substantially more CPU even with similar isolated scan CPU. |
| Q10 | Native dynamically filters lineitem in streaming. The in-memory Parquet loss is concentrated in the scan. |
| Q11 | Extra CPU mainly in scanning partsupp. Native also has a dynamic predicate there. |
| Q12 | List membership prevents lowering the combined lineitem filter. Across sources 75 million rows become 15.3 million. Residuals take 1.21 s streaming and 1.16 s in memory. Native can also filter orders dynamically. |
| Q13 | The orders regex runs on batches in Polars. Residuals take 1.01 s streaming and 0.89 s in memory. |
| Q14 | The date range is pushed. Both engines spend more CPU at the source with only 2.7 million rows delivered. |
| Q15 | Similar scan cost for the three-month date range. The adapter delivers 2.4 million rows before aggregation. |
| Q16 | List and regex filters fall back on part and supplier. Residuals take 121 and 92 ms respectively on the two engines. |
| Q17 | Lineitem enters twice. The scan delivers 120 million rows. Native can apply a dynamic predicate and import takes 196 CPU ms. |
| Q18 | Streaming requests the same lineitem pair twice. In memory Polars reuses one scan but replaying the group and joins is expensive. Native can dynamically filter orders. |
| Q19 | Decimal casts and list membership leave both filters to Polars. 62 million rows become 1.3 million. Residuals take 2.27 s streaming and 1.87 s in memory. |
| Q20 | Extra scan CPU dominates streaming. Native can dynamically filter partsupp. In memory the split plan has the larger CPU cost. |
| Q21 | Scan and replay CPU differences mostly cancel. Average parallelism falls from 6.9 to 6.5 cores. The data do not isolate a single cause. |
| Q22 | Streaming has extra scan CPU and native can dynamically filter orders. In-memory Lance uses 4.5 cores against 6.0 native despite lower CPU time. |

Vortex often spends less CPU while losing wall time. For example, in
streaming Q3, Q4, Q7 and Q10 it averages 3.0 to 5.6 cores, against
6.4 to 6.9 native. In-memory Q1 and Q10 have the same pattern.
Lance has more scan CPU on in-memory Wide, Q1 and Q10. Streaming
Lance Q3, Q5 and Q9 save scan CPU but lose more downstream.
The batch filters on Q6, Q12 and Q19 affect all three formats.

## What is measured

Local TPC-H SF10, 59,986,052 lineitem rows, Polars 2.2.0, eight cores.
The process and its threads share one eight-core affinity mask. Polars has
eight workers. ScanDAL has a separate pool of eight workers on those same
cores. The package has no Rust Polars dependency. Both native and plugin
runs use the same Python installation and Polars execution engine.

The [22 LazyFrames](queries.py) use the query definitions and parameters in
the repository’s [TPC-H SQL](../../crates/scandal-next-datafusion/examples/queries/tpch.sql).

The native reader is always `pl.scan_parquet`. Both the Parquet and Vortex
datasets contain 16 files per table except for nation and region, with one
each. The supplied Lance datasets have 58 lineitem, 15 orders, eight
partsupp, two customer, two part and one each of supplier, region and nation
data files. Neither the Vortex nor Lance Python package was installed.
Their ratios include differences in format, encoding and layout.

[compare.py](compare.py) times construction, schema binding and collection.
It starts a fresh LazyFrame per execution, keeps each process's caches and
does no cache flushing. Reader order alternates by query and engine. One
reverse-order repeat includes the native baseline and only readers more than
10% away from it in the first round. Each ratio divides the mean reader
time by the mean native time in **the same rounds**. This makes the native
denominator specific to the pair. Totals sum those paired means. A difference
within 3% counts as even. One or two observations can show a large cost,
but give little precision for a close race.

Frame checks and garbage collection run outside timing. Plain scans require
exact ordered equality. The SQL comparisons check names, types and all rows
including duplicates, ignoring row order and allowing relative and absolute
float error of 1e-9. They compare all readers against the first in the round.
Queries include their sort and limit during timing.

The plain scans use lineitem. Selective reads four columns for order keys
below 60,000. Wide returns all 16 columns. String matches the literal
`packages` in comments and returns order key and comment. Top-N returns
all columns of the 100 highest extended prices, breaking ties by order key
and line number. Count requests `pl.len()`.

## Reproduction

Install [the package](../../python/scandal) into an environment with Polars
2.2.0. Supply the SF10 root containing `parquet/00/lineitem.parquet`,
`vortex/00/lineitem.vortex` and `lance/lineitem.lance` and the other tables.
Run on eight assigned CPUs, setting `POLARS_MAX_THREADS=8` before import.
The optional `--cores-file` checks the current allocation at each sample.

```sh
export POLARS_MAX_THREADS=8
cd benchmarks/polars
taskset -c "$cores" python compare.py "$root" --queries count,selective,string,top,wide > scans.jsonl
taskset -c "$cores" python compare.py "$root" --queries "$(printf 'q%s,' {1..21})q22" > tpch.jsonl
taskset -c "$cores" python compare.py "$root" --repeat-from scans.jsonl tpch.jsonl > repeats.jsonl
taskset -c "$cores" python replay.py "$root" q6,q12,q19 --reader parquet --engine streaming
```
