# ScanDAL and native Polars on SF10 Parquet

Native Polars wins the TPC-H total on both engines. ScanDAL takes
**34% longer streaming** and **10% longer in memory**. Count and the
selective scan are faster through ScanDAL on both engines. All 216
timed collections agree under the checks below.

| Engine | Native wall s | ScanDAL wall s | Wall ratio | CPU ratio | Wins / ties / losses |
|:--|--:|--:|--:|--:|--:|
| Streaming | 17.08 | 22.92 | 1.34× | 1.28× | 0 / 0 / 22 |
| In-memory | 33.09 | 36.42 | 1.10× | 1.08× | 3 / 6 / 13 |

The totals cover Q1–Q22. Each row below gives mean wall milliseconds and
ScanDAL/native ratios for wall time and process CPU. Lower is faster.
Wall differences within 3% are ties. [Timings](timings.csv) includes both
rounds for every pair.

| Work | Stream native | ScanDAL | Wall | CPU | Memory native | ScanDAL | Wall | CPU |
|:--|--:|--:|--:|--:|--:|--:|--:|--:|
| Selective | 25 | 17 | 0.69× | 0.63× | 21 | 12 | 0.56× | 0.49× |
| Wide | 2537 | 7740 | 3.05× | 1.72× | 2347 | 2873 | 1.22× | 1.20× |
| String | 1069 | 1714 | 1.60× | 1.38× | 981 | 1417 | 1.45× | 1.22× |
| Top-N | 601 | 3512 | 5.85× | 4.44× | 8850 | 8221 | 0.93× | 0.91× |
| Count | 14 | 7 | 0.54× | 0.63× | 11 | 3 | 0.32× | 0.36× |
| Q1 | 1828 | 2388 | 1.31× | 1.11× | 1939 | 2990 | 1.54× | 1.12× |
| Q2 | 175 | 277 | 1.58× | 1.40× | 250 | 266 | 1.06× | 1.07× |
| Q3 | 572 | 843 | 1.47× | 1.56× | 768 | 772 | 1.01× | 1.06× |
| Q4 | 312 | 503 | 1.61× | 1.49× | 661 | 696 | 1.05× | 1.15× |
| Q5 | 654 | 1094 | 1.67× | 1.59× | 1000 | 1078 | 1.08× | 1.08× |
| Q6 | 320 | 434 | 1.36× | 1.16× | 353 | 445 | 1.26× | 1.13× |
| Q7 | 695 | 1003 | 1.44× | 1.40× | 1030 | 1085 | 1.05× | 1.07× |
| Q8 | 832 | 1293 | 1.55× | 1.42× | 1138 | 1171 | 1.03× | 1.05× |
| Q9 | 1297 | 2204 | 1.70× | 1.73× | 2419 | 2332 | 0.96× | 0.95× |
| Q10 | 804 | 965 | 1.20× | 1.24× | 1010 | 1216 | 1.20× | 1.11× |
| Q11 | 81 | 142 | 1.75× | 1.68× | 121 | 124 | 1.02× | 1.03× |
| Q12 | 328 | 481 | 1.47× | 1.39× | 391 | 457 | 1.17× | 1.13× |
| Q13 | 847 | 1192 | 1.41× | 1.16× | 1810 | 2138 | 1.18× | 1.08× |
| Q14 | 445 | 544 | 1.22× | 1.19× | 501 | 554 | 1.11× | 1.10× |
| Q15 | 441 | 533 | 1.21× | 1.18× | 587 | 605 | 1.03× | 1.05× |
| Q16 | 133 | 172 | 1.29× | 1.33× | 172 | 173 | 1.01× | 1.10× |
| Q17 | 1563 | 1763 | 1.13× | 1.02× | 4739 | 4867 | 1.03× | 1.00× |
| Q18 | 1157 | 1698 | 1.47× | 1.49× | 4326 | 5735 | 1.33× | 1.39× |
| Q19 | 475 | 620 | 1.31× | 1.34× | 508 | 550 | 1.08× | 1.06× |
| Q20 | 845 | 1106 | 1.31× | 1.30× | 1658 | 1582 | 0.95× | 1.01× |
| Q21 | 3112 | 3448 | 1.11× | 1.11× | 7404 | 7304 | 0.99× | 1.06× |
| Q22 | 162 | 222 | 1.37× | 1.48× | 304 | 284 | 0.93× | 1.02× |

## Where the time goes

**Filtering.** ScanDAL evaluates the full callback predicates for Q6, Q9,
Q12 and Q19. The lineitem scans in Q6, Q12 and Q19 return 4,182,356,
310,803 and 1,284,344 rows respectively. Q13 and the Q16 supplier filter
use regex `.*`, which excludes newlines. LIKE `%` includes them, so
Polars evaluates these two expressions.
The Q16 part filter runs in ScanDAL. Count uses an empty projection
and reads only metadata.

**Delivery.** The plugin sends ordered batches through one Python iterator
per source. A worker waits for its previous batch to leave the iterator.
Streaming Wide delivers 976 batches and averages 4.1 cores against
7.3 native. Import takes 280 ms of CPU and replay takes 63 ms wall.
Scan CPU also varies. In two isolated Wide collections, kernel CPU
alone ranges from 5.50 to 13.44 seconds.

Streaming Top-N sends all 16 columns and 59,986,052 rows through that
iterator. Native Polars can apply a dynamic cutoff. The plugin receives
neither that cutoff nor join filters or aggregate expressions.

**Scan CPU.** [One-core profiles](profiles.csv) cover isolated requests
with the filter inputs included. Times below are process CPU seconds
for one collection. DataFusion drives ScanDAL through the local
`compare --scan-only` example with one partition.

| Request | Native Polars | ScanDAL in Polars | ScanDAL in DataFusion | Work visible in samples |
|:--|--:|--:|--:|:--|
| Q4 lineitem | 1.32 | 2.14 | 2.82 | Dictionary comparison and gathering selected dates |
| Q14 lineitem | 2.37 | 3.06 | 3.22 | Zstd dominates all three. The extra work is spread over decoding, copying and allocation |
| Q15 lineitem | 2.32 | 2.84 | 3.13 | Zstd accounts for 61% of ScanDAL samples in Polars |
| Q20 lineitem | 2.82 | 3.54 | 5.06 | Decompression and gathering 9.1 million survivors |
| String | 6.64 | 9.04 | 9.59 | Both ScanDAL hosts build string views and search them |
| Q11 partsupp | 0.59 | 0.95 | 0.81 | Decompression and decimal conversion |
| Q18 lineitem | 1.96 | 3.10 | 3.18 | Dictionary gather and decimal widening for Arrow |
| Q1 lineitem | 8.25 | 13.92 | 13.17 | Four decimal outputs, string gathers and fresh buffers |

Dictionary gather and decimal export account for 35% of Q18 samples
in ScanDAL with Polars and 43% with DataFusion. Native Polars decodes
directly to the output width. ScanDAL scheduler and Tokio runtime
symbols account for under 2% of samples in each Polars scan. Sampling
measures running time and cannot attribute waits.

The kernel denies `perf record` for cycles and CPU clock. The profiles
use a process CPU timer (`SIGPROF`, 1 ms) and ELF symbols. Columns after
`samples` count interrupted instructions by function family. Long system
calls can merge ticks. Q1 spends 7.32 s in the kernel through ScanDAL
in Polars and 3.60 s native. Fault counts alone miss the cost of touching
large pages. Q1 and Q18 use in-memory Polars, the others streaming.
The DataFusion comparison uses the existing j42 build and includes
process startup. Use it to identify shared costs.

## Method

Polars 2.2.0, eight pinned cores, local disk, 16 files per table except
one each for nation and region. Both readers use the same files.
[compare.py](compare.py) times construction through collection of the
[LazyFrames](queries.py), alternating order by query, engine and round.
Plain outputs match exactly in order. Query checks compare names, types
and all rows including duplicates, ignoring order with absolute and
relative float tolerances of 1e-9.

[Diagnostics](diagnostics.csv) uses [replay.py](replay.py) outside timing.
It replays captured batches and measures native requests separately.
Counts sum across sources. `pushed` and `residual` count conjuncts.
`fallback` names sources with residuals. Read counters exclude binding
and reflect metadata reuse. Times are milliseconds. `import_cpu` covers
calling-thread frame construction. `source_delta_cpu` subtracts replay,
import and native request CPU from ScanDAL query CPU. `plan_delta_cpu`
subtracts native query CPU from replay plus native request CPU. Both
are noisy estimates. Core counts are process CPU divided by wall time.

With [the package](../../python/scandal) installed, run from this directory
with `root` containing `parquet/00/lineitem.parquet` and its peers.

```sh
export POLARS_MAX_THREADS=8
queries=selective,wide,string,top,count,$(printf 'q%s,' {1..21})q22
taskset -c "$cores" python compare.py "$root" --queries "$queries" --readers native,parquet --rounds 2
for engine in streaming in-memory; do
  taskset -c "$cores" python replay.py "$root" "$queries" --engine "$engine"
done
```
