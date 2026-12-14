# Project fragmented selections onto physical zones

On one worker, the Vortex ordered LIMIT query in DuckDB took **7.0% less
time** with the new bitmap projection. This local improvement leaves a
large gap to the native reader. There was no clear benefit at four workers.

## Decision and cost

When a bitmap has many runs within each zone, walking the selected runs
can repeatedly map the same zone. For example, an alternating bitmap over
65,536 rows has 32,768 selected runs. A single covering zone needs one
nonempty-intersection test. A ragged partition previously needed boundary
searches for each of those runs.

The new path looks up the overlapping ordinal span once and probes each
candidate zone with a borrowed bit view. Zones are disjoint. Even when
every probe must scan to the end, work is bounded by the bitmap word
count plus the number of probes and the initial lookup. The output needs
one temporary bit per candidate zone. Probe only if the zone count is
below both the word count and selected row count and at most the unset
row count. Point selections, fine cuts and other row representations
retain the existing walk. Counts only bound possible fragmentation.
Clustered bitmaps with a few long runs can pay extra per-zone overhead.

The row-wise oracle checks membership, complete and partial zones,
ordinal iteration, expansion and set operations. Cases include offsets
around a word boundary, set padding outside the view, interior holes,
a nonzero starting ordinal, ragged cuts and a clipped final zone.

## Paired experiment

The [host controls](host-controls.md) at `63932555` and this change ran
on the same node, inputs and compiler settings. Each block used four
processes in random ABBA or BAAB order (seed 1441). For each process take
the median of 17 warm SQL times. Average the two process medians per arm
in each block and use the median paired ratio. Intervals are the central
95% of 5,000 bootstrap resamples of whole blocks. Separate arm medians
can differ from the paired estimate.

| Workers | Blocks | Control | Candidate | Reduction and interval | CPU per process | Peak RSS per process |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 12 | 6.606 ms | 6.111 ms | 7.02% [5.29%, 9.67%] | 260 → 250 ms | 96,264 → 96,548 KiB |
| 4 | 10 | 3.931 ms | 3.906 ms | 0.30% [−1.00%, 1.75%] | 320 → 320 ms | 99,426 → 99,560 KiB |

CPU and peak RSS are process medians from GNU time including startup,
reference execution, first query and validation. CPU resolution is 10 ms.
Every process checked 100 output rows against a local native Parquet query.
To reproduce one arm, change the binary and worker count as appropriate.

```sh
SCANDAL_HITS=target/bench-data/clickbench_sql SCANDAL_THREADS=1 VORTEX_SCAN=v1 \
    SCANDAL_READERS=scandal_vortex SCANDAL_QUERIES=H-LIMIT SCANDAL_WARM_ITERS=17 \
    taskset -c 0-7 "$duck" --ignored --exact hosts::qualify --nocapture
```

## Three experiments discarded

Each compared against the first bitmap prototype in four randomized
four-process blocks. Predicate trials covered shared and disjoint inputs
and widths 1, 2, 8 and 64. Allocation counts came from separate Divan runs.

* Deferring capacity sampling until after early exits improved the median
  filtered Flat and Lazy resident case by 2.0%, with individual changes ranging from a
  3.7% loss to a 3.6% gain. The evidence did not justify changing this path.
* Borrowing resident proof keys and keeping small partition cursors inline
  left allocation counts unchanged in the predicate fixture. The fixture
  did not demonstrate a cost for those allocations.
* Keeping two statistic requests and cached hits inline reduced allocations
  from 11,537 to 11,409 at 64 proven predicates. The median proven case
  took 1.2% longer. Reducing allocation counts alone did not pay off.

## Host requalification

All **3,328 timed executions** matched, including 1,024 DuckDB HTTP
queries. The server recorded zero active handlers at every end marker.
The threshold column counts warm cases across all worker counts as in
the [baseline](host-controls.md). The timing columns show **Scandal / native**
warm median milliseconds at four workers. Local and DataFusion delayed
cases used six trials, DuckDB HTTP four.

| Host | Store | Format | Within 1.10× | Selective | Ordered LIMIT | Top-K | Mixed |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| DataFusion | Local | Parquet | 16/16 | 7.50 / 7.28 | 3.81 / 5.16 | 12.46 / 12.68 | 4.00 / 13.10 |
| DataFusion | Local | Vortex | 14/16 | 5.17 / 5.48 | 3.19 / 3.39 | 4.80 / 8.27 | 2.01 / 3.61 |
| DataFusion | 30 ms | Parquet | 16/16 | 146.41 / 321.19 | 67.16 / 257.18 | 46.24 / 107.22 | 65.18 / 139.38 |
| DataFusion | 30 ms | Vortex | 16/16 | 40.09 / 136.21 | 67.28 / 100.19 | 68.20 / 71.44 | 33.98 / 67.55 |
| DuckDB | HTTP control | Parquet | 3/16 | 18.01 / 12.02 | 10.81 / 9.44 | 26.41 / 23.43 | 21.71 / 18.65 |
| DuckDB | HTTP control | Vortex | 3/16 | 13.68 / 7.83 | 11.36 / 4.82 | 31.91 / 17.87 | 10.01 / 3.08 |
| DuckDB | Local | Parquet | 13/16 | 8.58 / 8.83 | 4.63 / 4.75 | 11.88 / 20.61 | 13.71 / 14.48 |
| DuckDB | Local | Vortex | 5/16 | 6.91 / 6.41 | 4.23 / 2.90 | 20.00 / 16.95 | 3.78 / 2.40 |
| DuckDB | 30 ms | Parquet | 4/16 | 230.00 / 106.62 | 162.16 / 102.12 | 176.74 / 174.86 | 154.30 / 107.85 |
| DuckDB | 30 ms | Vortex | 3/16 | 171.69 / 163.50 | 163.04 / 96.71 | 214.24 / 109.48 | 162.25 / 33.35 |

Results are sensitive to the host. With 30 ms of delay, DuckDB's
four-worker Vortex mixed aggregate requested 14 GETs and a HEAD, about
3.24 MB, compared with two native GETs totaling 1.12 MB. Scandal reached
11 simultaneous requests versus two, yet took nearly five times as long.
The separate aggregate plan diagnostic makes pushdown eligibility a
strong candidate for investigation. Metadata reuse and transport may also
contribute. For Parquet selection, DuckDB requested about 6.50 MB against
4.26 MB. Trace binding and payload requests separately before deciding
whether to change read policy.

DataFusion's delayed Parquet selection had a similar byte count on both
paths (3.70 MB versus 3.65 MB). Scandal had a median peak of 28 simultaneous
requests versus four native, and finished in less than half the time.

## CPU and idle intervals

Separate diagnostic runs attached Linux perf after the first warm result
with `cpu-clock:u` at 999 Hz, frame pointers and context switch records.
The processes ran unprivileged. No lost records appeared in the decoded
traces. Sample counts differ from wall milliseconds because the event
covers user CPU, attachment starts asynchronously and threads can sleep.
These are inclusive stack shares, including the benchmark's result
checks. They should not be added together.

* Across 430 DuckDB ordered LIMIT iterations per arm, the touched-zone
  frame fell from 159 of 2,440 samples (6.5%) to 3 of 2,210 (0.14%).
  The busiest thread used 2.90 CPU seconds in 2.91 elapsed before and
  2.68 in 2.69 after. Neither had an observed off-CPU interval over
  20 ms. Many other threads had long intervals, so counting all idle
  threads would misdiagnose the bottleneck.
* In the baseline DataFusion selective Vortex run at one worker, proof
  application appeared in 523 of 2,925 samples, Arrow batch conversion
  in 293 and parity verification in 186. The busiest thread used 3.62 CPU
  seconds over 3.62 elapsed and spent under 1 ms runnable off CPU. Compare
  proof evaluation and conversion on identical predecoded input next.
* In the four-worker delayed Parquet selective run, the benchmark used
  about 465 ms of observed thread CPU over 2.08 s, with 90 ms of summed
  run queue delay. The 95th percentile of 667 paired Tokio worker switch
  intervals off CPU was 31.5 ms. Median peak request concurrency was 28.
  This is consistent with waiting for the simulated storage. The trace
  lacks a synchronized ready-work queue, so it cannot establish whether
  more independent reads could have been issued during those gaps.

## Regression checks

The broad sweep ran the two builds at different times. Cross-build
median ratios are useful for screening, but noisy. Follow-ups used
randomized four-process blocks, with the same bootstrap method as above.
Positive values mean less time. These exploratory intervals do not
adjust for selecting cases after inspecting the sweep.

| Host, format and query | Workers | Blocks | Warm repetitions | Warm reduction and interval |
| --- | ---: | ---: | ---: | ---: |
| DuckDB Vortex Top-K | 8 | 8 | 11 | 0.48% [−0.57%, 17.94%] |
| DuckDB Vortex ordered LIMIT | 2 | 8 | 17 | 0.36% [−2.53%, 2.91%] |
| DuckDB Vortex selective | 1 | 8 | 9 | −2.15% [−3.29%, 3.15%] |
| DataFusion Parquet selective | 1 | 8 | 6 | 0.06% [−1.74%, 1.72%] |
| DataFusion Vortex selective | 1 | 8 | 7 | −2.87% [−6.26%, −0.47%] |
| DataFusion Vortex selective | 4 | 8 | 7 | −1.55% [−4.17%, 1.67%] |
| DataFusion Vortex mixed | 4 | 10 | 9 | 5.22% [2.62%, 7.84%] |
| DataFusion Parquet selective, 30 ms | 4 | 6 | 3 | 5.07% [−11.27%, 15.01%] |

The largest apparent warm losses in the sweep, DuckDB Top-K and delayed
Parquet selection, did not reproduce consistently. A small one-worker
DataFusion Vortex selective slowdown remains. The four-worker mixed
aggregate also had a **22% fresh-session slowdown** in this targeted
run with native Parquet first, despite faster warm queries. Across 20
processes per arm, median completion rose from 3.12 to 3.92 ms and
planning alone rose from 1.04 to 1.27 ms. This unfiltered query is
a control for unrelated changes. The paired measurements do not
isolate how much of that difference comes from binary layout, setup
or actual execution. Treat these as costs of the measured build.

A separate reader-order check ran 16 four-process blocks **per order**,
alternating the order between blocks and using two warm repetitions.
With native Parquet first, Scandal's median paired fresh-session cost
rose 15.6% (arm medians 3.32 → 3.79 ms). With Scandal first it rose 7.2%
(5.45 → 5.74 ms). Scandal planning rose 12.4% and 8.7% respectively.
Even the native Parquet control showed a planning increase of 5.1% and
7.5%. Warm Scandal completion changed by −3.2% and +3.9%, with both
intervals crossing zero. Reader order changes the magnitude and does
not explain away the cold regression. Before generalizing the result,
repeat with multiple independently linked builds and isolate planning
from a prepared scan.

The measurements precede a follow-up correction to DuckDB's test-only
inline read counter. That correction preserves the choice of reads,
calling threads and completion handling.
