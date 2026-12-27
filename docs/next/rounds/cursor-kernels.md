# Cursor after merging resident proofs and shared page ends

Merged all of 1ceb96d0 into the split driver. Took d4913fe4 with its
regression for shared irregular page ends. Left out 2674163d and made
no change to the reader pool. A rejected file uses the existing empty
stretch. A page supplied by the footer needs neither spans nor a second
maker. The test on reversed waves still covers empty files with a filter.

## DataFusion ClickBench

Milliseconds at eight, three rotated rounds in each quiet.sh session,
one compare binary for every arm. Ohm 1.100.0-18 release, 16 units,
LTO off. Same SQL, tie breaks and hashes as benchmarks/arms. P uses the
host's Parquet reader, V uses its two Vortex readers. The denominator
is the fastest other reader. All 135 samples agreed, no fallback.
These are the requested post-merge measurements, before tuning.
Logs in bench/cursor-sql/g1 through g5.

| SQL at 8 | First | DF or V1 | V2 | Cursor | × best other | CPU ms¹ | Reads¹ | MB¹ | Rows handed over¹ |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| P-C2 | 180.4 | 175.0 | — | 169.5 | 0.969 | 1226 | 1845 | 92.4 | 8 |
| P-C20 | 1335.3 | 1782.0 | — | 1276.6 | 0.956 | 10547 | 1161 | 2073.5 | 8 |
| P-C21 | 1385.4 | 1857.2 | — | 1542.9 | **1.114** | 12388 | 2061 | 2412.6 | 949 |
| P-C22 | 1742.9 | 2420.1 | — | 2037.1 | **1.169** | 16623 | 3137 | 3162.6 | 6876 |
| P-C23 | 603.1 | 633.9 | — | 588.3 | 0.976 | 1906 | 642 | 434.4 | 160 |
| P-C24 | 136.2 | 152.0 | — | 133.1 | 0.977 | 842 | 457 | 130.0 | 27671 |
| P-C27 | 1307.6 | 1743.4 | — | 1373.3 | 1.050 | 10922 | 1371 | 2188.8 | 7709 |
| V-C2 | 104.0 | 106.9 | 131.8 | 82.8 | 0.796 | 539 | 474 | 67.5 | 8 |
| V-C20 | 279.0 | 343.9 | 765.8 | 280.3 | 1.005 | 2548 | 2374 | 1830.0 | 8 |
| V-C21 | 399.4 | 901.0 | 899.1 | 414.8 | 1.038 | 3454 | 2075 | 2080.0 | 878 |
| V-C22 | 405.3 | 1051.2 | 992.7 | 397.1 | 0.980 | 3515 | 2971 | 2281.1 | 6917 |
| V-C24 | 99.8 | 135.5 | 142.7 | 94.5 | 0.947 | 514 | 355 | 82.8 | 160629 |
| V-C27 | 434.5 | 928.6 | 942.1 | 527.5 | **1.214** | 4383 | 2232 | 1830.1 | 9419 |

¹ Cursor. Geometric mean against the fastest other reader 1.009×.

### Reader cost on the three misses

A separate diagnostic around blocking pread and pread64 sampled
RUSAGE_THREAD and CLOCK_THREAD_CPUTIME_ID and recorded process usage at
exit. Three alternating pairs per query at eight, quiet.sh. Median first /
cursor. The reader columns cover the system call, including destination
faults, on whichever thread made it. They exclude NOWAIT on pollers,
allocations outside the call and scheduling. The last column subtracts
the measured read CPU from each process CPU sample before taking the
median. This compares work. It cannot predict elapsed time with another
reader pool.

| Query | Read kernel ms | Read minor faults | Process kernel ms | Process minor faults | CPU outside reads ms | Ratio |
|---|---:|---:|---:|---:|---:|---:|
| P-C21 | 975 / 1036 | 80493 / 84696 | 1689 / 1522 | 384082 / 309321 | 10897 / 11055 | 1.015 |
| P-C22 | 1173 / 1266 | 63265 / 65769 | 1531 / 1869 | 212956 / 312797 | 14103 / 15227 | 1.080 |
| V-C27 | 959 / 794 | 119083 / 43789 | 1191 / 954 | 190334 / 63910 | 3045 / 3653 | 1.200 |

Only V-C27 remains over 1.10 by this CPU comparison. Cursor had fewer
reader faults and less kernel CPU there. It exported 9,419 rows vs
7,164 and made 2,232 reads vs 1,633 on almost identical bytes in the
timed samples. The P-C21 and P-C22 measurements leave no basis for
charging their entire elapsed loss to the reads either.

### Setting aside reader threads

A second diagnostic includes work between reads. The cursor pool
outlives the query, so counting only threads whose destructors ran
misses readers. Instead, on each pread completion I sampled cumulative
thread CPU, kernel time and minor faults. Each non-main thread that
did a blocking read counts once through its last such call. This
includes any other work on that thread before then and excludes its
final callback and teardown. All blocking reads were on these threads.
Three fresh alternating pairs, same post-merge binary, first / cursor.
Subtract total reader CPU from measured query CPU per sample.

| Query | Threads | Reader kernel ms | Reader minor faults | Reader CPU ms | CPU left ms | Ratio |
|---|---:|---:|---:|---:|---:|---:|
| P-C21 | 12 / 17 | 1000 / 1066 | 78218 / 81795 | 1033 / 1109 | 10172 / 11078 | 1.089 |
| P-C22 | 17 / 17 | 1246 / 1315 | 70551 / 67126 | 1309 / 1375 | 13353 / 14727 | 1.103 |
| V-C27 | 21 / 17 | 989 / 844 | 128128 / 46742 | 1049 / 892 | 2987 / 3474 | 1.163 |

V-C27 is the clear remaining miss by both measures. P-C22 is on the
line, just over it here and below it in the call-only measurement.
It had 302,501 vs 208,444 process minor faults despite fewer reader
faults. P-C21 falls below 1.10 in both diagnostics. No elapsed time
comparison between sessions or claim about a replacement pool.

## V-T18

Callgrind 3.22 on the grouped lineitem scan at one partition. Collected
inside eval_grouped_partials, dumping after each eval_group_by_chunk_inner
return. The first 65,536-row batch in each engine took the integer runs
path. Inclusive instructions, so the inner rows are already in the outer.

| Function | First | Cursor before | Cursor after |
|---|---:|---:|---:|
| Group batch | 3,129,712 | 4,932,369 | 3,128,968 |
| stream::integer | 2,333,166 | 4,137,349 | 2,333,904 |
| ordered_sum | 1,680,781 | 3,488,777 | 1,684,085 |
| Column::load | 5,991 | 2,060,363 | 9,285 |
| assemble_decimal | 2,539 | 1,650,214 | 2,539 |
| All 91 group calls | 261,671,829 | 428,478,886 | 262,915,002 |
| Whole scan-only process | 576,048,917 | 739,272,442 | 574,246,876 |

Both engines already used the same kernel. First selects codes before
building the dictionary. Cursor wrapped the dictionary in a slice, so
the kernel saw ordinary values and widened a decimal per row. Slicing
and filtering the codes instead leaves the shared entries visible.
The new test checks that both kinds of row piece retain the original
dictionary and produce the right values. No kernel or reader change.

At eight in three pairs under quiet.sh (gd18-pre and gd18-dict),
grouping went from 92.7 to 62.1 worker-ms. Both had 91 calls and
1,500,076 partial rows. Elapsed was 15.0 to 12.7 ms against first at
13.5 in the revised arm's runs.

## V-T8

The hint at 3,000,607 rows installs three range tests and three hash
lookups. Earlier traces show why the order matters. The first range
test often passes over 130,900 of 131,072, then the lookup passes
about 950. Keeping a seat's new prices until reduction hides that
information during the payload read.

The last key completion now releases the deferred payload directly.
The count still protects installation when a neighbouring stretch
finishes a key first. A completed late pass publishes its samples to
the same book. Removed the extra queue trip in the usual case. I also
tried removing the general page completion trip and inlining single
reductions. The one-worker dense-prefix test showed that the next
funded read came too late. Dropped that experiment and kept the test.

Three alternating pairs under quiet.sh, gdlate-dict and gdlate-late.
Work on the hint varies with the delivery race. The counts below are
medians of the separate checked scans in those same processes.

| V-T8 at 8 | Before | After | First in after runs |
|---|---:|---:|---:|
| Settled rows removed | 784,658 | 523,091 | — |
| Late test rows | 1,588,784 | 1,062,456 | — |
| Late worker-ms | 19.71 | 14.48 | — |
| Wake worker-ms | 15.3 | 8.4 | 3.3 |
| Peer worker-ms | 5.6 | 3.6 | 13.2 |
| CPU ms | 193.6 | 181.6 | 199.3 |
| Elapsed ms | 27.5 | 24.9 | 25.9 |

Late worker-ms ranged from 10.89 to 27.31 after the change. The
remaining wake cost is visible even where the median elapsed time
matches first. The previous round's 2.65 million and 30.7 worker-ms
were not a stable baseline.

## P-C24

The earlier 56,100 vs 18,069 run has no bound log. This round's timed
samples handed over 25,110–51,879 vs 8,865–28,286. I instrumented
three separate pairs at eight to catch the race. All six hashes match
the SQL table. Logging can change delivery order. Use these for counts.

| Pair | First rows | Cursor rows | Without a bound, first / cursor | Selected with newer bound than plan, first / cursor |
|---|---:|---:|---:|---:|
| 1 | 10,951 | 10,884 | 151 / 5,389 | 10,786 / 5,459 |
| 2 | 15,934 | 43,390 | 151 / 34,345 | 15,757 / 3,657 |
| 3 | 21,759 | 18,319 | 151 / 151 | 19,736 / 12,785 |

In pair 2, both planned the nine stretches of file zero with no bound.
First led with the last 16,960 input rows, returning 151 candidates.
It filtered the next 122,880-row blocks against the resulting July 14
23:22:42 UTC bound. Cursor selected four blocks before it had any
bound. Their starts were 614,400, 122,880, 491,520 and 245,760. They
returned 1,384, 15,049, 2,637 and 15,275 candidates. The first bound
appeared between selection and output on that fourth block. Those
34,345 candidates alone exceed the gap. With a bound cursor returned
9,045 vs 15,783. Pair 3 shows the other outcome when cursor also led
with the tail. The timing and size of the first deliveries matter.
There is no fixed multiplier on candidates.

[Every nonempty handoff](cursor-c24.csv) joins to the
[observed bound values](cursor-c24-bounds.csv) on pair, arm and
version. Each bound is an exclusive upper limit on (EventTime,
SearchPhrase). File and row offsets start at zero, end is exclusive.
Planned samples the version when the batch or stretch is formed.
Selected records the actual compiled predicate inside the filter,
including successive passes separated by a slash. A dash means no
such filter ran. Zero denotes no bound. At_output samples the version
just before passing rows on, without implying it filtered those rows.
File order in the log is the order of those probes, which run concurrently.

All 345 handoffs reconcile with the host counts. Every planned and
selected version resolves. One output-only sample (pair 3, cursor,
version 3) changed during the snapshot. Its value is blank. Pair 1
also caught a repeated selection under version 8 on one block. The
filter can pick up a newer snapshot than the generation saved just
before the call. No trace code or scheduling exception remains.

## Replay at eight workers

Three rotated rounds via the counts build of duel in each quiet.sh
session. V-T8, V-T18, V-T2 and P-top from gdlate-late. The other 15
from gtable. The ratio uses only times in the same session. CPU and
idle components are worker sums. Visits are omitted because the
engines do not instrument the same set of atomic operations and locks.

| Replay at 8 | First | Core | Cursor | × best other | CPU ms¹ | Reads¹ | MB¹ | Handoffs¹ |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| V-T6 | 14.6 | 13.0 | 12.6 | 0.969 | 79.7 | 115 | 34.5 | 8 |
| V-T2 | 5.8 | 5.7 | 4.1 | 0.719 | 16.5 | 20 | 3.1 | 7 |
| P-T6 | 37.7 | 54.3 | 30.8 | 0.817 | 231.6 | 196 | 48.1 | 8 |
| P-T12 | 34.1 | 47.5 | 25.7 | 0.754 | 196.5 | 245 | 39.7 | 49 |
| P-LIKE | 185.8 | 222.5 | 189.2 | 1.018 | 1518.2 | 218 | 287.5 | 8 |
| P-hits | 267.5 | 220.9 | 181.8 | 0.823 | 1462.9 | 152 | 284.8 | 34 |
| P-hits-ord | 270.5 | 221.5 | 178.6 | 0.806 | 1414.2 | 157 | 285.2 | 34 |
| V-hits | 169.9 | 480.5 | 149.5 | 0.880 | 1024.5 | 34 | 227.8 | 32 |
| V-T8 | 25.9 | 242.6 | 24.9 | 0.961 | 181.6 | 211 | 55.4 | 46 |
| V-C2 | 87.6 | 75.0 | 60.7 | 0.809 | 502.2 | 411 | 67.4 | 8 |
| V-T18 | 12.7 | 17.1 | 12.0 | 0.945 | 88.8 | 19 | 14.9 | 91 |
| V-limit | 53.9 | 4794.6 | 15.9 | 0.295 | 74.1 | 106 | 43.7 | 3 |
| P-top | 29.5 | 53.5 | 32.8 | **1.112** | 240.9 | 132 | 52.5 | 24 |
| P-page | 37.5 | 37.3 | 33.6 | 0.901 | 127.5 | 25 | 42.2 | 5 |
| P-group | 133.0 | 167.1 | 108.2 | 0.814 | 110.5 | 5 | 39.4 | 1 |
| P-sparse | 87.3 | 107.2 | 88.1 | 1.009 | 713.3 | 149 | 138.1 | 49 |
| V-sparse | 10.3 | 14.8 | 11.5 | **1.117** | 96.3 | 120 | 97.6 | 46 |
| P-T6-30ms | 1402.4 | 570.5 | 377.6 | 0.662 | 253.9 | 178 | 48.3 | 8 |
| V-T6-30ms | 278.4 | 223.3 | 192.3 | 0.861 | 82.4 | 58 | 34.5 | 8 |

¹ Cursor. Geometric mean 0.830×. Two misses above 1.10.

- P-top spent 12.2 worker-ms waking against 3.4 for first. CPU
  was 240.9 vs 232.8 ms, with 132 vs 133 reads and 3.1 MB less
  data. The median gap is 3.3 ms. These totals explain part of it.
- V-sparse had equal handoff counts and almost identical CPU totals
  (96.3 vs 96.2 ms). Cursor read 97.6 vs 95.4 MB in 120 vs 156
  reads. Wake, read and peer waits were 8.1, 6.3 and 9.5 worker-ms
  vs 3.3, 1.7 and 6.4. The extra waiting is enough to account for
  the 1.2 ms gap. The counters cannot distinguish contention from
  the timing of individual reads.

## Size and verification

Counting core cursor mod, reads and coverage plus lattice cursor
and device without tests, wc -l went from 1,816 to 1,869 with the
reads merge, 1,877 with the common ends, 1,885 with the dictionary
fix and 1,896 with the hint change. Driver unchanged at 276.
No new tuning values or reader cap. Removed redundant refinement
and reads for resident answers, artificial cuts on common page ends,
the opaque dictionary slice and a queue turn on the last key.

All 19 replay answers matched first and core at 1, 8 and 32. The
final uninstrumented compare reproduced all 13 SQL hashes. The SQL
timing table above is from the requested point after integration.
Passed both 2,000-case suites in the 26 lattice cursor tests, four
native and five unbounded Loom cursor tests with log verification,
14 DataFusion end_to_end and nine lifetime tests, both arms harness
tests, the Vortex cursor example check and 60 D101 first/core
comparisons across both formats at one and eight. No full benchmark
matrix, no 1 or 32 worker timing run.
