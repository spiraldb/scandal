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
