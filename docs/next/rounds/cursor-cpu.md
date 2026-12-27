# Cursor CPU at eight workers

97de0dc2, DataFusion compare, arms/run.py SQL and tie breaks, both engines
in one Ohm 1.100.0-18 executable (defaults off, release, 16 units, no LTO).
First / cursor throughout. No wall comparisons.

Perf denied recording. Callgrind on hits_0 used --scan-only to avoid
rustix's vDSO clock failure. P-C20 took 452 / 441M instructions. Both
made 18 decode_parsed_page calls (196M), nine LIKE calls (13M) and
307,343 next_view calls. P-C22 took 546 / 507M, 47 / 51 page parses,
14 LIKE and five grouped calls each. V-C20 took 93 / 84M with 21
substring scans each. No repeated dictionary search showed up here.

Full input, separate probes. A temporary codec trace counted returned
values including codes and Vortex dictionary leaves. Allocation requests
include calloc, realloc and aligned allocations. Kernel CPU and faults
are process totals from the allocation run.

| SQL | Codec values M | Allocations k | Requested GB | Minor faults k | Kernel s |
|---|---|---|---|---|---|
| P20 | 100 / 100 | 445 / 367 | 6.09 / 6.06 | 281 / 606 | 1.73 / 2.65 |
| P21 | 113.17 / 114.11 | 677 / 547 | 7.83 / 7.20 | 392 / 537 | 2.05 / 2.72 |
| P22 | 113.25 / 114.14 | 1048 / 795 | 7.29 / 7.50 | 269 / 453 | 2.11 / 2.87 |
| P27 | 199.93 / 199.93 | 724 / 657 | 8.49 / 9.27 | 247 / 518 | 1.54 / 2.56 |
| V20 | 126.02 / 127.61 | 843 / 786 | 4.38 / 4.38 | 20 / 61 | 0.96 / 1.38 |

P21 returned 927 vs first's 786 partials, but cursor grouping took
32 ms in the trace. P22 grouped in 46 ms. Cursor decoded 31,009 Title
values in that run. Predicate order varies. P27 handed over 7,710 vs
7,709 partials and bridged 138 MB of additional input in the allocation run.

## Changes

The DataFusion desk again gives Readers the local disk estimate
(reverses 549e47a8). Same bank slots. In a separate /proc sample the
pool grew to 5–6 threads instead of 32. On V20 voluntary context
switches fell from 11,456 to 5,744 and system CPU from 1.38 to 1.01 s.
P22 reader faults fell from 117k to 77k. This also affects the core
host and may cost read overlap on V-sparse, which was not replayed.

When all fields agree, use their page ends. Repeating the first page's
length across unequal row groups split P27 into 2,677 slices and 1,256
concatenations. The new trace had 579 slices, no concatenations and
7,709 partials. P21 decoded 13.17M URL codes vs 14.11M in the base
trace, with 949 partials (up 22). P22 exported 6,876. Unequal column
layouts retain the old grid. No admission change survived. Counting
all queued tasks delayed a required refill, and limiting outstanding
stretches could leave workers idle.

## Final comparison

Three alternating rounds at eight in one quiet.sh session, medians,
untraced, log /mnt/nvme/sn/bench/cursor-cpu/q3.out. CPU is process ms.

| SQL | CPU | Cursor / first | Reads | MB |
|---|---|---|---|---|
| P20 | 10490 / 10338 | 0.986 | 1161 / 1161 | 2074 / 2074 |
| P21 | 11929 / 11673 | 0.979 | 2061 / 2061 | 2413 / 2413 |
| P22 | 15051 / 14918 | 0.991 | 3131 / 3142 | 3157 / 3166 |
| P27 | 10860 / 10820 | 0.996 | 2061 / 1839 | 2092 / 2187 |
| V20 | 2539 / 2267 | 0.893 | 2350 / 2542 | 1828 / 1830 |

All Parquet differences are within noise. V20 used 192 more reads.
All 30 answer fingerprints agreed per query, final pairs byte-identical.
No fallback. Passed 22 lattice cursor and four native core cursor tests,
both cursor generators and scandal generated_execution at 2,000 cases
each. No Loom or wider benchmark suite.
