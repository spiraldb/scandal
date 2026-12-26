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
