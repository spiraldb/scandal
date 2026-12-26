# Where the parallel scan spends CPU

**The hosts differ.** In 6ee5f25b the present worker receives and discards
each batch. Joined wakes a separate drain thread (the caller), clones the
array and drops both references there. Both have two dedicated LocalQueue
readers with the same reuse bins. Only joined splits packets and also
invites idle scan workers to read, with empty bins on every attempt.

## Before changes

SF30 lineitem Parquet 50%, LIKE and all 100 ClickBench Parquet files 1%.
P is present and J joined. Same Ohm 1.100.0-18 lattice binaries as the
[single worker study](single.md), release, LTO off, 16 units. The separate
join-counts build checked ordered values at every width (89,987,369,
51,428,430 and 1,005,457 rows, 734, 2,930 and 1,800 codec calls each).
Each timing session used quiet.sh on node 1 with timeout 108, raised glibc
mmap/trim thresholds 10^9/10^10. Compare engines within each width.

CPU ms. Replay is the median of three cpu mode thread clock pairs after
warmup with resident bytes and zero engine clocks. Hits sums 100 individual
file replays by round. The threaded harness uses a single directory scan.
Process CPU is CLOCK_PROCESS_CPUTIME_ID. Remaining times are user/system
from getrusage(RUSAGE_THREAD) on each thread between consecutive stdout
results, including the boundary probe. The four reader threads include the
two inactive ones. There are no other threads (other 0/0). V/I are voluntary
and involuntary switches. The observer sends one signal per thread after
each scan, so switches include re-parks. First printed scan omitted for a
clean delta. Means over the next two pairs, rounded independently.

| Query | W | | Replay | Process | Scan U/S | Readers U/S | Host U/S | Faults (minor) | V/I |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| half | 1 | P | 306.9 | 281.2 | 257.7/3.0 | 7.4/13.0 | 0.2/0.2 | 50 | 726/1 |
| half | 1 | J | 328.0 | 383.9 | 321.7/15.1 | 9.2/22.8 | 9.2/6.3 | 9 | 2750/0 |
| half | 2 | P | 306.9 | 307.6 | 282.9/4.5 | 8.7/11.4 | 0.1/0.2 | 91 | 918/2 |
| half | 2 | J | 328.0 | 396.9 | 334.3/24.8 | 11.3/12.5 | 12.7/1.7 | 98 | 2795/1 |
| half | 4 | P | 306.9 | 322.5 | 297.4/6.0 | 5.4/13.6 | 0.2/0.2 | 84 | 954/1 |
| half | 4 | J | 328.0 | 435.0 | 377.3/22.2 | 4.9/17.1 | 9.5/4.4 | 130 | 2962/2 |
| half | 8 | P | 306.9 | 348.2 | 324.5/5.5 | 6.0/12.2 | 0.2/0.4 | 71 | 1094/0 |
| half | 8 | J | 328.0 | 470.6 | 419.5/19.5 | 7.0/13.0 | 8.0/4.3 | 150 | 3821/1 |
| like | 1 | P | 1807.2 | 1805.0 | 1649.6/25.5 | 46.9/82.9 | 0.3/0.2 | 28 | 6063/7 |
| like | 1 | J | 1677.5 | 1942.0 | 1670.3/83.1 | 53.7/88.8 | 31.2/15.4 | 63 | 8150/8 |
| like | 2 | P | 1807.2 | 1864.2 | 1705.9/29.0 | 38.7/90.6 | 0.2/0.2 | 22 | 5905/10 |
| like | 2 | J | 1677.5 | 2043.9 | 1819.5/69.7 | 44.0/76.0 | 25.3/9.8 | 94 | 8166/12 |
| like | 4 | P | 1807.2 | 1863.8 | 1721.1/34.1 | 31.2/77.5 | 0.3/0.2 | 156 | 5906/6 |
| like | 4 | J | 1677.5 | 2211.5 | 1981.6/92.6 | 35.3/69.4 | 20.7/12.3 | 126 | 10040/20 |
| like | 8 | P | 1807.2 | 2255.6 | 2086.8/53.0 | 35.8/80.1 | 0.3/0.3 | 211 | 5188/60 |
| like | 8 | J | 1677.5 | 2230.8 | 1972.0/129.8 | 31.5/67.2 | 21.0/10.0 | 64 | 13526/7 |
| one | 1 | P | 1157.3 | 1388.9 | 1064.3/11.5 | 62.2/250.9 | 0.3/0.2 | 0 | 3063/6 |
| one | 1 | J | 1105.8 | 1437.3 | 1070.4/26.6 | 82.1/242.9 | 10.2/5.5 | 0 | 4444/4 |
| one | 2 | P | 1157.3 | 1445.7 | 1115.8/10.5 | 81.9/237.5 | 0.1/0.3 | 253 | 2384/6 |
| one | 2 | J | 1105.8 | 1516.2 | 1112.4/33.1 | 154.5/204.4 | 7.2/5.1 | 855 | 2326/6 |
| one | 4 | P | 1157.3 | 1505.1 | 1168.0/6.9 | 99.1/231.0 | 0.3/0.2 | 96 | 930/4 |
| one | 4 | J | 1105.8 | 1596.0 | 1199.2/67.4 | 123.4/194.5 | 9.6/2.2 | 8663 | 2176/8 |
| one | 8 | P | 1157.3 | 1631.0 | 1299.7/8.8 | 89.7/232.9 | 0.3/0.4 | 522 | 472/2 |
| one | 8 | J | 1105.8 | 1875.3 | 1408.3/94.0 | 157.1/204.5 | 8.7/3.3 | 10522 | 3935/2 |

Monotonic calls through libc (including vDSO) from the same intervals.
Remaining columns are syscall counts in a **separate** strace -f run,
first J/P pair between the two process clock calls. Thread CPU clocks
use the syscall path. Tracing stretches critical sections, particularly
affecting yield and futex counts. Do not apply their traced rates to CPU.

| Query | W | | Mono | Thread CPU | Futex | Yield | pread64 | mmap | munmap | madvise | Other |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| half | 1 | P | 4790 | 0 | 487 | 829 | 735 | 0 | 0 | 0 | 18 |
| half | 1 | J | 10990 | 16144 | 3233 | 1286 | 737 | 3 | 1 | 0 | 52 |
| half | 2 | P | 4916 | 0 | 1213 | 925 | 736 | 0 | 0 | 0 | 24 |
| half | 2 | J | 9382 | 16144 | 3232 | 495 | 737 | 4 | 1 | 0 | 145 |
| half | 4 | P | 5098 | 0 | 1555 | 1099 | 736 | 0 | 0 | 0 | 38 |
| half | 4 | J | 8200 | 16146 | 3597 | 465 | 734 | 3 | 0 | 0 | 162 |
| half | 8 | P | 5530 | 0 | 1731 | 1199 | 736 | 0 | 0 | 0 | 82 |
| half | 8 | J | 7464 | 16144 | 3854 | 501 | 737 | 5 | 0 | 0 | 357 |
| like | 1 | P | 21132 | 0 | 9406 | 14300 | 3126 | 0 | 0 | 0 | 17 |
| like | 1 | J | 32763 | 67698 | 13766 | 11864 | 3024 | 3 | 0 | 0 | 107 |
| like | 2 | P | 20942 | 0 | 11551 | 12429 | 3126 | 0 | 0 | 0 | 20 |
| like | 2 | J | 26073 | 67752 | 13724 | 8261 | 3067 | 3 | 1 | 0 | 251 |
| like | 4 | P | 20974 | 0 | 12186 | 9280 | 3129 | 0 | 0 | 0 | 30 |
| like | 4 | J | 23360 | 67764 | 15167 | 4951 | 3066 | 3 | 1 | 0 | 345 |
| like | 8 | P | 21088 | 0 | 10659 | 5818 | 3131 | 0 | 0 | 0 | 63 |
| like | 8 | J | 20978 | 67776 | 13672 | 2651 | 3059 | 3 | 0 | 0 | 545 |
| one | 1 | P | 12114 | 0 | 5225 | 8257 | 1800 | 0 | 0 | 0 | 18 |
| one | 1 | J | 19614 | 14472 | 7397 | 6329 | 1800 | 3 | 0 | 0 | 70 |
| one | 2 | P | 11932 | 0 | 3460 | 4492 | 1800 | 0 | 0 | 0 | 18 |
| one | 2 | J | 15256 | 14472 | 4774 | 3039 | 1800 | 3 | 1 | 0 | 332 |
| one | 4 | P | 11477 | 0 | 1457 | 1510 | 1800 | 0 | 0 | 0 | 26 |
| one | 4 | J | 12430 | 14474 | 4994 | 1297 | 1800 | 5 | 2 | 0 | 1021 |
| one | 8 | P | 11980 | 0 | 3319 | 918 | 1800 | 0 | 0 | 0 | 28 |
| one | 8 | J | 10361 | 14472 | 5355 | 539 | 1800 | 5 | 3 | 0 | 1034 |

Fewer replay instructions predicted lower CPU. The prefix used for Ir
and full file differ, and even resident replay takes 7% more CPU on half.
A threaded scan also uses a different driver. At one worker half is
already +37% and LIKE has gone from −7% to +8%. At eight, half is +35%,
95 of the extra 122 ms in scan user space. LIKE at eight did **not**
reproduce the earlier loss in these pairs. Hits 1% goes from +3% at one
to +15% at eight with 10,000 extra faults. Isolate driver work on
lineitem and read ownership on hits separately.

I predict taking output on workers and eliminating per-recipe thread
clock syscalls will help lineitem most. I expect the fault count on hits
to fall with fewer fresh buffers. I expect little from disabling planner
diagnostics, or from changing trim on warmed lineitem with so few faults.
