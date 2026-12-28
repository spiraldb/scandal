# Iceberg range ownership

DataFusion, eight workers on CPUs 8–15. The local audit pairs successful
pread64 and preadv2 byte intervals by pathname and intersects them with
Parquet chunk and footer offsets. Each file has one row group and neither
page index. Decimal MB below exclude Iceberg JSON, manifest list and manifest.

At SF1 T14 requests 39 ranges in both readers. Scandal reads 55,324,025
bytes (54,467,567 in lineitem), df 59,911,555. On the 10M-row C20 each
reader requests 160 ranges, 145,890,179 vs 182,590,419 bytes. No repeated
interval in either scan. The difference is exactly the first suffix
[EOF−524288, EOF−65535) in each file, inside the last comment columns
or URLHash and RefererHash. Both take the same whole compressed chunks,
including dictionary pages. A poller taking work for the wrong handle
returns the flight without a syscall. Counting those issues as transfers
can turn C20's 160 reads into 2,180 and 146 MB into 683 MB. The poller
checks its handle against the chosen input before issuing the flight.

On 100M rows the C22 filter on Title and URL can bridge the projected
UserID. Its first use for distinct counting follows the filter. One trace
shows 4,568,550 duplicate bytes across 19 UserID ranges. C20 and C21
show none. A subscriber inside a joined flight rides it. Before releasing
the buffer, the decoder lends covered slices to installed page inputs.
On indexed Parquet the page proof and layout share the offset index
(seed 711 otherwise requests the same 171 bytes twice).

## Local files

One syscall trace per arm. CPU and wall are separate medians in ms,
alternating fresh processes with matching answers on a shared machine.
TPC-H SF10 and ClickBench 100M. Eight pairs for C20–21, four otherwise.

| Query | Physical MB base / fixed / df | Repeated MB base / fixed / df | CPU base / fixed | Wall base / fixed |
|---|---:|---:|---:|---:|
| T14 | 639 / 627 / 663 | 0 / 0 / 0 | 3086 / 3038 | 1103 / 1091 |
| C20 | 1480 / 1480 / 2141 | 0 / 0 / 294 | 10898 / 10831 | 3479 / 3837 |
| C21 | 1708 / 1709 / 2368 | 0 / 0 / 292 | 11522 / 11855 | 3876 / 4122 |
| C22 | 2547 / 2435 / 3026 | 4.57 / 0 / 292 | 13795 / 13755 | 4783 / 4853 |

df repeats 560 half-MiB tails on C20. T14 bridges l_suppkey,
l_linenumber and l_quantity between l_partkey and l_extendedprice.
The other differences vary with admission and filter timing, including
URL chunks read ahead of Title exclusions on C22. Only the repeated
bytes are attributable to lost ownership. C20 and C21 take 9.5% and
4.3% longer by median paired wall ratio, CPU −0.1% and +2.8%. Three
further C20 comparisons with metrics give +2.7% wall and confirm
the same 800 pages and 100M tests. No CPU win established.
Plain Parquet and Vortex T6, T14 and C21 match answers. Median paired
CPU ratios are 0.85–1.00, wall 0.73–0.99 (two pairs, four for C21).

## Simulated object store

30 ms, 100 MiB/s per stream. The object-store prior is 30 ms at 1 GB/s.
Span::first shares one wait across file opens. SF1 T3 reads the whole
customer file, the smaller orders file and the last lineitem file on open.
This is real transfer, with no repeat. Four alternating pairs against a
trailer-only control give median GETs and wall ms including planning.

| SF1 | GETs | Trailer only | ms | Trailer only |
|---|---:|---:|---:|---:|
| T3 | 48 | 56 | 783 | 832 |
| T4 | 35 | 40 | 573 | 583 |
| T14 | 40 | 46 | 422 | 454 |

SF10, two alternating rounds with the same answers, medians. GETs include
Iceberg metadata. df also makes 103/99/87 HEADs respectively.

| Query | GETs base / fixed / df | MB base / fixed / df | Wall ms base / fixed / df |
|---|---:|---:|---:|
| T3 | 406 / 406 / 397 | 574 / 574 / 620 | 2630 / 2719 / 4533 |
| T4 | 303 / 303 / 306 | 343 / 343 / 387 | 1632 / 1619 / 3105 |
| T14 | 326 / 315 / 336 | 673 / 698 / 664 | 1950 / 1958 / 3081 |

On SF10 T3 and T4 the difference in Parquet bytes is entirely the file
tails. In eight separate T14 pairs against a control joining only touching
intervals, joining gaps saves 24 GETs (342 to 318) for 63 MB (629 to
692). Median wall rises from 1836 to 1928 ms. Locally four pairs give
1564 to 1419 ms and 3053 to 3073 CPU ms.

The ordinary gap price credits a full setup, capped by mean read size,
and also accounts for the measured handoff. At depth the requests can
overlap. Capping the setup credit by the scattered-read price gives
680 vs 694 MB, 324 vs 318 GETs and 2357 vs 2332 ms in six further
remote pairs. Neither control demonstrates a general improvement.
