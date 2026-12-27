# Pruning

The cursor prices the remaining exact tests and deletes in ns per
stretch, ordered by rejection per cost. A fallible test follows its
guards, whose price includes what they unlock. Offers compete against
the undiscounted exact continuation. A miss leaves rejection
(e − rejected share) / (1 − decided share), clipped to [0,1].
Correlated tests learn on the rows they see.

Each stream spreads one exposed wait across remaining visits in traversal
order. Maps share cost over visits still covered. Overlap buys the first
page even on a hit. Shared slots pay once. Later direct inputs are
estimated from the first installed page. Offset indexes use the same
link price on bytes they can avoid.

## Review checks

* At 30 ms and 1 GB/s over 100 visits, A and B cost 1.3 and 10.3 ms per
  visit. The 16 KB map costs 0.30016 ms. F is 6.45 ms, serial 5.45666 and
  overlap 5.46511. The review's 20 ms saving also used a whole wait for B.
* The shared-column case is 10.1 → 5.151 ms. An accepted map still leaves
  the column unpaid. The independent case is 310 → 308 without a tie-break.
* At gain 10 and cost 3, 1% hits lead to 31 retries in 1,000 trials.
  Four such results reverse 500 wins. The estimate starts at ½ and weights
  samples by the share of original rows reaching them. Losing runs replace
  prior observations when their net loss exceeds one expected hit.
* Advice can save the required continuation. Declines earn up to one credit
  per stretch from net potential saving divided by cost, including behind
  the first test. After k failed retries the next needs 2k+1 credits.
  The first profitable retry after losses restarts learning. Consecutive
  wins must accumulate or a threshold above ¾ can never be crossed.
* A real 16 KiB footer in 30.016 ms preserves a positive wait. The merged
  link no longer splits one byte of codes. The moving-bound fixture keeps
  its two independent arrivals beyond the gap the link now combines.
* A pending retry reserves one turn across files. Another 127 attempts
  leave the same history in place without allocating or swapping it.
  Cold starts remain independent.

## Merged comparison

DataFusion on cfdf6253d → 666cb1340 (includes harden at 9252eae4a).
The projection split is unchanged. Ohm release, local and simulated 30 ms
at 100 MiB/s with 3 MiB burst, one and eight workers. Open through
collection, including footers and HEAD time. Reads count local calls or
remote GETs. SQL, logs and per-cell `pairs.csv` live under
`/mnt/nvme/sn/bench/prune/paired`.

SF1 for TPC-H and the original 32 keys, 10M hits for ClickBench.
Ties use SearchPhrase on C21/C22 and WatchID on C23. Eight SF10 lineitem
files provide about 30M rows. The sorted list matches 123 rows on order
key, the unsorted list 516 on part key. First matches 17 rows in file zero
and none elsewhere, with keys inside every file’s range.

Each row sums eight paired medians across both formats, links and worker
counts. Three alternating pairs per cell, five on rechecks. All 120 cells
matched on formatted answers. Elapsed time moved by more than 4% in 67
cells, 57 faster and 10 slower. MissZones uses two scattered part keys,
Dense a range keeping about 90%. MB are decimal.

| Case | Reads | MB | CPU ms | Elapsed ms |
|---|---:|---:|---:|---:|
| Semi | 311 → 294 | 40.99 → 42.11 | 416 → 384 | 1158 → 1095 |
| List | 311 → 296 | 40.99 → 42.10 | 394 → 365 | 981 → 883 |
| Sorted | 490 → 449 | 48.54 → 52.91 | 527 → 507 | 1388 → 1145 |
| First | 307 → 284 | 16.74 → 18.02 | 441 → 429 | 1209 → 946 |
| Unsorted | 6749 → 6905 | 1491 → 1474 | 7947 → 8077 | 10320 → 10061 |
| MissZones | 993 → 1019 | 294 → 296 | 1768 → 1689 | 2458 → 2356 |
| Dense | 904 → 846 | 355 → 355 | 2059 → 1994 | 2781 → 2660 |
| T6 | 1390 → 1351 | 331 → 331 | 1833 → 1763 | 2815 → 2623 |
| T14 | 1076 → 1100 | 460 → 462 | 2357 → 2246 | 3964 → 3900 |
| T19 | 1899 → 2189 | 441 → 442 | 2501 → 2461 | 4994 → 4683 |
| C19 | 319 → 322 | 91.13 → 94.15 | 489 → 449 | 1166 → 1128 |
| C20 | 1350 → 1334 | 1193 → 1194 | 7791 → 7601 | 8634 → 8609 |
| C21 | 1792 → 1784 | 1391 → 1386 | 8431 → 8706 | 9743 → 9792 |
| C22 | 3138 → 3187 | 2510 → 2541 | 15983 → 15738 | 17323 → 16984 |
| C23 | 4105 → 4448 | 2178 → 2160 | 11385 → 11418 | 15322 → 15067 |

Both versions already prune the 32 keys on remote Vortex, 18 GETs for
4.77 MB including the footer. The one-worker literal list went from
210 to 174 ms. On eight sorted files at 30 ms, one worker took 417 → 268
ms on Vortex and 427 → 290 on Parquet. Parquet traded 4.49 → 8.38 MB
for 56 → 32 GETs. With eight workers both formats lost 27–29 ms.

## Trade-offs and remaining losses

* One CPU worker can overlap independent reads. Sending already planned
  inputs together saved a trip. For a dependent wave, only queue coverage
  left after that first trip can hide the wait, and only up to the
  prerequisite’s coverage. Otherwise a page index can appear free.
* Later file descriptions use measured demand. Serial admission of seven
  opens cost 210 ms. The slower of transfer and CPU bounds the refill.
* The eight-worker cold directory still has a dependency after schema
  discovery. The old host opened all objects at bind, even for a prefix.
  With sizes cached and 30 ms GETs, Sorted and First took 161 → 160
  and 123 → 120 ms on Vortex, 173 → 174 and 116 → 115 on Parquet.
* Unsorted Vortex at eight workers still split 202 MB into 386 GETs
  against 284 in five pairs. CPU was 658 → 681 ms. Local was slower
  at 76 → 85 ms. A separate control merging only joined15 and harden
  gave 398 → 363 GETs and local 84 → 86 ms against this branch.
  Local directory reads moved to the blocking pool in harden.
* Small local Parquet indexes add calls. T19 at one worker went from
  445 to 611 reads for 64.53 → 64.51 MB and 365 → 377 ms in five pairs.
  Local Vortex T19 went from 93.5 to 97.9 ms, just outside 4%.
* Parquet C19 at one worker and 30 ms decoded 17 → 31 pages and read
  6.94 → 8.87 MB in 224 → 239 ms. Harden alone also decoded 31.
* Parquet C21 there took 1910 → 2034 ms despite 149.87 → 148.58 MB.
  A counters run showed the change of filter order. URL decoding covered
  1.37 → 3.94M rows and SearchPhrase 10 → 7.02M. Pricing unread inputs
  by the chance of skipping a whole stretch misses some CPU saved by
  thinning one. The CPU loss did not repeat against harden alone.
* Local eight-worker Vortex C22 decoded 462 → 503 pages, 338 → 368 MB
  for 130 → 127 ms. Remote one-worker Vortex C23 fetched fewer bytes
  but split the same ten winners into 493 → 673 GETs. The first scan
  used 303 → 261 reads. Both trades persisted against harden alone.
* Local Vortex C23 took 483 → 512 ms at one worker and 237 → 276 at
  eight. Projecting just the three first-scan columns took 337 → 326
  and 92 → 83 ms. The loss appears with wide hydration. Less overlap is
  consistent with the CPU figures, but the cause remains open.
