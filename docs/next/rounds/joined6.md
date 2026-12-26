# Joined6 integration

## Parquet SF1 T6 at one partition

Zonecut (1685866e, merged in 4bfd5d27) introduced the regression in
62eb4bab at the line that became `lattice.rs:365` on 76116636.
`f.undecided(self,r.rows.clone()).is_empty()` in `Lattice::advance`
builds masks for the remaining region to decide whether a scalar proof
should precede division. The current row group can be much shorter.
Each switch between that group and the remaining region replaces the
cached guard mask. Sparse matches in the current group then get unioned
with the untouched suffix over and over, even when division is impossible.

The prediction was that checking coverage before dividing costs one lookup.
The lookup reused a mask only when both spans were identical.
The division decision needs just the existence of an unmet required test.

DataFusion owner, one partition, Parquet SF1 lineitem. Each row is a single
`compare --plan --scan-only` run under Callgrind collecting inside `Owner::step`.
Reads and bytes are scan counters. Pieces count `Placed::piece` calls, closes
count regions and opens and decodes count Parquet `Pages` codec calls.
A decode can consume multiple pages. Ir and the inclusive cost of
`Facts::undecided` are in millions. The measured link can change read grouping.

| Revision | Reads | Bytes | Pieces | Closes | Opens | Decodes | Scan Ir | Undecided Ir |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| fused eb137373 | 367 | 48,060,043 | 50 | 49 | 1,176 | 266 | 1,278 | 2 |
| joined6 76116636 | 357 | 48,059,181 | 50 | 49 | 1,176 | 216 | 2,894 | 1,618 |
| joined6 + efff0550 | 357 | 48,059,181 | 50 | 49 | 1,176 | 216 | 1,280 | 2 |
| final code e5910a78 | 202 | 48,058,197 | 50 | 49 | 1,176 | 196 | 1,302 | 2 |

Changing only the division question recovered the fused instruction count.
Both cut paths require visibility and use the same short-circuit test for
a missing predicate on the current span. Division already requires that
span to reach the region end. The two-group test went from four extra
guard checks to zero. All 41 aggregate tests passed.

## Joining neighbouring reads

Merged pqreads (41ecc8ae) in 90ae9ab6, then topk (8763038e) in 9aec5000.
A short first pin can be a header for hundreds of kilobytes of contiguous
data. The issuer prices that private required run together. When each side
exceeds one slot's share of the initial flight, only the gaps spend that
share. A single gap can spend at most the share divided by the number of
slots per worker, rounded up to whole slots. It must also cost less than
another request at the measured rate. The scan still needs spare credit,
an unoccupied gap and the head's reservation.

The same budget covers a chain of aligned columns and a gap between
dictionary and data runs. The separate alignment and slot-memory tests
are gone. A 300,000-byte flight across eight slots permits two 16,000-byte
gaps, even with 100-byte headers, and refuses a third. Both short-link
cases and the tests for split pins and competing readers pass.

### Getting the neighbours to the issuer

With both branches merged the Parquet joins still took 3,819/3,528
reads (DataFusion/DuckDB). In T8 and T9 the lineitem keys in group zero
occupy [4,203580), [203580,725966) and [725966,964882). The trace showed
three separate requests even though the gaps are zero. The issuer
cannot join inputs it learns about on different turns.

Pricing treated a projected advice key as paid because it adds no
bytes. But testing that key first can cost another request. The same
test can still save decode and host work after the projection read.
So the planner defers an unread, already projected row test until
then unless the expected transfer saving beats the request latency.
A resident key remains eligible immediately. The regression test asks
for both adjacent spans together and filters 128 rows to 32.

The final T8 offset traces on both hosts show [4,964882) as one
read. Across 49 lineitem groups each host issued 98 joined reads for
the keys and the two measures, plus 12 index and two footer reads.
In T9 the DuckDB trace joins the measures over the 22,252 bytes of
linenumber, while the DataFusion trace has two runs per group.
T20 shows the same difference for quantity. These are separate
untimed traces. The observed request price varies with the run.

## SF1 on the SQL hosts

Each pair is first engine / new core. The figures are per-query medians
of three alternating pairs after warmup, with both arms in one process
under quiet.sh. Totals sum the medians. Wall and process CPU cover the
whole query. Reads count process read calls, including opens that read
metadata, net of the counter read. Differences under 5% count as equal.

Both binaries used Ohm 1.100.0-18 with experimental defaults and LTO off, 16 codegen
units and glibc mmap/trim thresholds of 10⁹/10¹¹. DataFusion used
`compare --engines new,owner --reps 3`. A temporary copy of DuckDB's
`duckdb_native_suites` ran its alternating repetitions on two connections
using `next_*`, setting `scandal_next_owner=true` only on the second.

The Parquet join subtotal follows [pqreads](pqreads-median.csv) and
excludes T1 and T6. DataFusion went from 3,876 to **3,419** reads and
DuckDB from 3,579 to **3,166**. Against the pqreads new-core counts of
3,406 and 3,128 the differences are +0.4% and +1.2%. Both are ties.
The totals below include all 22 queries.

### Totals at eight workers

All 88 comparisons matched, as did T6 on both hosts at one worker.
Summing the four suites, wall rose 8.0% and CPU rose 8.2% with 21.2%
fewer reads. The Parquet wall losses were 15.1% on DataFusion and
19.6% on DuckDB. Vortex wall tied on DataFusion and fell 6.4% on DuckDB.
DuckDB Parquet accounted for 2,765 ms of added CPU. DataFusion Vortex
saved 822 ms. The T6 mask regression is gone, but T6 still trails the
first engine on Parquet at both worker counts.

The tables flag each loss over 10% on any of the three measures, using
unrounded ratios. The notes describe observations. No single
counter establishes the cause of a timing difference. Active cores are process CPU divided by
wall time. Mean read size is bytes divided by reads. Scan output uses
DataFusion's `encoded_bytes` or DuckDB's `next_bytes`, summed over scans.
MB and kB are decimal. The scan division policy is unchanged.

| Host and format | Wall ms | CPU ms | Reads |
|---|---:|---:|---:|
| DataFusion Parquet | 1,920.2/2,209.4 | 11,375.2/11,505.3 | 4,312/3,686 |
| DuckDB Parquet | 1,582.6/1,892.9 | 8,883.0/11,647.7 | 4,019/3,482 |
| DataFusion Vortex | 1,648.6/1,653.2 | 6,901.3/6,078.9 | 2,985/1,960 |
| DuckDB Vortex | 1,321.2/1,236.8 | 4,634.8/5,181.1 | 2,643/1,872 |
| **All at eight** | 6,472.5/6,992.3 | 31,794.4/34,413.0 | 13,959/11,000 |

### DataFusion Parquet

| Query | Wall ms | CPU ms | Reads | Losses over 10% and observations |
|---|---:|---:|---:|---|
| T1 | 72.8/88.6 | 521.9/505.6 | 145/63 | Wall +21.7% — Active cores 7.17/5.71 |
| T2 | 38.8/39.9 | 131.9/138.6 | 46/44 | — |
| T3 | 80.8/82.2 | 508.1/484.4 | 259/204 | — |
| T4 | 54.4/68.4 | 358.6/385.6 | 181/137 | Wall +25.7% — Scan output 13.6/80.3 MB, Active cores 6.59/5.64 |
| T5 | 84.3/96.9 | 547.9/587.2 | 198/190 | Wall +15.0% — Scan output 69.6/167.1 MB, Active cores 6.50/6.06 |
| T6 | 40.2/56.0 | 281.1/308.3 | 291/204 | Wall +39.3% — Active cores 6.99/5.51 |
| T7 | 87.6/101.9 | 569.1/623.6 | 265/231 | Wall +16.3% — Scan output 63.7/84.5 MB, Active cores 6.49/6.12 |
| T8 | 117.1/129.1 | 737.7/743.7 | 154/154 | Wall +10.2% — Scan output 73.6/195.7 MB, Active cores 6.30/5.76 |
| T9 | 165.9/173.3 | 1,133.6/1,079.1 | 102/162 | Reads +58.8% — Separate keys and quantity across the linenumber gap |
| T10 | 175.3/188.3 | 679.2/669.2 | 238/190 | — |
| T11 | 28.1/29.4 | 97.1/104.0 | 22/22 | — |
| T12 | 57.8/74.5 | 360.8/441.3 | 296/235 | Wall +28.9% · CPU +22.3% — Scan output 12.6/28.4 MB, Active cores 6.24/5.92 |
| T13 | 90.4/82.5 | 508.0/515.5 | 30/30 | — |
| T14 | 60.8/66.2 | 381.9/395.1 | 204/162 | — |
| T15 | 80.2/102.5 | 572.7/582.8 | 398/305 | Wall +27.8% — Active cores 7.14/5.68 |
| T16 | 34.1/36.7 | 126.2/136.1 | 23/20 | — |
| T17 | 164.2/159.9 | 1,147.8/1,090.1 | 207/215 | — |
| T18 | 142.6/231.4 | 840.4/694.5 | 215/237 | Wall +62.2% · Reads +10.2% — Two passes over orderkey and quantity, Scan output 55.9/87.8 MB, Active cores 5.89/3.00 |
| T19 | 65.0/78.8 | 415.7/470.2 | 347/232 | Wall +21.2% · CPU +13.1% — Scan output 46.3/94.1 MB, Active cores 6.40/5.97 |
| T20 | 73.7/87.8 | 423.3/494.2 | 163/172 | Wall +19.0% · CPU +16.8% — Scan output 64.5/79.6 MB |
| T21 | 166.1/178.9 | 914.6/900.6 | 492/453 | — |
| T22 | 40.0/56.3 | 117.6/155.6 | 36/24 | Wall +41.0% · CPU +32.3% — Scan output 7.7/23.0 MB, Active cores 2.94/2.76 |
| **Total** | 1,920.2/2,209.4 | 11,375.2/11,505.3 | 4,312/3,686 | |

### DuckDB Parquet

| Query | Wall ms | CPU ms | Reads | Losses over 10% and observations |
|---|---:|---:|---:|---|
| T1 | 72.3/88.9 | 501.4/583.4 | 141/116 | Wall +23.0% · CPU +16.3% — Active cores 6.94/6.57 |
| T2 | 30.5/41.0 | 106.9/151.8 | 41/40 | Wall +34.2% · CPU +42.0% — Scan output 11.5/33.3 MB |
| T3 | 67.6/84.7 | 386.2/518.3 | 250/201 | Wall +25.3% · CPU +34.2% — Scan output 61.8/123.3 MB |
| T4 | 43.5/56.5 | 252.8/358.2 | 179/134 | Wall +30.0% · CPU +41.7% — Scan output 13.6/80.3 MB |
| T5 | 74.3/80.7 | 436.0/503.6 | 192/186 | CPU +15.5% — Scan output 66.4/160.2 MB |
| T6 | 40.1/56.7 | 270.3/361.6 | 299/200 | Wall +41.5% · CPU +33.8% — Active cores 6.75/6.38 |
| T7 | 76.7/92.4 | 436.6/581.0 | 264/234 | Wall +20.5% · CPU +33.1% — Scan output 59.9/95.8 MB |
| T8 | 83.0/126.7 | 495.5/846.7 | 147/147 | Wall +52.7% · CPU +70.9% — Scan output 65.5/188.0 MB |
| T9 | 158.4/162.9 | 1,009.3/1,159.3 | 95/102 | CPU +14.9% — Scan output 259.5/285.8 MB |
| T10 | 146.1/140.5 | 518.2/658.6 | 233/218 | CPU +27.1% — Scan output 95.1/204.3 MB |
| T11 | 19.1/21.2 | 62.3/78.7 | 9/9 | Wall +10.6% · CPU +26.3% — Scan output 6.4/12.4 MB |
| T12 | 59.2/85.5 | 368.7/609.5 | 320/250 | Wall +44.4% · CPU +65.3% — Scan output 12.6/30.4 MB |
| T13 | 75.1/83.6 | 484.4/564.6 | 28/28 | Wall +11.2% · CPU +16.5% — Scan output 7.7/9.7 MB |
| T14 | 62.2/64.6 | 375.8/431.3 | 193/167 | CPU +14.8% — Active cores 6.05/6.68 on 69.9/69.9 MB input |
| T15 | 44.0/61.9 | 268.9/378.8 | 193/151 | Wall +40.8% · CPU +40.9% — Query CPU 268.9/378.8 ms for 55.6/55.6 MB input |
| T16 | 36.9/41.1 | 129.7/159.3 | 20/20 | Wall +11.3% · CPU +22.9% — Scan output 4.1/13.1 MB |
| T17 | 73.0/121.2 | 474.2/878.1 | 204/212 | Wall +66.2% · CPU +85.2% — Scan output 46.5/131.9 MB |
| T18 | 98.9/120.0 | 588.5/782.2 | 212/215 | Wall +21.3% · CPU +32.9% — Scan output 56.7/97.2 MB |
| T19 | 67.5/85.8 | 420.3/557.8 | 346/266 | Wall +27.0% · CPU +32.7% — Scan output 46.3/94.2 MB |
| T20 | 74.1/72.9 | 411.6/416.6 | 155/126 | — |
| T21 | 116.3/133.5 | 726.4/861.8 | 475/440 | Wall +14.8% · CPU +18.7% — Scan output 64.9/119.2 MB |
| T22 | 63.9/70.9 | 159.1/206.4 | 23/20 | Wall +10.9% · CPU +29.8% — Scan output 17.2/36.6 MB |
| **Total** | 1,582.6/1,892.9 | 8,883.0/11,647.7 | 4,019/3,482 | |

### DataFusion Vortex

| Query | Wall ms | CPU ms | Reads | Losses over 10% and observations |
|---|---:|---:|---:|---|
| T1 | 294.4/73.6 | 309.5/334.2 | 13/83 | Reads +538.5% — Mean read 3,067/480 kB |
| T2 | 30.2/29.9 | 90.1/82.5 | 46/48 | — |
| T3 | 60.0/58.1 | 198.6/175.4 | 167/117 | — |
| T4 | 55.7/51.3 | 298.2/291.4 | 92/83 | — |
| T5 | 82.4/113.9 | 504.7/412.6 | 213/91 | Wall +38.3% — Active cores 6.13/3.62 |
| T6 | 16.4/17.0 | 95.3/68.9 | 111/54 | — |
| T7 | 71.3/73.4 | 376.2/332.5 | 133/147 | Reads +10.5% — Mean read 438/396 kB |
| T8 | 67.7/119.9 | 326.4/236.3 | 256/101 | Wall +77.2% — Scan output 30.7/50.6 MB, Active cores 4.82/1.97 |
| T9 | 123.7/135.4 | 705.8/618.8 | 281/135 | — |
| T10 | 88.4/86.0 | 370.5/313.5 | 203/113 | — |
| T11 | 23.3/28.7 | 74.9/69.3 | 43/38 | Wall +23.4% — Scan output 6.8/8.6 MB, Active cores 3.21/2.41 |
| T12 | 41.6/45.5 | 203.2/197.8 | 78/81 | — |
| T13 | 61.1/56.1 | 333.7/325.6 | 34/41 | Reads +20.6% — Mean read 816/677 kB |
| T14 | 23.1/25.9 | 116.4/97.2 | 160/119 | Wall +12.1% — Active cores 5.04/3.75 |
| T15 | 30.2/51.2 | 171.2/137.3 | 312/107 | Wall +69.7% — Active cores 5.67/2.68 |
| T16 | 30.3/31.4 | 106.4/103.4 | 18/21 | Reads +16.7% — Mean read 124/105 kB |
| T17 | 117.2/149.9 | 813.8/715.6 | 167/81 | Wall +27.9% — Active cores 6.94/4.77 |
| T18 | 108.7/230.7 | 668.6/516.0 | 157/63 | Wall +112.2% — Active cores 6.15/2.24 |
| T19 | 25.7/33.1 | 100.7/100.3 | 80/85 | Wall +28.9% — Active cores 3.92/3.03 |
| T20 | 101.5/52.5 | 211.0/254.0 | 34/75 | CPU +20.4% · Reads +120.6% — Mean read 1,269/575 kB |
| T21 | 161.9/155.5 | 744.5/622.4 | 366/258 | — |
| T22 | 33.7/34.2 | 81.6/73.8 | 21/19 | — |
| **Total** | 1,648.6/1,653.2 | 6,901.3/6,078.9 | 2,985/1,960 | |

### DuckDB Vortex

| Query | Wall ms | CPU ms | Reads | Losses over 10% and observations |
|---|---:|---:|---:|---|
| T1 | 306.9/61.9 | 333.1/382.9 | 12/84 | CPU +14.9% · Reads +600.0% — Mean read 3,317/474 kB |
| T2 | 20.7/46.0 | 63.0/99.9 | 33/49 | Wall +122.6% · CPU +58.8% · Reads +48.5% — Mean read 221/148 kB, Active cores 3.05/2.17 |
| T3 | 53.3/58.8 | 145.9/186.9 | 164/110 | Wall +10.4% · CPU +28.1% — Active cores 2.74/3.18 on 49.6/49.6 MB input |
| T4 | 36.7/35.4 | 133.4/169.9 | 90/80 | CPU +27.4% — Active cores 3.63/4.80 on 34.8/34.8 MB input |
| T5 | 38.6/81.4 | 179.3/198.0 | 176/75 | Wall +111.1% · CPU +10.4% — Active cores 4.65/2.43 |
| T6 | 15.4/18.1 | 85.2/83.1 | 111/47 | Wall +17.4% — Active cores 5.52/4.58 |
| T7 | 38.4/41.2 | 168.3/200.1 | 126/140 | CPU +18.9% · Reads +11.1% — Mean read 460/414 kB |
| T8 | 40.3/60.4 | 169.4/216.5 | 212/154 | Wall +49.9% · CPU +27.8% — Active cores 4.21/3.59 |
| T9 | 111.5/136.1 | 751.0/714.3 | 272/116 | Wall +22.0% — Active cores 6.73/5.25 |
| T10 | 91.5/92.2 | 270.2/284.4 | 185/111 | — |
| T11 | 12.0/16.1 | 39.3/46.5 | 23/23 | Wall +34.3% · CPU +18.4% — Scan output 3.4/4.3 MB, Active cores 3.28/2.89 |
| T12 | 38.4/43.7 | 166.7/209.3 | 74/78 | Wall +13.8% · CPU +25.6% — Active cores 4.34/4.79 on 43.8/43.8 MB input |
| T13 | 74.8/64.9 | 435.7/434.4 | 22/27 | Reads +22.7% — Mean read 1,093/891 kB |
| T14 | 20.8/24.4 | 86.3/107.8 | 160/114 | Wall +17.6% · CPU +25.0% — Active cores 4.15/4.41 on 43.7/43.7 MB input |
| T15 | 19.6/35.8 | 96.6/105.1 | 163/50 | Wall +82.3% — Active cores 4.92/2.94 |
| T16 | 36.6/37.7 | 125.8/125.8 | 13/19 | Reads +46.2% — Mean read 156/106 kB |
| T17 | 27.7/45.4 | 142.2/163.3 | 158/79 | Wall +64.1% · CPU +14.8% — Active cores 5.14/3.60 |
| T18 | 76.6/100.7 | 450.2/462.2 | 152/92 | Wall +31.4% — Scan output 37.6/43.7 MB, Active cores 5.87/4.59 |
| T19 | 24.5/36.5 | 83.1/126.3 | 82/78 | Wall +49.4% · CPU +52.1% — Active cores 3.40/3.46 on 43.2/43.2 MB input |
| T20 | 116.3/51.3 | 183.5/230.8 | 30/67 | CPU +25.7% · Reads +123.3% — Mean read 1,429/640 kB, Scan output 19.5/21.8 MB |
| T21 | 82.1/104.4 | 416.6/522.9 | 365/261 | Wall +27.2% · CPU +25.5% — Active cores 5.07/5.01 on 102.6/102.6 MB input |
| T22 | 38.6/44.3 | 110.2/110.6 | 20/18 | Wall +14.8% — Active cores 2.86/2.50 |
| **Total** | 1,321.2/1,236.8 | 4,634.8/5,181.1 | 2,643/1,872 | |

### T6 Parquet at one worker

| Host | Wall ms | CPU ms | Reads | Losses over 10% and observations |
|---|---:|---:|---:|---|
| DataFusion | 201.9/230.1 | 221.1/230.3 | 228/202 | Wall +14.0% — Active cores 1.10/1.00 |
| DuckDB | 204.1/226.1 | 204.1/233.6 | 225/353 | Wall +10.8% · CPU +14.5% · Reads +56.9% — Mean read 214/136 kB |

## Verification

Ohm ci profile, defaults off. The library passed 650 tests with one
ignored and core passed 168 with two ignored. I initially set the host
override on the library too, stopped that run after first-engine tests
failed and reran it with the normal engine selection. With
`SCANDAL_NEXT_ENGINE=owner`, DataFusion passed 35, DuckDB 140 (three
ignored), its adapter 216 and its consumer 7.

One concurrent DuckDB run failed
`next_rechecks_the_local_revision_after_output_starts` because the query
succeeded despite the test changing the file timestamp. The test polls
the process-wide output counter, so a concurrent query can trigger the
change before this query binds. The final owner suite, five isolated
reruns and all 55 multi-file tests with one test thread passed. I did
not change that test or the revision checks.

Both serial files matched on both hosts at one and eight partitions,
60 pairs. DuckDB's positional comparison initially flagged QI and QJ in
serial2. Neither specifies an order. Comparing all collected integers
in sorted order, including duplicates, gave identical results without
changing the SQL.

`SCANDAL_CASE_COUNT=2000 generated_cases` passed all 6,250 executions
with zero skipped, seeds 0 through 1,999.
