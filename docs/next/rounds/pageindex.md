# Page indexes on the lattice

The nullable walk skipped refinement, only filters could buy it, and projection committed early.
The planner now prices refinement before sparse output and credits only bytes it can replace.

## Toy, second group (rows 37..74), cold scans
`scandal-next-toy` test `selective_reads` uses the current writer with three decimal digits.
A projects label for id = -9 (row 43), reconstructing the logged size with 32,002-byte labels.
Directly specifying rows 43..44 without a filter gave identical label reads after repair.
B projects id for label < "043", using the checked-in shorter page minima. Six of 43 hits
are in this group. With cut maxima, all 11 rows on page one still need the exact test.
Before repair Serial at default and two workers on all links read whole streams. Only B fetched the index,
and only at default and 50 µs. Values matched. Six fast-link checks failed.

Modeled µs, excluding common work. Data costs L + bytes × (1/rate + 0.5 ns),
index L + bytes × (1/rate + 0.0625 ns). Default seam link is 3 GB/s with zero latency.
Estimated data = one trip + row extent and one mean gap (A 1/37, B 11/37). Last column uses page sizes.

| Query | GB/s, latency | Whole | Cold index | Estimated total | Index + first page |
|---|---|---:|---:|---:|---:|
| A | default | 986.88 | 50.87 | 77.54 | 344.26 |
| A | 1, 50 µs | 1826.38 | 186.55 | 284.56 | 764.65 |
| A | 0.1, 30 ms | 42434.67 | 31293.19 | 61629.26 | 64989.89 |
| B | default | 880.24 | 0.21 | 261.90 | 266.94 |
| B | 1, 50 µs | 1634.44 | 50.55 | 571.60 | 580.67 |
| B | 0.1, 30 ms | 41091.06 | 30005.22 | 63302.56 | 63366.03 |

B first prices zones against exact evaluation. Zones lose at 30 ms, so that page cost is hypothetical.
Otherwise zones pay for the index, leaving 261.69 or 521.05 µs in the second comparison.

After repair Serial (Stepped with simulated stalls for the explicit links) and two workers agree.
Default and 50 µs read A's 128,516-byte index + 352,066-byte page instead of 1,184,254 bytes,
and B's 519-byte index once + 320,077-byte page instead of 1,056,291 data bytes.
At 30 ms both read whole streams without indexes. All values matched, no duplicate ranges.
Four clustered rows read one page. Four evenly spaced rows hit every page, so reading all is right.
The extent is a forecast. It can miss gaps between clusters or underestimate the cost of a single page.

## Indexed Parquet
`scandal-next-parquet --test seam clustered_hits -- --ignored --nocapture` with
SCANDAL_HITS=/mnt/nvme/clickbench_partitioned/parquet/hits_0.parquet. Rewrote 32,768 rows
in memory, Snappy, plain, 1,024 rows/page. First four WatchIDs select four adjacent URLs.
Serial and Present each used 3 reads / 343,657 B (65,536 suffix, 263,008 WatchID, 15,113
first URL page). The suffix contained the offset index and 61,150 URL bytes, bringing
URL transfers to 76,263 of 513,569 B. With 64 KiB of footer padding both fetched the
510 B offset index separately and just 15,113 URL bytes (1 of 32 pages).
Serial 7 reads / 345,855 B, Present 6 / 345,200 B. The extra 655 B match the WatchID
column index. The planner tried its bounds but they spared no WatchID pages.
At 1/2/8/32 workers the planner matched Serial ranges and values on both files.

Declare `with_refine` on the chunk with an index cell yielding independently readable pages
of the same type and rows, sharing it with page zones if available, as the toy reader did.

Parquet seed 21 stalled when codes arrived first. The planner now waits for the unknown
dictionary size even when a comparison needs both columns. All four queries then passed.
Across 160 queries Serial used 2,611 reads / 4,149,607 B versus Present 599 / 4,444,822 B.
Ohm 1.100.0-18 passed toy 7, lib 578, lattice_review (mixed 2,000 with and without PAGES),
Parquet differential 20 plus exact_reads on Hits, seam 160 queries and generated_execution
2,000 seeds (6,250 executions). Parquet/generated used defaults off for custom-labels.
The existing ignored ordered lookahead test was skipped.
