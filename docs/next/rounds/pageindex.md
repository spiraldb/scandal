# Page indexes on the lattice

Prediction — one surviving row needs one page, and three page minima exclude the rest for label < "043".
False assumption — every alternative gets priced. The nullable walk skipped its value's refinement,
only tests could buy one, and direct projection went straight to the coarse read.
Repair — offer physical refinement independently of proofs and compare before sparse output.
Only the replaced occurrence can save bytes. The page read still pays a trip.

## Toy, second group (rows 37..74), cold scans

`scandal-next-toy` test `selective_reads` uses the current writer with three decimal digits.
A projects label for id = -9 (row 43), reconstructing the logged size with 32,002-byte labels.
B projects id for label < "043", using the checked-in shorter page minima. Six of 43 hits
are in this group. With cut maxima, all 11 rows on page one still need the exact test.
Before repair Serial and two workers at default read both streams whole, fetching no label index
for A and 519 index bytes for B. Two workers at 1 GB/s and 50 µs agreed.
At 100 MB/s and 30 ms neither index was read. Values matched. Six fast-link checks failed.

Modeled µs, excluding common work. Data costs L + bytes × (1/rate + 0.5 ns),
index L + bytes × (1/rate + 0.0625 ns). Default seam link is 3 GB/s with zero latency.
The estimate charges the row extent plus one mean gap until the page cuts are known.
For A that predicts 1/37, for B 11/37. Actual page sizes give the last column.

| Query | GB/s, latency | Whole | Cold index | Estimated total | Index + first page |
|---|---|---:|---:|---:|---:|
| A | default | 986.88 | 50.87 | 77.54 | 344.26 |
| A | 1, 50 µs | 1826.38 | 186.55 | 284.56 | 764.65 |
| A | 0.1, 30 ms | 42434.67 | 31293.19 | 61629.26 | 64989.89 |
| B | default | 880.24 | 0.21 | 261.90 | 266.94 |
| B | 1, 50 µs | 1634.44 | 50.55 | 571.60 | 580.67 |
| B | 0.1, 30 ms | 41091.06 | 30005.22 | 63302.56 | 63366.03 |

For B the first decision is page zones versus exact evaluation. After zones win, the
same index is paid, so the next comparison drops the index charge (261.69 and 521.05 µs).
The slow-link B page cost is hypothetical because zones lose first.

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
Including footer, Serial and Present each used 3 reads / 343,657 B (65,536 suffix containing
the offset index, 263,008 WatchID, 15,113 of 513,569 URL bytes). One of 32 pages.
With 64 KiB of footer padding the 510 B URL offset index needs a separate read.
Serial 7 / 345,855 B, Present 6 / 345,200 B. The extra 655 B exactly match the WatchID
column index. The planner tried its bounds but they spared no WatchID pages.
At 1/2/8/32 workers the planner matched Serial ranges and values on both files.

Declare an independently readable coarse column with `with_refine` on an index cell that
yields the same rows and type as independently readable pages, sharing that index with
page zones if available, as the toy reader did.
