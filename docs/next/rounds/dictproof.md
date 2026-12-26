# Repeated dictionary proofs
Branch ngates/sn-dictproof from ngates/sn-joined5 (c0767b8c). N is the first engine, O the new core.
## Causes and repairs
1. `Domain::dictionary` asked every entry against the bounds of every zone, one scalar at a time, on every learn.
A dictionary now has two answers that no zone changes: its hits per conjunct (vectorised, once) and its entries in
value order (once for all conjuncts). A zone finds its range by binary search, and only where bounds and nulls
leave the test open. The sort is bought only if it costs less than a trial share of the rows. Otherwise unknown.
2. `price` built and sorted the union of all exact inputs for every offer. They do not change within a decision,
so each set of them is priced once and an offer pays for the part of its spans outside. `Missing` compared every
cell with all earlier ones and now finds equal inputs by the first one.
`proof_before_cut` took the same decision twice per step. It now asks only while a zone has a quoted return.
3. C27 had four more. Decoded pieces were gathered by row index, now joined as slices. A chunked root was decoded
before its expression ran, now each chunk answers from its encoding. sum(cast(x)) and count(x) each computed x,
now the longer measure continues from the shorter. `Rows::settle` subtracted a complement where tested and proven
rows cover the stretch.
## Scan instructions
Callgrind, one partition, 100 files, billions, no LTO. The order in which reads arrive moves O on C20 and C27.
| | N before | N after | O before | O after | after against N after |
|---|---|---|---|---|---|
| C13 | 5.87 | 5.87 | 9.13 | 5.53 | -6% |
| C20 | 5.99, 6.71 | 5.78 | 15.66 | 6.19, 6.23 | +7%, +8% |
| C22 | 9.88 | 9.93 | 13.97 | 10.34 | +4% |
| C27 | 11.66, 11.67 | 11.62 | 41.66 | 12.28, 12.38 | +6%, +7% |
## DataFusion, 8 partitions
Medians of five rounds through quiet.sh, warm files, all results equal, wall ms / CPU s. N and O alternate, the two
binaries ran one after the other. I read "the 16" as eight queries on two hosts, plus C20 and C23. DuckDB not run.
| | N before | O before | N after | O after | reads N / O after |
|---|---|---|---|---|---|
| C12 | 718 / 6.27 | 756 / 6.39 | 568 / 5.79 | 603 / 5.88 | 606 / 905 |
| C13 | 1295 / 11.51 | 1404 / 12.51 | 1215 / 11.07 | 1282 / 11.37 | 781 / 1523 |
| C14 | 793 / 7.43 | 818 / 8.19 | 740 / 7.30 | 765 / 6.83 | 696 / 1070 |
| C20 | 338 / 2.70 | 1338 / 4.58 | 321 / 2.60 | 477 / 2.82 | 2298 / 1932 |
| C21 | 713 / 4.08 | 982 / 4.52 | 390 / 3.48 | 531 / 3.41 | 1688 / 2571 |
| C22 | 729 / 4.43 | 1439 / 5.61 | 441 / 3.95 | 665 / 4.14 | 2534 / 4061 |
| C23 | 573 / 3.77 | 843 / 4.28 | 561 / 3.71 | 637 / 3.45 | 3404 / 3482 |
| C27 | 445 / 3.48 | 1029 / 6.24 | 431 / 3.35 | 587 / 3.77 | 1606 / 2693 |
| C30 | 727 / 5.62 | 819 / 6.22 | 500 / 4.92 | 520 / 5.01 | 1235 / 1842 |
| C31 | 798 / 6.56 | 945 / 7.60 | 640 / 6.06 | 675 / 6.21 | 1338 / 2273 |
The gap summed over the ten fell from 3.25 to 0.93 s wall and from 10.3 to 0.7 s CPU. C20, C21, C22 and C27 still lose wall
time with CPU within 13%. Bytes of O are within 0.1% of N or lower. **Read counts miss the bar** except on C20, as
before the change. On C13, files 0 and 7, the extra reads are a trial zone map each and one split range. Not changed.
## Tests
New: dictionary evidence against brute force (3,000 cases), evaluations per dictionary, spans gathered per decision,
shared arguments. `implication_rejects_missing_cases` now uses `a > 0`, since the type alone decides `is_null(a)`.
Passed on the final code: scandal-next (614 and integration), vortex, DataFusion with owner and default, part of
parquet. Before the last edit (`Missing`): core, list, format, arrow, all of parquet. generated_cases with 2,000.
## Merging
This replaces the patches of `Domain::dictionary` on sn-zonecut and sn-topk. sn-revfix5 moves membership into `judge`,
sn-fused changes inputs of fused sums next to `Output::measures`, sn-pqreads adds an argument to `quote`.

## On the combined branch
ngates/sn-dictproof6 is 54602c79 with this branch merged (149b8789). Dropped: the probe budget of zonecut and the early
return for keyed dictionaries of topk in `Domain::dictionary`, and the per-zone copy of the membership index. No test was
removed. Two were adapted: the zonecut test builds its keyed dictionary through the new method, and the test of shared
arguments adds up partial states, since a key may now come out in several.
Passed: scandal-next (696 with integration), core 168, vortex, DataFusion 35 and DuckDB 141 with owner, generated_cases
with 2,000, serial1/2 at 1 and 8 on both hosts (60 pairs). In scandal-next-duckdb 8 differential tests fail here for want of the duckdb CLI.
Medians of three pairs at 8, wall ms / CPU s summed. "Before" is 54602c79, run in the same sessions. All answers equal.
| Set | N after | O before | O after |
|---|---|---|---|
| Ten ClickBench, Parquet, DataFusion | 12,505 / 92.3 | 21,606 / 94.4 | 20,882 / 93.0 |
| Ten ClickBench, Parquet, DuckDB | 11,515 / 85.5 | 11,787 / 94.5 | 11,728 / 93.4 |
| Ten ClickBench, Vortex, DataFusion | 5,652 / 41.4 | 6,453 / 40.9 | 6,277 / 39.8 |
| Ten ClickBench, Vortex, DuckDB | 5,762 / 42.9 | 5,863 / 49.4 | 5,727 / 47.7 |
| T1, 4, 6, 8, 12, 17, 18, both formats and hosts | 2,370 / 11.5 | 2,472 / 12.6 | 2,425 / 12.4 |
**C23 on Parquet in DataFusion takes O 9,870 ms against 1,754 at equal CPU.** It was 10,331 before this merge and 2,356
on joined5 with dictproof, so another branch brought it. The only repeated loss from this merge is T8 on Vortex in DuckDB,
4 to 10% wall (about 62 to 67 ms) at equal CPU and bytes in fewer, larger reads. Undoing parts of the change did not isolate it.
