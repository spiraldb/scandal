# Whole queries on ngates/sn-groups
10M hits C0–42 and TPC-H SF1 T1–22, eight workers. D = DuckDB, F = DataFusion, P = Parquet, V = Vortex.
Original profiles at 0540b0dc in /mnt/nvme/sn/bench/suite. Follow-up in /mnt/nvme/sn/bench/share/worst.
Ohm release on both sides. DF compare includes open, planning and collection. DuckDB executes through materialization under registered views.
All 260 pairs matched (DuckDB typed with float tolerance, DF sorted with rounded doubles).
Only C0/6/19/23–26/40/41 repeated, five alternating rounds after warm-up per host via quiet.sh.
Each cell gives the Next/native CPU ratio followed by the wall ratio, using separate medians. Compare within each pair only. Linux read bytes include DF counter reads.

| Case | C0 | C6 | C19 | C23 | C24 | C25 | C26 | C40 | C41 |
|---|---|---|---|---|---|---|---|---|---|
| DP |.28/.26|.22/.21|.66/.54|.81/.77|.70/.60|.67/.69|.73/.84|.80/.57|.64/.42|
| DV |1.21/1.22|1.57/1.60|.73/.87|.78/.73|1.52/1.09|1.35/1.05|1.55/1.10|.93/.92|.80/.77|
| FP |1.10/1.10|1.23/1.23|1.12/.89|.28/.54|1.82/1.34|.94/.86|1.72/1.24|.98/.44|.96/.46|
| FV |.32/.32|.34/.34|.35/1.06|.14/.21|1.27/1.21|.82/1.63|1.34/1.31|.71/.62|.66/.64|

## Metadata
Parquet reads a 64 KiB trailer and only the missing prefix (976,735 bytes here vs 4 MiB).
Row groups decode directly to parquet-rs builders with independent exactness flags. parquet-rs alone loses explicit false on numbers.
Unrepresentable metadata such as legacy offsets falls back to parquet-rs and forfeits numeric exactness.
DuckDB retains the plan per connection, path, arguments, object position and validated revision.
One 64 MiB cache shard admits wide plans. Unversioned, very recent or evicted files reopen.
DuckDB C0/C6 now make zero query reads and emit one partial per file in both formats (formerly 152 on Vortex).
DV still pays for binding and the scalar merge. Filters, deletes or insufficient evidence keep the normal scan.
DF folds these from table statistics. A new DF table still opens its own snapshot.

## C19
FP 31/82 groups survive min/max. No offset index. Native rejects 16 groups via 377,104 B of filters, saving 2,650,137 B of UserID.
Of the original 4.97 MB gap, 54% was the suffix and 46% net Bloom savings. No page pruning opportunity.
Length-delimited filters are optional membership evidence. Admission varies. FP median 7.39 vs 7.12 MB, previously 12.09 vs 7.12.
DV trace-v and v-layout show the 19,916 B map (1,221 zones) first, then 19 of 25 dictionaries in all four scans.
No code pages. Native often reads adjacent codes too, 15.17 MB vs Next 9.63 MB. No Bloom or page index here.
DV C19 parked 280 times in the count pass and 196 at the paired median. Parks count returns to DuckDB.
The host wakes all waiters on progress. The paired wall ratio was .87, so the earlier slowdown did not recur.
The new scheduler should expose runnable demand, wake only enough workers to drain it and broadcast termination.

## FP C24 and C26
Equivalent SQL. Paired medians now 35.87 vs 19.45 and 35.78 vs 18.51 MB. The same physical plan explains both.
trace.py maps pread64 offsets to compressed chunks (warm-up plus three rounds before DF zone reuse). Excludes metadata.
Native starts eight byte ranges in parallel and follows physical order in each. This plan does no group sorting.
One partition reads groups 0,1,2,... and 26.16 MB native. Eight start at 0,12,20,26,35,47,59,71 and read 16.89 MB.
Next starts one physical prefix. Eight workers read 37.11 MB. Of the 20.22 MB gap, 9.27 MB (46%) comes from the starts.
The remaining 10.95 MB (54%) above serial fresh-bound work includes bound lag and lookahead.
Replay cannot separate late polling from reads in flight. Next already receives an inclusive first-key bound. Group sorting, hidden key and pages each explain 0%.
replay.py uses the ten best qualifying pairs per actual group. Ties change no group decision. Neither key has a page index.
Immediate recheck needs 32 groups in file order, 20 with eight range starts, six (5.00 MB) in global minimum order.
DF now reoffers converted group bounds. The new planner must rank live work without renumbering rows, retain declined evidence,
and recheck the latest bound before issue and decode, including surviving page ranges where indexed.

## Vortex C25
OnPair can test equality and empty strings compressed. Nonempty ordered comparisons expanded entries repeatedly.
Each of 35 dictionaries can now share one expansion across bounds and gathers. FV decompression samples 318 vs 312 native
in equal runs, originally 303 vs 109. FV still takes 87 vs 42 reads at 28.33 MB and more wall despite lower CPU.
DV decompression samples 218 vs 199 native. Checking codes and gathering hits added 92 and 59 samples respectively.
These are CPU samples from three paired profiles, not call counts. The new planner should share validated codes across predicates and output.

Regression tests covered revision changes, wide schemas, independent precision, Bloom misses and hits, late bounds and shared strings.
Next unit tests, reader differential tests, DF end-to-end, DuckDB metadata and Top-N, and 2,000 generated cases passed.
