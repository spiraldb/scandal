# Whole queries at 0540b0dc
Local 10M hits (C0–42) and TPC-H SF1 (T1–22), eight workers, warm page cache.
Reused the grouping round’s Ohm release binaries, DuckDB `duckdb_native_suites` and DataFusion `compare`.
Native means each host’s Parquet reader or its Vortex integration. Both sides used the same files and SQL per host.
DuckDB timed execution through materialization with views registered. DataFusion included opening, planning and collection.
All 260 pairs matched in the count pass (DuckDB typed with float tolerance, DataFusion sorted with rounded doubles).
`/mnt/nvme/sn/bench/suite/suite.csv` has process CPU and wall ms, result rows and count-pass Linux syscr/rchar.
DuckDB subtracts the counter read. DataFusion includes it. Counts can vary with dynamic pruning and scheduling.
Each quiet.sh session pairs both sides, one warm-up each then five alternating rounds, separate medians.
Only the 83 pairs over 1.05 on either metric were repeated, replacing both medians with nine fresh rounds.
Ratios are geometric means of Next/native over 65 queries each, lower is better. W/E/L counts use ±5% as equal.

| Host | Format | CPU | W/E/L | Wall | W/E/L |
|---|---|---:|---:|---:|---:|
| DuckDB | Parquet | 0.942 | 32/21/12 | 0.980 | 23/29/13 |
| DuckDB | Vortex | 0.985 | 35/13/17 | 0.958 | 34/15/16 |
| DataFusion | Parquet | 0.926 | 35/15/15 | 0.858 | 41/11/13 |
| DataFusion | Vortex | 0.745 | 49/6/10 | 0.646 | 56/5/4 |

Ranked by the larger Next/native ratio. Function columns show selected CPU sample counts from separate paired profiles.
DuckDB sampled query calls after warm-up. DataFusion sampled the process including setup. Counts locate work, not elapsed time.
Full function histograms are beside the CSV in `prof-{du,df}-{format}-{query}-{read,next}.txt`, with plans in `explain.err` and `plan-*`.
D = DuckDB, F = DataFusion, P = Parquet, V = Vortex. Causes are inferences from profiles, plans and counts.

| Case | CPU | Wall | Native function | Next function | Owner | Likely cause |
|---|---:|---:|---|---|---|---|
| DV C6 | 4.41 | 2.38 | ExpressionMatcher::Match 8 | TableVerifier::deref 65 | planning | DuckDB folds date extrema to one row while Next verifies 299 kB of metadata and emits 152 partials. |
| DV C0 | 3.83 | 2.39 | ExpressionMatcher::Match 14 | TableVerifier::deref 77 | planning | Native count needs zero query reads while Next opens the Vortex layout and counts across 152 partials. |
| FP C6 | 2.12 | 2.10 | read_row_group 230 | Precision::footer 364 | planning | Both plans fold min/max but Next walks the Thrift footer again for exactness flags. |
| FP C0 | 2.11 | 2.10 | read_row_group 208 | Precision::footer 371 | planning | Next pays the same additional statistics pass even for a metadata-only count. |
| FP C26 | 2.03 | 1.73 | ZSTD_decompressSequences 495 | ZSTD_decompressSequences 754 | planning | The dynamic top-ten bound leaves more compressed data to decode with Next (40.0 vs 17.4 MB read). |
| FP C24 | 1.81 | 1.48 | ZSTD_decompressSequences 470 | ZSTD_decompressSequences 763 | planning | Ordering by time with a phrase tie-break reads 43.0 vs 19.9 MB and spends more CPU decompressing. |
| FV C25 | 1.23 | 1.80 | onpair::decompress_into 109 | onpair::decompress_into 303 | Vortex | Next does more phrase decompression and view construction at equal bytes, with 87 vs 42 reads. |
| DV C19 | 0.80 | 1.69 | waitWithPartialSpinning 6 | waitWithPartialSpinning 81 | kernel | About 280 worker parks per empty lookup suggest lost parallelism despite less CPU, though sampling cannot measure blocked time. |
| FP C19 | 1.59 | 1.43 | ZSTD_decompressSequences 230 | ZSTD_decompressSequences 293 | decode | The empty UserID lookup reads 12.1 vs 7.1 MB and adds footer work and decompression. |
| DV C25 | 1.57 | 1.24 | onpair::decompress_into 197 | onpair::decompress_into 266 | kernel | Next adds checked_codes and eval_indices (87 and 71 samples) alongside heavier phrase decoding. |
