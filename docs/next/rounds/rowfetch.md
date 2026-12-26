# Fetch by root position
Query.rows seeds candidates. Batch.rows tracks projections through deletes, splits, filters and LIMIT.
UNNEST and aggregate batches have no one-to-one IDs and return an empty set.
File offsets plus snapshot prefix sums give stable positions for DuckDB’s row-ID join and DataFusion’s shared Top-K rule.
Partial chunks request refinement. Reads never bridge gaps for selected rows. Packed chunks still need their bytes.
DuckDB counts the concatenation once and derives column bounds from resident metadata without reads.
One thread, reads/bytes. DuckDB adapter counts on dq10, DataFusion process I/O on ten hits shards.
Before uses the new core without host rewrites or the DuckDB stats fix. DataFusion Next reads only Parquet and Vortex. Its shipped control ran once.

| Host and file | Q | Shipped before | Next before | Shipped after | Next after |
|---|---:|---:|---:|---:|---:|
| DuckDB parquet | 23 | 185/212,244,780 | 259/865,965,953 | 185/212,244,780 | 271/322,340,783 |
| DuckDB parquet | 24 | 15/6,755,677 | 174/60,909,842 | 15/6,755,677 | 174/60,909,842 |
| DuckDB parquet | 25 | 82/23,506,007 | 112/27,700,311 | 90/23,506,007 | 112/27,700,311 |
| DuckDB parquet | 26 | 15/6,755,677 | 174/60,909,842 | 15/6,755,677 | 174/60,909,842 |
| DuckDB vortex | 23 | 747/300,473,028 | 3287/1,006,669,564 | 747/300,473,028 | 1115/391,876,960 |
| DuckDB vortex | 24 | 14/5,854,704 | 140/50,811,116 | 14/5,854,704 | 138/50,822,388 |
| DuckDB vortex | 25 | 52/28,003,880 | 73/28,332,128 | 52/28,003,880 | 73/28,332,128 |
| DuckDB vortex | 26 | 13/5,824,940 | 140/50,811,116 | 13/5,824,940 | 138/50,822,388 |
| DuckDB duckdb | 23 | 1109/387,198,976 | 2549/936,390,656 | 1015/359,936,000 | 1137/365,703,168 |
| DuckDB duckdb | 24 | 343/109,850,624 | 147/39,333,888 | 266/89,141,248 | 147/39,333,888 |
| DuckDB duckdb | 25 | 217/60,043,264 | 211/57,946,112 | 217/60,043,264 | 211/57,946,112 |
| DuckDB duckdb | 26 | 266/89,141,248 | 147/39,333,888 | 266/89,141,248 | 147/39,333,888 |
| DataFusion parquet | 23 | 371/429,710,231 | 263/1,142,474,403 | same | 294/429,709,733 |
| DataFusion parquet | 24 | 98/58,261,868 | 83/49,995,105 | same | 84/50,786,296 |
| DataFusion parquet | 25 | 104/44,008,537 | 104/44,008,537 | same | 104/44,008,537 |
| DataFusion parquet | 26 | 98/58,261,869 | 83/49,995,106 | same | 86/52,247,989 |
| DataFusion vortex | 23 | 794/368,709,649 | 2422/799,448,254 | same | 1108/367,148,537 |
| DataFusion vortex | 24 | 70/30,433,541 | 87/25,461,674 | same | 87/25,461,675 |
| DataFusion vortex | 25 | 73/28,812,867 | 102/28,765,151 | same | 102/28,765,151 |
| DataFusion vortex | 26 | 71/30,433,539 | 87/24,654,579 | same | 88/24,930,127 |

DuckDB Parquet Q23 with only EventTime and WatchID read 126,188,642 shipped vs 236,284,645 Next.
Wide output added exactly 86,056,138 bytes in each. Q24–26 still depend on Top-N pruning.
Q23 median CPU seconds, shipped / before / after, three rounds, Ohm release, LTO off, 16 codegen units.
DataFusion Parquet 2.224 / 5.416 / 2.173, Vortex 0.674 / 1.348 / 0.690.
DuckDB Parquet 2.542 / 6.436 / 3.528, Vortex 0.739 / 1.506 / 0.632, DuckDB files 3.708 / 7.715 / 3.449.
Both hosts matched 43 ClickBench and 22 TPC-H SF1 queries on Parquet at eight threads or partitions.
Four position tests, five local DuckDB tests, DataFusion multi-file and shipped Top-K tests and 2,000 generated seeds passed.
Raw measurements, SQL and controls in /mnt/nvme/sn/bench/rowfetch.
