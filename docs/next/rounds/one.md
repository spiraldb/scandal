# One scan

Hosts pull with `Scan::next_read`. Issues include returned and failed reads. Abandoned bytes count late completions after teardown. Peak and debt describe the shared bank.

A dense LIMIT prefix leaves later producers cold. Unopened scalar payloads behind a filter wait for survivors. The self-describing chunk reads zero payload bytes. Compaction gathers projected fixed-width filter values in settled pages owned by one strip. Optional metadata failures fall back to data. The active cell chain detects cycles. Unwinding through a host call closes the scan.

Left out because they need more state are lazy cuts through arbitrary filtered directories, withdrawing live subscriptions on moving advice, joint pricing of overlapping maps, per-measure partial coverage and unique backing attribution for reused or wasted bytes. The simulator checks rows and issued traffic. Modelling superseded reads would require live withdrawal.

## Rust lines

Physical lines in each crate’s src, including comments and blanks. Excludes test files, test-only items and the test audit. No examples, build scripts or C++.

| Crate | 74649608d | One scan |
| --- | ---: | ---: |
| scandal-duckdb | 2481 | 2481 |
| scandal-duckdb-adapter | 16954 | 16946 |
| scandal-next | 21389 | 12517 |
| scandal-next-arrow | 690 | 690 |
| scandal-next-compare | 1672 | 1680 |
| scandal-next-core | 1342 | 1328 |
| scandal-next-datafusion | 2447 | 2194 |
| scandal-next-duckdb | 1007 | 1007 |
| scandal-next-format | 1261 | 1260 |
| scandal-next-iceberg | 386 | 386 |
| scandal-next-lance | 2163 | 2163 |
| scandal-next-lance-table | 290 | 290 |
| scandal-next-list | 645 | 645 |
| scandal-next-parquet | 4281 | 4281 |
| scandal-next-tablet | 491 | 491 |
| scandal-next-toy | 677 | 677 |
| scandal-next-vortex | 782 | 782 |
| Total | 58958 | 49818 |

## Checks

Ohm passed the scan, core, list, formats, tables, comparison, DataFusion (46) and serial DuckDB workspace (383) tests, including documentation tests on retry. Configurable generators ran 2,000 cases, including mixed with and without pages, both simulator hosts and current Scandal. Seed 1992 timed out during pauses and passed alone and in the full repeat. Lance found six reads instead of one. Carrying the retained tail through deferred resolution restored one and all 2,000 table cases passed again. Existing opt-in and unsupported cases remain skipped.

Rustfmt and all-target Clippy with `--no-deps` passed on the selected crates. Including dependencies hits six existing denied unwraps in current Scandal’s group_by/{chunks,fused}.rs. DuckDB’s build skipped generated header formatting because clang-format is absent.
