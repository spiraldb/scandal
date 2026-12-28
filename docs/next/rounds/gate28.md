# Gate28

Started at 36a70ca26. Merged b72ba96c1 in 126daf243 and 30db90140 in
5422fc11a. Unit pages use one bitmap run counter. Wider pages use the
coverage walk. The last merge b9b40ef17 takes joined28 through 20e54d9ad.
Its selected-row projection replaces the packed helper reformatted here.

Ohm, six build jobs, CPUs 0–15. Timings include builds and overlap.
Logs and commands live in /mnt/nvme/sn/bench/gate28.

| Check | Result | Elapsed |
|---|---|---:|
| Initial merges | Both integrated | 39s |
| Format | Passed after formatting | 5s initial, 14s recheck |
| Workspace Clippy | Passed after fixture repairs | 36s + 21s + 23s + 34s |
| DuckDB Clippy | Passed | 58s |
| Workspace defaults | 2,514 passed, one timeout passed alone, 49 skipped | 26m40s + 12s |
| No default features | 1,058 passed, 21 skipped | 8m31s |
| DuckDB | 333 parallel, 68 serial passed, 3 skipped | 12m28s + 5m51s |
| Doc tests | 14 passed across both workspaces | 66s |
| Loom and log checks | 8 + 1 + 19 passed | 8m39s + 2m25s + 2m24s |
| Replay | 5 controls, 10 replays, 3 records, invalid inputs rejected | 92s |
| Benchmark renderer and Python | Passed, 19 tests | 3s |
| Workspace fuzz | 31 generators, 121 shards passed | 16m51s build + 12m11s |
| DuckDB fuzz | 4 aggregate shards passed | 7m43s build + 10s |
| Mixed differential | Passed with and without pages | 5s |
| Final format and Clippy | All passed | 5s + 14s + 18s |
| Final targeted suites | 226 engine and DataFusion, 6 DuckDB passed | 87s and 26s |
| Final Top-N fuzz | 2,000 cases passed in four shards | 4m16s build + 2s |

Each optimized campaign ran 2,000 cases. Each host aggregate campaign
compared 50 SQL queries on each of 40 inputs. Iceberg uses one RNG stream.

Clippy caught a needless Lance fixture borrow and reassignment after
default construction in the cache eviction test. Both fixtures were fixed.
The advice guard timed out at 5s under load 60, passed alone in 2.19s and
passed again after the last merge in 3.09s. Its deadline is unchanged.

Neon joined26 §7.5 did not reproduce. The new regression requires grouped
pushdown, aliases k0/a0/a1 and agreement with native DataFusion on Parquet
and Vortex. Both AVG and SUM are NULL in the all-NULL group. SQL aliases
alone do not determine the partial schema checked by dtype_matches_target.

Total elapsed through the last test was 34m42s.
