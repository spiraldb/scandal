| Suite | T | Reference | Scandal | Next | Next/old | >10% |
|---|---:|---:|---:|---:|---:|---:|
| parquet | 1 | 47.55/49.1/5870/2.24 | 45.97/46.1/5279/2.07 | 44.85/45.0/5613/2.75 | 0.98 | 7 |
| parquet | 8 | 8.90/57.2/6009/2.29 | 7.78/51.7/5306/2.07 | 7.74/54.1/5674/2.76 | 1.00 | 3 |
| parquet | 16 | 6.73/70.2/6090/2.34 | 5.73/63.6/5411/2.10 | 5.49/67.3/5781/2.78 | 0.96 | 2 |
| vortex | 1 | 27.06/27.1/3502/3.01 | 26.37/26.4/3915/2.60 | 34.59/34.6/7894/3.47 | 1.31 | 19 |
| vortex | 8 | 5.43/34.9/2993/2.96 | 4.63/32.6/4734/2.63 | 6.07/40.6/7775/3.47 | 1.31 | 18 |
| vortex | 16 | 3.59/39.9/2881/2.96 | 3.14/37.8/4867/2.64 | 4.32/48.4/7662/3.47 | 1.38 | 15 |
| duckdb | 1 | 29.97/29.9/3/0.00 | 65.49/65.5/14852/4.83 | 64.44/64.4/17700/5.12 | 0.98 | 7 |
| duckdb | 8 | 4.78/34.2/0/0.00 | 10.31/73.1/15533/4.95 | 9.28/69.5/17933/5.15 | 0.90 | 5 |
| duckdb | 16 | 3.06/37.9/0/0.00 | 6.98/84.9/15972/5.08 | 5.53/76.5/18023/5.18 | 0.79 | 10 |
| tpch | 1 | 6.85/7.6/2983/1.23 | 8.10/8.2/3561/1.21 | 8.60/8.7/4219/1.23 | 1.06 | 6 |
| tpch | 8 | 1.70/10.1/2966/1.24 | 1.83/11.0/4874/1.23 | 2.00/11.2/4408/1.23 | 1.09 | 6 |
| tpch | 16 | 1.55/13.1/3000/1.23 | 1.60/14.9/5872/1.25 | 1.79/15.4/4610/1.23 | 1.12 | 8 |

| Primary explanation for >10% losses | Sum lost, s | Cases |
|---|---:|---|
| Vector representation | 8.763 | Vortex CB28 |
| Missing row-ID late materialization | 4.729 | CB23, all formats |
| Scheduling and pruning | 1.493 | CB24/26, Vortex CB19/25 and parallel CB22 |
| DuckDB plan differences | 1.450 | T3/5/9/10/11/13/14/21/22 |
| Decode and array processing | 1.386 | CB7/30/31, Vortex CB20/21 and serial CB22 |
| Aggregate pushdown | 0.583 | CB0–6/15/29 where slower |
| Mixed or inconclusive | 0.121 | DuckDB CB8–11, Parquet and Vortex CB37 |

The first table sums query medians as wall s / process CPU s / Linux reads / GB (decimal).
Reference uses read_parquet, read_vortex (extension, no built-in reader), or read-only ATTACH.
Native DuckDB mostly hits DuckDB's buffer pool. syscr/rchar subtract the measurement read.
All 6,795 timed results matched the reference warmups. Next beats Scandal on .duckdb but trails ATTACH.
Parquet ClickBench stays close. Vortex CB28 alone costs 7.32 s extra at one thread.
TPC-H SF1 is 6–12% slower. The 106 regressions sum to 18.524 s before crediting wins.
Each loss goes in one bucket by likely main cause. These are whole-query gaps, not isolated savings.

* Vortex CB28 at eight threads sends 8,682,923 rows into DuckDB on both sides. Reusable dictionary
  vector slots across columns fell from 25,255,981 to zero. Regex projection operator time rose
  from 7.82 to 14.75 s while scan time fell from 0.92 to 0.60 (dict-vortex-8.err).
* CB23 selects ten wide rows. Scandal joins two scans by row ID. Next scans every payload column.
  Parquet at one thread requested 688 vs 212 MB. Reader samples rose from 1,258 to 2,333.
* CB24/26 get dynamic bounds but Next ignores zone order hints, reading 32 vs 7 MB on serial Parquet.
  Vortex CB19/25 show parking on narrow scans. CB22 parked 6,424/13,494 times at 8/16.
  At 16, CPU rose 2.1× but elapsed rose 6.4×. Serial CB22 and CB20/21 show onpair
  decompression plus byte searches replacing compressed searches. Both costs affect parallel CB22.
* T3/10 get fewer dynamic filters, T21 a different semi/anti join order, T11 six scans vs three.
  T3/9/10/13/21 samples shift into DuckDB (serial T21 114 to 516). Next supplies no snapshot
  integer bounds or distinct estimates. T5/14/22 show parallel overhead with similar scan bytes.
  The profiles cannot isolate a single optimizer rule. T13 saves 68 ms serial with stats enabled.
* CB7/30/31 show extra array or decoding work, including string and RLE conversion on .duckdb.
  CB6 exports ten million dates instead of a min/max result. Small mixed losses have too few
  samples or inconsistent repeats for a confident cause. See loss.csv for each case and profile.

## Host priorities

Estimated savings sum paired median differences with the old function's optimization off vs on.
These are proxies. Interactions with Next, especially dictionaries and scheduling, remain unmeasured.

1. Row-ID late materialization, 2.678 s across nine CB23 runs (856/154/129 ms Parquet at 1/8/16).
   Batch.start names a region. Filtered output loses individual positions, and Query takes no
   row selection for the fetch. Correct support crosses the excluded core files. No pushdown added.
2. Aggregates, 0.521 s on CB0/1/2/3/6/20/29 disabling extension rewrites.
   Grouped controls saved 382 ms on Vortex CB4/5/15 but lost 11 ms net across sampled groups.
   CB4 at eight threads handed DuckDB 1.60M vs 10M rows. See group-*.csv for coverage.
3. Computed projections, no net savings (type_pushdown off saved 62 ms across CB7/27/30/39
   and T9/13/16/18, T15 untested). Vortex CB27 alone benefited by 92 ms across thread counts.
4. Top-N advice and join filters already reach Next. No measured gain for zone ordering alone
   (extension off saved 42 ms on CB24–26). Disabling DuckDB join filters cost 97 ms across
   the nine TPC-H cases above, which cannot be claimed as missing pushdown.

T22 failed at 1 and 8, first count 989 vs 888. EXPLAIN ANALYZE shared 42,015 balances
with the positive-only AVG (38,120 needed). Before fixing, common_subplans_distinguish_pushed_filters
extended to next_parquet got [0,0] vs [0,25.5] (red.log). Built-in next functions now use
with_file_replay() so serialized scan identity includes predicates. Narrow rerun and all 49 tests passed.

Sprint clickbench_10m has five columns and lacks AdvEngineID. Used /mnt/nvme/clickbench_partitioned
hits_[0-9] shards, 10M combined, COPY to Zstd Parquet, Vortex and a checkpointed table in sn/tmp.
SQL from vortex-bench f76caba, CB0–42 (STRLEN, ties broken by keys, CB17 ordered), T1–22
(tpchgen_sf1/parquet, T11 ties by part key). Typed results, float tolerances 1e-10 (double), 1e-6 (single).
Raw output in /mnt/nvme/sn/bench/duckqueries includes build.sh, prepare.sh, run, main*.csv, medians.csv, plan*.err,
prof*.hot (separate CPU sampling), controls and rank.py. Stock 1.100 release, LTO off, 16 codegen units.
quiet.sh sessions below ten minutes, warmup rep 0 then five rotating repetitions. CSV requests/requested
measure adapter file reads separately. No reader or core changes.
