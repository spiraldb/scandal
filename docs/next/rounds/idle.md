# Eight workers, 100 files

**One caller parsed every uncached footer before the first scan step.** Both hosts
opened handles in a loop. The single region in seam/load.rs gave blocking
reads to helpers but ran the parsers itself. In one C2 trace per host and
format, the first two columns measure durations before the change. The
last two give times from query start for the first engine, all in ms.

| Host | Format | Open loop | Parse + file plan | First step before → after | First decode before → after |
|---|---|---:|---:|---:|---:|
| DataFusion | Parquet | 9 | 96 | 132 → 21 | 136 → 23 |
| DataFusion | Vortex | 15 | 53 | 82 → 23 | 84 → 24 |
| DuckDB | Parquet | 1 | 67 | 87 → 7 | 88 → 8 |
| DuckDB | Vortex | 1 | 31 | 49 → 7 | 51 → 8 |

Process setup is outside both timers. DuckDB parsed 100 footers at view
registration, then 92/90 again in the timed query. Its cache charged each
file for the whole bind. C24 and the new core had the same barrier.
On C2 all eight threads visited columns and decoded. The last eight file
finishes spanned at most 12 ms. Before the change, first-engine lock waits summed to 1–5
worker-ms, new core 5–63. Planning outside the scan dominated this gap.

Both hosts now reuse the schema footer and pass the other cells to the
existing Directory. At the first C2 decode, 5–34 files had a footer requested
and only 1–10 plans were ready. Handles and snapshot checks stay eager.
Directory limits now apply (2²⁴ − 1 files, 2⁴⁰ rows each).
Later schema errors surface on refinement. DataFusion withholds multi-file
statistics and DuckDB estimates from file one. Limited reductions
count input rows across address gaps. Offsets need a known dense prefix.

The cursor branch at 3f1e6de5 shares these binds and formats. Its device
Describe passes each child to cursor/pages.rs columns_of, which accepts
Struct and Concat only. It still needs to resolve Unopened there.
Neither scheduler nor the prototype changed.

## Costs left to the engines

* New-core Vortex C2 regressed. Fresh work waited for memory credit in
  `engine/schedule.rs` for 2,193/1,117 worker-ms (DataFusion/DuckDB).
  Of that, 1,478/669 started with no flight and 1,388/608 with just one
  owner and no flight. Lock waits were 7/20. Credit refusals started
  2.9/3.7 ms into the scan, before the first decode or close. The likely cause
  is the cold estimate in `engine/io.rs`, which multiplies output width by region extent.
  A directory slot spans 2⁴⁰ addresses for a million rows. The first
  Vortex region closed at row 1,000,000 and the gap closed separately.
  The forecast decays by only 1/8 per update (`engine/lease.rs`).
* Before the change, first-engine DataFusion Vortex C24 spent 594 ms
  in one Explore call on file 1. The last decode began 478 ms before
  scan end. Other workers waited 3,663 worker-ms with no read pending.
  Afterward the longest Explore was 3 ms. On new-core Vortex C24,
  lock waits fell from 854/1,139 to 27/22 worker-ms in the traces.
  Top-K changes how much work survives. These are individual runs.

[Files](idle-files.csv) and [workers](idle-workers.csv) give milliseconds
for C2 and C24. File times start at the query, negative for a cached bind.
Finish is the last observed exploration, close or step using that file.
Blank means unobserved, including pruned work. Step includes lock waits
above 0.5 μs. Read, host and more are gaps after returning reads, output
and Continue. Idle gaps use the queue state at return, including work
already assigned a wake. They can include host scheduling and read help.
Interactive lanes and raw events are in
`/mnt/nvme/sn/bench/idle-52273580/timeline.html` and its sibling directories.

## Paired medians, milliseconds

Eight workers, three repetitions. A local driver rotated both builds and
engines through `benchmarks/arms/run.py`’s `invoke` in one quiet.sh session.
All 192 answers matched within host, format and query. Changes below 5% count as ties.
[CPU, reads, bytes, rows and RSS](idle-results.csv) are independent medians.

| Host | Format | Engine | C2 | C24 | T6 | T1 |
|---|---|---|---:|---:|---:|---:|
| DataFusion | Parquet | first | 288 → 191 | 209 → 136 | 59 ≈ 57 | 96 → 87 |
| DataFusion | Parquet | core | 329 → 245 | 242 → 133 | 72 ≈ 74 | 110 ≈ 110 |
| DataFusion | Vortex | first | 168 → 122 | 623 → 112 | 29 ≈ 29 | 379 ≈ 369 |
| DataFusion | Vortex | core | 189 → 404 | 241 → 146 | 31 ≈ 30 | 93 ≈ 95 |
| DuckDB | Parquet | first | 212 → 137 | 168 → 89 | 43 → 47 | 79 ≈ 77 |
| DuckDB | Parquet | core | 285 → 197 | 195 → 122 | 67 ≈ 65 | 99 → 110 |
| DuckDB | Vortex | first | 122 → 75 | 96 → 52 | 20 ≈ 19 | 389 ≈ 379 |
| DuckDB | Vortex | core | 133 → 223 | 263 → 92 | 27 → 25 | 79 ≈ 82 |

C2 bytes were within 2% across all pairs. The new core read 15% more
Parquet bytes and 35% more Vortex bytes on DataFusion C24. T1 and T6
use one file and exercise no directory lookahead.

Both builds used Ohm 1.100.0-18 with defaults disabled, release, LTO off
and 16 codegen units. Checks passed for DataFusion (35), DuckDB
(table_scan_multi_file next, 8), 2,000 generated cases and serial1/2 on
both formats at one and eight (60 matching answers). Two additional
LIMIT queries agreed on both formats. The remote suffix test passed.
No full suite.
[Earlier single-file study](idle-single.md)
