# Eight workers, 100 files

**One caller parsed every footer before the first scan step.** Both hosts
opened handles in a loop. The single region in seam/load.rs gave blocking
reads to helpers but ran the parsers itself. In one C2 trace per host and
format, the first engine spent the following milliseconds from query start.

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
finishes spanned at most 12 ms. First-engine lock waits summed to 1–5
worker-ms, new core 5–63. Planning outside the scan dominated this gap.

Both hosts now reuse the schema footer and pass the other cells to the
existing Directory. Scan demand drives them. Handles and snapshot checks
stay eager. Directory limits now apply (2^24 − 1 files, 2^40 rows each). Later schema errors surface on refinement. DataFusion withholds
multi-file statistics, DuckDB estimates from file one. Limited reductions
count input rows across address gaps. Offsets need a known dense prefix.

The cursor branch at 3f1e6de5 shares these binds and formats. Its device
Describe passes each child to cursor/pages.rs columns_of, which accepts
Struct and Concat only. It still needs to resolve Unopened there.
Neither scheduler nor the prototype changed.

## Costs left to the engines

* New-core Vortex C2 regressed. Fresh work waited for memory credit in
  engine/schedule.rs for 2,193/1,117 worker-ms (DataFusion/DuckDB).
  Of that, 1,478/669 started with no flight and 1,388/608 with just one
  owner and no flight. Lock waits were 7/20. Credit refusals started
  2.9/3.7 ms into the scan, before the first decode or close. The cold
  estimate in engine/io.rs multiplies output width by region extent.
  A directory slot spans 2^40 addresses for a million rows. The first
  Vortex region closed at row 1,000,000 and the gap closed separately.
  The forecast decays by only 1/8 per update (engine/lease.rs).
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
