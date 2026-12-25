# DataFusion footer statistics

Q18 changed from LeftSemi to RightSemi with only planner statistics changed.
Both other readers chose RightSemi. The grouped keys now filter the outer
lineitem scan. At 16 partitions, 57 rows in each run of compare --plan.

| Reader | Reads before → after | MB before → after |
|---|---:|---:|
| DataFusion | 345 → 345 | 35.15 → 35.15 |
| Current | 417 → 417 | 41.34 → 40.32 |
| Next | 218 → 292 | 51.05 → 36.68 |

One measured round before, median of two after. The example warms each
engine once and interleaves --reps rounds (default one). It times open
through collection. No wall times reported on the shared machine.

| Next, 16 partitions | Reads overall → here | MB overall → here |
|---|---:|---:|
| TPC-H 22 | 3955 → 4251 | 1299.09 → 1280.73 |
| ClickBench 18 | 1472 → 1334 | 298.69 → 290.89 |

Against data/overall-*.txt, one measured round here. Q18 used more reads
even as bytes fell. Q20 rose from 142 to 199 reads, top_watch from 282 to
364, and top_time from 9.58 to 10.79 MB. Scheduling varies between runs.

## Planner API

ZoneTable hid counts and discarded precision. The proposed addition before
implementation was read access to counts and bounds plus one bit certifying
both extrema. Parquet checks both flags, Vortex forwards its existing bit.
NextExec's statistics hook delegates to the table. The driver is unchanged.
Only ready evidence contributes. Results are cached per projected field.
Deletes and unopened plans prevent exact counts. Filters, dynamic filters
and shortening limits demote column facts. Missing bounds, truncation,
uncertain NaNs and normalized float zero withhold extrema.

## Where the reads go

strace -f -P on lineitem.parquet before the change, second run only, matched
pread64 offsets to parquet_metadata. Counts include one footer each.
Parentheses count dictionary-only reads within next's total.

|Query|df either|next 1|next 16|
|---|---:|---:|---:|
|Q6|99|204 (27)|267 (146)|
|Q12|148|228 (18)|206 (76)|
|Q19|148|259 (27)|317 (147)|
|Q1|50|108 (9)|105 (49)|

Q6 reads two ranges per group in df. At 16 next read 49 discount,
49 shipdate and 48 quantity dictionaries separately. Quantity, extended
price and discount are adjacent. They came together in 38 groups and
separately in 11, accounting for the other 22 reads. At one partition
the split happened in 39 groups. The largest Q6 read was under 0.8 MB
(core cap 8 MiB). The same split affects Q12 dates, Q19 shipping columns
and Q1 shipdate. Q12 sometimes bridges the shipinstruct gap at extra
byte cost. Concurrency changes which requests meet. The core requests
dictionary evidence, filter and output at different stages, and all
partitions share one scan. No host scheduling change. Tracing itself
changes scheduling, so process counts vary from overall-tpch.txt.

## Checks

NextTable accepts only Parquet and Vortex. It rejected a real DuckDB
database with a 116-byte WAL before opening. No DuckDB path to patch here.
The separate scandal-next-compare uses the format's wal_paths and
ensure_checkpointed, which allow empty logs unlike suspects.md.

Before the fix footer_statistics_across_files got Absent for 3637 nulls.
The float case first got Absent for a proven maximum of 3.
All nine crate tests passed. All three engines agreed on 22 TPC-H and
18 ClickBench results at both 1 and 16 partitions, including warm-ups.
Used Ohm release with defaults disabled after custom-labels refused
sharing, LTO off and 16 codegen units. git diff --check passed.
No Vortex workloads, workspace suite, Loom or standalone format suites.
