# Joined4

Base 4907779b. The checkout also had two later joined3 report commits.
Trunk supplies common docs. The DataFusion device and scan validation
use the same revision, including Unix ctime for a rewrite with restored
mtime. The dictionary mask cache stores integer misses. Resumed walks
keep their gathers and every decoded run checks the bound column type.
Position reductions retain the delete plan and original row addresses.
Tests cover an earlier delete and a deleted last match together.

Local's shared handles own offer pins. Issue's park owns the cursor.
A one-slot test checks that offers stay with a cuttable slot.
Slice3 charges output on emit and prices indivisible decodes even for
sparse selections. Only live projected pages price a covered prefix.
The gap test checks both sides of slice3's smaller-neighbour bound
and counts six physical bytes for four wanted. Compressed Vortex
pages passed with both default and inline trees.

D95 prices the extent of surviving rows before sparse projection.
The shared-span case reads 4096 bytes once and skips the 32-byte
index. A lone projection reads the index and one 1024-byte page.
An index miss returns to the coarse route. The direct pack still
streams a covered prefix and can open a cut under pressure.
The author adapter reports Whole or Anywhere to the cut planner.

D97 lets idle workers help the queue. DataFusion's engine override
precedes host setup. The same revision guards both read paths at
start and completion. A revision change after output fails the scan
with the file still readable on both engines.

## Verification at 00c54b18

Ohm 1.100.0-18. Each merge passed its affected tests before commit.
Trunk included DuckDB aggregate bounds, review and table scans.
Author included Parquet format-differential and the API doctests.
After all six merges the following checks passed.

- Whole core with counts 169, without 159. Scan and Stepped 0–19,999.
- Parallel 917040000–917040999 at 2, 8 and 32 workers. Replayed
  190 seeds including the recorded cases on all three drivers at
  each width. The core suite also ran the original pre-linked cases.
- scandal-next 643 plus mixed 20,000 each with and without PAGES.
- generated_cases 2,000 seeds, 6,250 variants executed, zero skipped.
- Present and owner each passed DataFusion 34, DuckDB next:: 7
  and device 9.
- All 11 format, reader and list crates plus Tokio and the queue
  passed 293 tests including doctests. Vortex used join-counts.
- All 34 Loom models passed log checks (8 core, 17 planner,
  1 queue, 8 scandal).

One extra run failed. Parquet's ignored parent_filter_external_indexes
returned the expected row counts through id > 4094. List output read
6,825 bytes against 1,735 for id plus a 5,000-byte allowance. The
test stopped there. No threshold or scheduling change.
Other skips include the ignored empty-projection lookahead and Arrow
fixed-list checks, external data cases and measurement studies.
No timings, formatting runs or clippy. No onecpu or hostserial work.
