# D50 plan review, starting at 05a90239

Before changes all seven review_ tests failed (Ohm ci).
1. An empty projection counted 2 rows despite one nested delete.
2. Projecting through a non-nullable struct accepted [false,true] validity.
3. Two 100-row resident groups with [100] returned 100 rows.
4. Three gets compared the same independently built schema three times.
5. Projecting s.b compared two independent schemas instead of one.
6. IS NOT NULL failed on a deliberately unreadable payload.
8. Two index vectors took 48 inline bytes vs 16 for counts, plus their buffers.
For 4/5 a test-only counter at the type check counted distinct StructFields allocations via names() addresses.

All seven passed after the fixes. A compile-fail test replaces the runtime nested-delete test.
Plan and ColumnPlan distinguish rows and fields through lazy and resident children and refinement.
Only group accepts deletes. Struct construction checks validity against nullability, type and extent.
Nullable structs without stored bits use fields::all_valid. A direct struct IS NOT NULL reads only validity.
Resident concat derives checked ends, checking every schema including empty files once.
DataFusion uses that concat for join, density and statistics. Field checks use the immediate parent's ordinal and name.
The binder records the two prefix lengths before required predicates and before advice.

7 left open. The merge simulator copies fields and evidence for a prefix. Reordering equal types
while retaining those callbacks can prune the wrong field. No shipped reader copies both callbacks.
Parquet projects through the same roots table, Iceberg maps constants and promotions and suppresses
statistics across domain changes, and Lance binds its own physical fields. A generic plan remap
would not replace those operations.

Timing harness under /mnt/nvme/sn/bench/plan. Stock 1.100.0 release, LTO off, 16 codegen units.
One worker, clock fixed at zero. 1,000 synthetic one-row files with independently built resident
1,000-i64 schemas, joined as in DataFusion. Open includes density and per-selected-column file
evidence visits (no statistics payload or DataFusion runtime), query binding and Scan::open.
Total includes draining the scan, checking width and 1,000 rows. No disk reads.

Ohm ci with defaults disabled and both trust variables unset after custom-labels refused sharing.
generated_cases passed 2,000 seeds (6,250 executions). First suite run found a simulator assumption.
same_seed_same_run and 213/300 naive cases indexed input 0 of an all-valid leaf without bytes.
The reference reader now decodes computed leaves directly and caches stored leaves by span as before.
The naive host supplies logical root nulls separately, so the toy file describes non-null physical rows.
The full sim target then passed. Both simulator and threaded oracles passed seeds 0–4,999 in batches of 500.
Seed 4524 hit the threaded timeout during the 18:11:57–18:14:28 UTC freeze. Reran 4,500–4,999 on both hosts.
All 279 enabled scandal-next* tests passed including doctests after the sim rerun.
DUCKDB_BIN=/tmp/duckdb-cli/duckdb. Did not run 11 ignored tests, Loom, formatting or clippy.
The two known ignored core requirements (late refinement and bounded empty-projection lookahead) remain open.
Non-test Rust vs 05a90239 is down 8 physical lines (246 added, 254 removed, excluding tests/).

One quiet.sh session 18:35:45–18:36:52 UTC, pinned to CPU 8, D13 trimming off.
Seven pairs per width, alternating AB/BA. Median ms 7a9d7ce3 → this tree.
Percentages are medians of within-pair changes, so they can differ from ratios of medians.

| Columns | Stage | CPU ms | Change | Elapsed ms | Change |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | open | 13.542 → 13.968 | +1.93% | 13.573 → 13.973 | +1.92% |
| 1 | scan | 51.395 → 38.081 | −25.77% | 51.438 → 38.116 | −25.71% |
| 1 | total | 64.974 → 52.059 | −19.76% | 65.011 → 52.076 | −19.82% |
| 1,000 | open | 31.622 → 32.221 | +1.95% | 31.630 → 32.241 | +1.95% |
| 1,000 | scan | 4139.647 → 3971.228 | −4.16% | 4141.344 → 3972.373 | −4.16% |
| 1,000 | total | 4171.134 → 4002.767 | −4.12% | 4172.839 → 4003.920 | −4.12% |

All 14 totals improved. Open alone is marginal, with individual pairs above 2% at both widths.
