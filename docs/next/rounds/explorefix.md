# Exploration fixes

The original random oracle made tables of at most 2,000 rows and groups of about 500. It rarely had any work left at a split. It put deletes only on files and row groups, so it never exercised visibility information stored with an omitted field or page.

## Reproduction

Before any production changes, the narrow library tests failed as follows.

* The two-worker split emitted 163,840 rows instead of 163,839. At index 65,536 the ID was 65,536 instead of 65,537.
* Optional division returned the error from pruned child 2.
* A projected codec requested a dictionary after a selective filter. At the scan's wait boundary the retained array had 1,000 values for one candidate.
* Two zero-cost samples caused the third sparse selection to choose Whole.
* After four futile answers a useful answer still skipped the next attempt. Four late filter completions set skip after renewal. Late evidence charged 100 tested rows to the new generation.
* Counting two groups with deletes stored on a column yielded 200 instead of 180. A nested delete covering all rows returned an empty success.

## Changes and checks

* Division tries one physical cut. It checks that the right side has a candidate, recognizes boundaries and skipped children from row ends, and declines an unsafe crossing. Ordinary descent reports required errors. The explorer count test passed with the retry loop and DIVIDE_LOOKS removed. It checks at least three simultaneous explorers, no reopens, exact row count and useful bytes.
* One Batch::wait compacts before any wait. A test assertion at the receiving end checks array lengths. The ledger ignores zero-duration rate samples, resets both backoff counters and checks the generation sampled before evaluating a filter or proof.
* Only Shape::Struct carries deletes. Visit rejects nested deletes before they can prune rows. DuckDB attaches the existing row-group cell there. The two-chunk count and proven-filter test now mixes resident and deferred deletes. Each scan returned 180 rows and read only the eight bytes for deferred deletes.
* The oracle varies group size up to a whole table, occasionally generates 8K to 128K rows, and stores group visibility with a random physical column. The reader lifts that metadata to the struct and slices file masks into group coordinates. The brute-force answer still uses the original deleted flags. A debug assertion compares each task end to its knowledge end, because struct deletes also narrow far knowledge and can mask the boundary mismatch in final output.

With the final generator, reverting the split return value to the next candidate alone failed 18 of 500 simulator seeds. Seed 18 gave task end 79 and knowledge end 78. Restoring the cut and reverting the delete API and lowering alone failed 10 of 100. Seed 15 returned 535 rows instead of 369, seed 10 emitted ineligible row 61. Both mutations were removed.

## Verification notes

The ten focused library tests passed together. The full library run passed 53 of 55. The known a_chunk_that_describes_itself failure read 160,000 bytes of output before the filter. The timing-based deletes_of_a_large_file_cost_the_same_per_row test measured a growth exponent of 1.53 against its 1.4 cutoff under concurrent load.

An intermediate generator also increased page padding to 300,000 bytes and allowed tiny groups in the largest tables. During the split mutation, seed 440 breached the simulator's peak-memory allowance (4,967,707 bytes with a largest group of 1,104,797). This was outside the two wrong-row checks. The final generator retains the original padding distribution and scales group sizes with table size. The memory check is unchanged.

SIM_SEED=0 SIM_CASES=20000, run separately with the exact oracle test names.

| Host | Passed | Reads | Failed-read cases | Cancellations | Cases with metadata parsed again |
| --- | ---: | ---: | ---: | ---: | ---: |
| Simulator | 20,000 | 598,650 | 557 | 1,501 | 5,559 |
| Threads | 20,000 | 628,849 | 521 | 1,542 | 6,081 |

The simulator recorded repeated bytes in 7,451 cases and no waste-counter mismatches where comparable. The tests include tiny memory budgets.

The isolated rerun of deletes_of_a_large_file_cost_the_same_per_row passed unchanged. The naive reader passed 300 generated cases. No formatting, Clippy, Loom, workspace-wide tests, release benchmarks or legacy generated_cases runs. No commits.

All three scandal-next-duckdb differential tests passed with SCANDAL_CASE_COUNT=8 and DUCKDB_BIN=/tmp/duckdb-cli/duckdb. Sharing custom-labels failed even after unsetting the two trust flags, so this run used cargo +ohm -Zohm-defaults=no with both flags unset. The engine tests used the default Ohm settings.
