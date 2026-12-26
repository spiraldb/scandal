# Binding a table on the seam

Tested against 2ca967ec. The file switch.md was absent from the seam checkout.
The design read here is the version in commit 042828c8.

A bind has one scheduling position and one result. Each required cell has a
declaration in a sealed scope. Arguments retain their declared order across
both types of input and later byte requests. A hint never enters the scope.
Serial runs this frontier in a test. It issues separate holes, so the hosts
use the core's adjacent-range joining and bank instead. One worker drives
the frontier. Both turns and completions supply reads. Blocking readers
belong to this bind and return before it ends. A lone read runs inline.

DataFusion allows eight reads, the same count as its scan host. DuckDB
allows MAX_READ_TASKS and retains the file handles used for binding.
The handle index distinguishes repeated opens of a path within the bind.
The bank and scope are private to the bind.

| Request | Original reads | Original bytes | Seam reads | Seam bytes |
|---|---:|---:|---:|---:|
| Two adjacent needs and a gap before the last byte | 1 | 7 | 2 | 5 |
| Three stages with overlapping ranges | 3 | 9 | 2 | 5 |

The nine-file test holds two of three slots until the fourth read starts.
It verifies peak concurrency, nine calls and file order. All six initial
tests failed on the former loop, as did the DataFusion filename check.
Those seven and the Serial test passed after the change. The original
scandal-next library had 424 passing tests and one ignore.

## Scope and verification

The hosts now use the seam for bind. The old entry points still have callers
outside the files assigned to step 2. Removing them in the checkout would
break the build. The separate patch in `/mnt/nvme/sn/tmp/ng-load-retire.patch`
removes the load task, claim, methods and state in scan.rs and migrates all
direct callers, including resident statistics. It passes `git apply --check`.
It is based on 2ca967ec, before the other worker moves resident statistics.
No edits to those files were made here.

The engine library passed 431 tests with one ignored. DataFusion passed 24
tests. The DuckDB adapter passed 206 tests with the static test harness.
The DuckDB extension suite could not build. The base uses `Canonical`
without importing it in scandal-vortex/src/format/zone_table.rs at lines
638 and 901. The generated execution check passed 2,000 seeds and 6,250
executions with no skips. No performance comparison was run.

For the changes outside the assigned files, rustc +ohm took test sources
on standard input with dependencies from the same ci profile. The proposed
scan.rs and host tests passed 18 focused tests together. The six other
reader test and example targets and the new side of the comparison harness
type-checked. Separate in-memory checks passed Iceberg's eight snapshot
tests with manifest buffers loaded together through the seam and Lance's
five table tests with its manifest parsed by a cell. The Arrow check used
12 differential seeds and handed the bound plan to the audit via a ready
cell. The other reader checks also set SCANDAL_CASE_COUNT to 12 where
supported.

| Suite | Passed in checkout | Passed with the seam in memory |
|---|---:|---:|
| Arrow | 17 | 13 |
| DuckDB reader | 11 | 8 |
| Lance reader | 12 | 8 |
| Parquet | 45 | 16 |
| Vortex | 14 | 13 |
| Iceberg | 8 | 8 |
| Lance table | 5 | 5 |
| List | 12 | |

The in-memory runs used the differential or table tests, not every target.
The checkout Arrow differential ran all 2,000 seeds. Three Parquet and
two Vortex tests were ignored by their suites. The unrelated engine
integration run was stopped during the address scaling test. No conclusion
about scaling is drawn here.
