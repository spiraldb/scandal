# Integration of directories, nested structs, live memory and the reader fixes

Branch `ngates/sn-integrate`. It has `sn-directory` (f3d5bd17), `sn-nested` (f87b4aba), `scandal-next` (5973a55c) and `sn-readerfix` (1895c889). It has none of hostapi, groups, identity and keys.

## Where two branches meant different things

- **One struct constructor.** `Plan::structure(rows, dtype, fields, validity, deletes)`. Validity may be on any struct. Deletes are only for the struct that holds whole rows, and a scan that finds them below a struct field fails.
- **What the ledger learns above the struct level.** Row counts there are addresses, not rows. Evidence still earns or loses patience there, because the number of rows it decides is exact when it is zero. Expected shares are learned only where the row count is exact: at a struct and below.
- **Deletes and evidence on one node.** Rows that are deleted do not count as tested by the evidence of the same struct.
- **Refinement.** `Visit::refined` keeps the cell it came from, so its weight stays charged. Only a node without a shape and above the struct level may turn out to have fewer rows. The type must stay the same at every level.
- **Dividing a struct between workers.** `Cursor::divide` works in nested structs that a column has already gone down. It declines at a nested struct that nobody has opened, and at a leaf that is not at the depth of its column. The descent then reports the malformed plan.
- **Bound on memory in the oracle.** The metadata of two files, not one, if there are several: that of the file before makes way only when the next has arrived. Only files without rows show this.

## Points checked

- **2^40 addresses for each file.** By reading, no arithmetic breaks. `divide` runs only inside opened structs, where row counts are true and at most 2^18 rows are kept. `split` saturates and `region_rows` clamps. The oracle covers this layout with and without a catalog, with empty files, and with files that have fewer rows than announced.
- **Both forms of evaluation on nested fields.** In 3,000 oracle cases, conditions that take a nested field or a validity were evaluated 13,431 times on survivors and 45,958 times on whole columns, 6,764 of these on more rows than were open. Counted with a temporary print, before live memory and the reader fixes were merged.
- **Loom.** The model of a whole scan runs on a thread with 1 MiB of stack, because a step does not fit Loom's main thread in an unoptimized build. It explores six interleavings.

Footers opened by an ordered `LIMIT 10`, in virtual time. One worker, or a fixed window of zero, opens the least that is possible, or one more.

| Filter | Least | 8 workers, local | 8 workers, object store |
|---|---|---|---|
| none | 1 | 9 to 10 | 34 |
| 1 in 1000 | 71 | 74 to 79 | 96 |

## Open

- **An ordered limit without a filter opens 34 footers on slow links with 8 workers.** Each explorer takes its share of what is left of the target, and the target is about two round trips of bytes. This saves some time (51 against 61 ms virtual on the object profile), but one worker is faster (35 ms). The branch measured 8 before the mandatory link estimate.
- **Admission above structs multiplies by the announced rows.** For a file of a directory that is 2^40, so its evidence always looks worth reading. Only patience stops it.
- **Nullable roots.** The plan can express them through validity, but `Scan::open` refuses them. Only the naive reader and the proofs are tested with them.

## Run

On the merge of all four branches, all passing:

- `scandal-next`: 73 unit tests, 5 address tests, 8 simulator tests. `a_chunk_that_describes_itself` is ignored (D23).
- Oracle, seeds 0 to 19,999: 20,000 simulated and 20,000 threaded cases.
- Loom: 7 models of `scandal-next`. The 8 of `scandal` ran before live memory and the reader fixes were merged, and these do not touch that crate.
- All tests of the Parquet, Vortex, DuckDB and Lance readers, the comparison, the DataFusion host, `scandal-duckdb-format` and `scandal-parquet`, but for those marked as measurements.

Not run: the studies of lookahead, links, lookups, refinement and wide filters, `resident_scaling`, wall times, formatting, Clippy and the tests of the whole workspace.
