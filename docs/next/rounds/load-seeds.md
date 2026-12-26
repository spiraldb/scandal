# Reader differential cases after 6c6f877c

Replaying Lance seed 17 with the current generator. Loading through the seam
no longer consumes the scan driver's random draws. The written file is
constructed before loading, but the subsequent queries and read order change.

## Seed 17

The scan returned the wrong type before conversion to Arrow. Lance 2.2
wrote 20 dictionary pages of millisecond UTC timestamps and an all-null
decimal column. The first seven 1,000-row batches exposed unsigned 32-bit
dictionary codes. Evidence from the decimal column settled the filter while
the walk was inside the codes. The output-only walk resumed at that node
without its dictionary ancestor.

Only defer a walk at a logical field. Once inside a dictionary the walk
keeps its ancestors through refinement. Check each decoded run after its
dictionary lookups against the field bound at scan open. Use that same
type for chunked output, even when the first page uses another encoding.
A struct's physical column carries its validity. No change to the harness.

A three-row engine test reproduced the failure with integer entries and a
pending read for the codes. A ready cell completed before the second
column could prove the filter. With the fix the pending-read case returns
5, 8, 5. The first DuckDB run used diagnostic tracing before the fix and
was superseded by a fresh 500-case run.

## Verification

All builds used the worktree target, the shared Ohm environment, six build
jobs and cargo +ohm -Zohm-defaults=no test. Seeds start at zero.

- scandal-next --lib passed 429 tests. The existing empty-projection
  lookahead test is ignored. The self-describing chunk test passed.
- scandal generated_execution generated_cases passed 2,000 seeds and
  6,250 executions with zero skips.
- Parquet passed 500 single files and 500 directories.
- Arrow read differential passed its fixed 2,000 seeds.
- Lance matches_what_was_written passed 2,000 files including seed 17,
  with four queries and a full reader audit per file.
- Vortex matches_what_was_written passed 500 files.
- DuckDB matches_duckdb passed 500 files using /tmp/duckdb-cli/duckdb.
  No query or audit hit the unsupported Zstandard exception.
- Vortex nested_structs_match_the_existing_reader passed another 500 files.
  Cargo rejected two positional filters before running Vortex. Passing
  both filters to the test binary ran both suites.

No other differential failure occurred. No timing, formatting runs, Clippy,
or commits. No other test targets were run.
