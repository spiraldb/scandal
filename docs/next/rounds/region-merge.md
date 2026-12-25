# Merging stretches with the bound query

The merge base is b90160f5. The stretch side is 0f231e80 and the sealed plan side is 67acab56.
The plan checks immutable resident schemas at construction and lazy edges at descent.
The binder shares fields and reconstruction across projection, exact predicates and dictionary trials.
One walk collects the interested evidence paths, including nullable ancestors. Measures reuse a
resident table or one fetched for a predicate. A measure never requests a table on its own.

A whole zone must be visible and proven to pass before any contribution is accepted.
An overlapping answer for the same measure is ignored. A cut preserves coverage on both sides,
with only the side containing the first row retaining the value. Residual selections use the
same ordered stretches as exact filtering. There is no combined snapshot of facts.

Generated execution passed 2,000 seeds in 6,250 executions.

## Line counts and scaling

Physical non-test Rust lines in `crates/scandal-next/src`, including comments and blanks.
The count follows `types.md`, skipping tests, the gated reader audit and their declarations.

| Base | Stretches | Sealed plan | Result |
| ---: | ---: | ---: | ---: |
| 6,754 | 6,736 | 7,102 | 7,084 |

The two changes from base were −18 and +348 lines. The merge adds 330.
The new regression combines two predicates and aggregate measures on a single field.
It checks one lookup of the delayed evidence, its reads and final contributions.

All four shapes in `tests::work::work_per_page` passed the growth check.
The counts of RowSet runs visited or copied match `types.md` at each size.

| Shape | 100 pages | 1,000 pages | 10,000 pages |
| --- | ---: | ---: | ---: |
| Pending | 13,702 | 137,002 | 1,370,006 |
| Disjoint | 1,998 | 19,998 | 199,996 |
| Five columns with speculation | 2,998 | 29,998 | 299,986 |
| Five columns waiting | 3,598 | 35,998 | 359,986 |

## Verification

Ohm, ci profile with opt-level 2 for scandal-next. Both oracles passed seeds 0–4,999.
The simulator reported repeated byte reads in 2,035 cases and repeated metadata parsing
in 596. On threads the counts were 0 and 743. Neither reported a waste counter mismatch.
The corresponding counts in the earlier saved stretch run were 2,042 and 616 on the
simulator, 0 and 742 on threads. These diagnostics are separate from correctness.
All three audit unit tests passed, including the refinement and sparse-delete cases.

All 316 enabled tests across the eleven `scandal-next*` packages passed with
`DUCKDB_BIN=/tmp/duckdb-cli/duckdb`. The 11 existing ignores cover nine studies,
late output refinement and bounded lookahead with empty projections.
All 17 core Loom models passed with the target-specific cfg and the CI log check.
The separate DuckDB extension workspace passed 362 tests (excluding a nested
subprocess rerun from the count). Two S3 tests and one host study were ignored.
