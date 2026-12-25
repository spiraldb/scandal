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

## Paired scan study

One quiet.sh session, one worker pinned to CPU 8 on node 1 with local memory and D13 trimming off.
Stock 1.100.0 release, LTO off, 16 codegen units. Each case ran once per version,
alternating which went first. Both use the same compare host and `--engine new --workers 1 --io 0 --check`.
Condition time sums thread CPU in zone proof, dictionary and exact filter calls, excluding nested calls.
Probes were confined to copies under target. Every row count and hash matched.
Arrows run from 67acab56 to the merge. A single pair cannot establish a speed change.

| Case | Rows | Reads | Bytes | Condition CPU (ms) |
| --- | ---: | ---: | ---: | ---: |
| one | 1,665,073 | 108 | 41,410,551 | 28.012 → 24.001 |
| q6 | 114,160 | 224 | 48,581,835 | 30.212 → 27.441 |
| q1 | 5,916,591 | 108 | 52,756,993 | 26.698 → 26.104 |
| li_full | 6,001,215 | 148 | 43,981,998 | 0.000 |
| li_point | 1 | 6 | 1,066,758 | 0.432 → 0.474 |
| cb_range | 10,000 | 10 | 677,590 | 0.729 → 0.674 |
| cb_user | 100 | 318 | 6,777,176 | 11.125 → 11.715 |
| cb_like | 2,500,000 | 21 | 16,895,481 | 181.290 → 176.682 |
| cb_full | 10,000,000 | 30 | 22,345,331 | 0.000 |
| hits_counter | 406,063 | 22 | 19,109,849 | 2.355 → 2.306 |
| hits_counter.p | 722,688 | 71 | 22,300,610 | 6.013 → 6.638 |
| hits_user | 3 | 6 | 1,859,429 | 2.832 → 2.862 |
| hits_user.p | 3 | 42 → 24 | 5,813,227 → 5,670,205 | 5.361 → 6.362 |
| hits_like | 95 | 18 | 19,976,111 | 16.458 → 16.533 |
| hits_like.p | 429 | 74 | 92,579,979 | 137.634 → 114.725 |
| hits_phrase | 69,354 | 19 | 2,407,308 | 1.022 → 1.074 |
| hits_phrase.p | 952,934 | 74 | 30,840,148 | 13.676 → 13.307 |
| hits_adv | 14,174 | 19 | 1,140,558 | 3.720 → 3.397 |
| hits_adv.p | 23,022 | 99 | 1,965,808 | 10.581 → 10.768 |
| hits_full | 1,000,000 | 37 → 36 | 27,601,853 → 27,634,018 | 0.000 |
| hits_full.p | 4,000,000 | 100 → 102 | 122,590,944 → 122,573,517 | 0.000 |
| Total | 33,395,905 | 1,554 → 1,537 | 582,679,537 → 582,551,253 | 478.151 → 445.065 |

Zone CPU was 13.413 → 13.067 ms.
Dictionary CPU was 6.213 → 8.186 ms.
Exact filter CPU was 458.525 → 423.812 ms.
Dictionary calls went from 81 to 94.

The paged user lookup saved 18 reads and 143,022 bytes while spending 1.001 ms more on conditions.
The two full hits scans shifted by one and two reads in opposite directions. Neither evaluated a
condition. The largest CPU difference was in the paged LIKE filter, down 22.909 ms in this pair.
