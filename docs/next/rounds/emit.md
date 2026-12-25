# Emit

Next takes the shipped Project and Unnest outputs. DataFusion's ProjectEmit
binds each slot for either scan. An unsupported or volatile expression keeps
its inputs, even if an output alias shadows one. ScalarInputs exposes keys
and arguments embedded in a first aggregate. DataFusion still aggregates.
Direct projections use the execution-plan hook. Install
`scandal_next_datafusion::register_rules` for aggregate inputs and unnest.
DuckDB uses the same scalar and type callbacks, projection and unnest binding
for both scans. Its optimizer offers single-slot expressions such as strlen,
list length and supported casts. C29 uses Referer in several places so DuckDB
keeps strlen there. No query-specific rules.

Both hosts send parent predicates, element filters and mixed filters in their
own coordinates. Next uses the shipped decoded-list kernels, including null
handling and run-end repetition. LIMIT counts surviving elements. One decoded
parent batch expands at once, so high fanout can be expensive. This doesn't
yet split reads at offsets (D58) or add dictionary sharing (D62).

## Comparisons

Ohm 1.100.0-18, ci profile, unoptimized. Parquet ClickBench shards 0–9
(10M rows, repacked for DuckDB) and TPC-H SF1. Native, Next off and Next on
matched in each host on 43/43 and 22/22, 334 and 20,086 result rows per mode.
Used the suites' float tolerances and deterministic tie orders, including
C18, C22, C32, C33, C39 and C40 for DataFusion. C numbers start at 1 here.
DataFusion compare used 16 partitions and `--engines df,off,new --plan`.
DuckDB native suites used 8 threads and COMPARE_EMIT=1 with SCANDAL_BENCH_PHASES=1.
Off disables type_pushdown and scalar_fn_pushdown there. Neither suite unnests.

Only plans moving expressions are listed. Bytes sum encoded array nbytes
at the Next-to-host handoff before Arrow or DuckDB conversion. They include
shared buffers. CPU is whole-query process seconds on cores, paired within
each run. Interpret changes below 5% as level.

| Host | Moved into scan | Bytes off | Bytes on | CPU off | CPU on |
| --- | --- | ---: | ---: | ---: | ---: |
| DF C3 | AdvEngineID to i64, ResolutionWidth to f64 | 40000000 | 160000000 | 2.846 | 3.049 |
| DF C4 | UserID to f64 | 80000000 | 80000000 | 1.116 | 1.271 |
| DF C10 | same casts as C3 | 160000000 | 280000000 | 15.126 | 15.455 |
| DF C28 | URL byte length to i32 then f64 | 559427383 | 119992272 | 18.779 | 19.828 |
| DF C29 | Referer byte length to i32 then f64 | 611796106 | 681259490 | 120.934 | 121.189 |
| DF C30 | ResolutionWidth to i64 | 20000000 | 80000000 | 1.796 | 1.927 |
| DF C31 | IsRefresh to i64, ResolutionWidth to f64 | 13741330 | 30230926 | 12.523 | 12.538 |
| DF C32 | same casts as C31 | 21986128 | 38475724 | 13.857 | 14.063 |
| DF C33 | same casts as C31 | 160000000 | 280000000 | 39.859 | 39.696 |
| DF C40 | Referer if both engine and ad IDs are zero, else empty | 98107824 | 105913184 | 7.854 | 7.745 |
| DF Q6 | l_extendedprice × l_discount | 1826560 | 1826560 | 3.749 | 3.839 |
| DuckDB C28 | URL byte length to i64 | 1024993284 | 119992272 | 18.531 | 18.266 |

Three interleaved rounds, medians, except one paired rerun for DF C29.
DF C3, C4 and C30 were 7%, 14% and 7% slower. C28 cut bytes by 79% in
DataFusion and 88% in DuckDB. DF CPU rose 5.6%, DuckDB CPU was level.
C29 still needs raw Referer for regex and MIN, so the lengths add bytes.

## Aggregate handoff

Decoded aggregate states need no new evidence mechanism. For zone answers,
replace ZoneTable's ExactI64 and i64_stats in condition.rs with per-zone
ZoneStats plus an optional exact, overflow-free stored sum and non-null
witness. Use AggRequest::try_satisfy_from_zone_stats and partial_from_stored_sum
in Shared::answers only for whole visible zones proven to pass every filter.
In evidence.rs, sources should request answers only for ungrouped pure-field
inputs, by bound physical column. Keep the existing optional cell and
Shared::answers callback. Group keys and computed inputs still need rows.
In region/rows.rs change Stretch.answers to `Vec<(usize, Option<Scalar>)>`.
Rows::answer stores Some(partial) once at zone start, including typed SQL
NULL, and None on covered continuations. Return borrowed scalars from
partials and leave residual(slot) unchanged.

## Verification and size

Next core 231 passed, 11 ignored. Shipped core 1,151 passed, 23 ignored,
including a pass of generated_cases with SCANDAL_CASE_COUNT=2000.
DataFusion crates 177 passed, 1 ignored. DuckDB and adapter 356 passed,
3 ignored (excluding one nested rerun). SQL fixtures check plans and rows
for mixed projection, integer cast, filtered unnest and null or empty lists.
Host source excluding tests and examples, including new files, comments and
blanks, was DataFusion +397/−525 and DuckDB +103/−136. Including tests
and comparison tools, DataFusion +458/−541 and DuckDB +141/−145.
