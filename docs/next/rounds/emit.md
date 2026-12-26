# Aggregate visibility in Next
Audit at 2fc2f206, eight workers, 10M hits C0–42 and SF1 T1–22. Paths below start in crates/.
Counts are queries losing their last eligible scan reduction, per format, with defaults. A final host merge is expected.
F = scandal-next-datafusion/src, A = scandal-datafusion/src/rules/aggregate, D = scandal-duckdb/cpp, R = scandal-duckdb/adapter/src.
Zero applies to every gate in that row. The three extra Parquet examples below are outside the denominator.

| Baseline source and lines | Held back / 65 | Reason and current treatment |
|---|---|---|
| F/lib.rs 36–44, D/vortex_duckdb.cpp 80–84 | 0 | Explicit aggregate opt-out or no registered rule. Both enabled by default. |
| F/table.rs 88–121, F/exec.rs 192–194, A/lowering.rs 56–76,115 | 0 | Position, fetch or residual blanket veto. Bind the position as a lazy UInt64 field, take the input slice and translate exact physical predicates. |
| A/lowering.rs 62–115,139–173 | 15 F | A join or subquery changes input multiplicity in T2–5,7–14,16,19,21. No scan-local aggregate remains. |
| A/lowering.rs 62–115,139–173 | 0 | Hash distribution, volatile or unbound projections, non-hint dynamic predicates, another reduction or expansion and arbitrary operators cannot simply disappear. |
| A/mod.rs 89–107,169–219,296–388, A/grouped.rs 25–52,116–164 | 0 | FILTER, fetched states, grouping sets/null padding, ordered or partitioned output, empty aggregate, mismatched partial/final mode, consumer or schema. Preserve the merge contract. |
| A/grouped.rs 65–90,167, A/lowering.rs 248–269, A/mod.rs 201–218 | 2 F | C9,22 needed grouped distinct state. Add local keys and export singleton lists, empty on NULL. Scalar Int64 streaming still requires compatible companions. |
| A/lowering.rs 242–615, F/exec.rs 183, scandal-datafusion/src/exec/aggregate/mod.rs 436 | 0 | Ordered/IGNORE NULLS, wrong arity, NULL count literal, unknown function, unsupported expression, state or type, lossy cast or decimal sums without an exact bound ≤10B rows. DISTINCT now accepts expressions. |
| D/rules/aggregate.cpp 19–78, D/rules/grouped_aggregate.cpp 32–57 | 18 D | Same 15 as F plus T17,20,22. DuckDB puts semi or mark joins below those reductions. |
| D/rules/aggregate.cpp 19–78, D/rules/grouped_aggregate.cpp 32–57, D/rules/distinct.cpp 17–99 | 0 | Only direct GET or one projection. Now inline projection chains, constant slices and exact filters. DISTINCT ON, ordering, ambiguous slots and correlation still have host semantics. |
| D/table_function.cpp 61–76,120–150,162–186, D/rules/binding_remap.cpp 47–97 | 0 | Wrong reader, absent bind, dynamic or multi-column filters, virtual/partition or nested slots, sample, ordinality, reordered groups, volatile or unresolved refs. Empty count slot is safe. |
| D/vortex_duckdb.cpp 77–92, D/rules/grouped_aggregate.cpp 183–206 | 2 D | C9,22 split into CTE readers before the hook. Rewrite mixed counts before that split, including literal VARCHAR casts. DuckDB merges on original keys. |
| D/rules/aggregate.cpp 79–134, D/rules/grouped_aggregate.cpp 139–167,178–325 | 0 | Nontrivial grouping sets, grouping functions, FILTER, ordering, state export, non-builtins, wrong arity, DISTINCT except count, unsupported overloads. Now also handle scalar expressions and grouped BIGINT sums. |
| R/table_function/aggregate.rs 31–169, R/table_function/grouped.rs 112–246, R/convert/expr/aggregate.rs 96–110, R/convert/scalar.rs 69–82 | 0 | Existing emit, missing fields, physical or state type mismatch, unsupported nested export, float MIN NaN order, list comparison, FIRST retaining NULL, narrowing or unconverted required filter. |
| A/grouped.rs 76–84, R/table_function/grouped.rs 143–155, R/convert/expr/functions.rs 248–281 | 1 each | C28 uses host regexp replacement. Exact pattern and replacement semantics must match before grouping. |

C19,23–26 contain no reductions. F folds C0 and C6 from metadata (F/exec.rs 325, then DataFusion). Queries with a scan reduction rose from 40 to 42 in F and 39 to 41 in D on each format.
Both hosts matched native on three extra Parquet queries over hits with one worker.
- SUM(AdvEngineID), MAX(AdvEngineID), COUNT(*) over LIMIT 80003 moved into the scan.
- RegionID, COUNT(*) grouped over LIMIT 40003 moved into the scan. Without ORDER BY different parallel prefixes are legal.
- COUNT(*) over AdvEngineID <> 0 LIMIT 1001 stays above the scan. Counting the physical prefix would give the wrong input.

DuckDB also gained SUM(RegionID + AdvEngineID), SUM(UserID) by RegionID and scalar COUNT(DISTINCT SearchPhrase) beside SUM and COUNT.
DuckDB exposes its unnamed virtual address only to deferred fetch (scandal-duckdb/adapter/cpp/table_scan.cpp 185–189,485–492). A real file_row_number now wins name lookup (R/convert/expr/mod.rs 232).
F accepts original addresses across projected filters and converts DISTINCT expressions into local keys. Volatile expressions and untranslatable rechecks still consume columns.

On Vortex, DuckDB C9 went from 10M input rows to 1,782,685 partials. C22 went from 1,091 rows to 1,090 partials. Bytes handed to DuckDB grew from 287 to 342 MB. Both stay pushed.

## Planner contract
Both hosts use `needs_survivor_limit` for caps on filtered or sparse input (F/exec/reduce.rs and R/table_function/mod.rs).
scandal-next/src/query.rs 79 forbids a cap on aggregates because scan.rs 856–865 counts outputs. Apply OFFSET/LIMIT after deletes and exact filters, before any state or zone contribution, shared across workers.
An advisory bound alone cannot discharge a host residual. Carry its referenced columns through selection, run an exact host predicate on candidates and return a mask before reducing.
A host-only measure such as MEDIAN still needs the raw input. Emit has one output shape. Joining independent scans would duplicate reads and may choose different limited rows.
A shared selection with both raw and partial outputs would need snapshot identity, null-safe key joins and empty scalar semantics.

## Vortex and checks
C25 F reads 87 vs native 42 at 28.33 MB. File trace shows 81 vs 38, same pages. Native combines dictionary and code ranges. Coalesce ready adjacent ranges in the replacement planner.
C19 D misses after a 19,916-byte map and 19 of 25 dictionaries, no codes. Both make 20 reads, 9,633,920 vs native 15,170,648 bytes.
Native-width code bounds widen one maximum. Primitive integer equality misses avoid the entry bitmap. Hits still check validity.
Five alternating quiet.sh rounds, three repetitions each, Ohm 1.100.0-18 both sides, defaults and LTO off, 16 codegen units. Median CPU fell 11% F C25 and 23% D C19. No scheduler changes.
All 260 native comparisons matched (D typed with float tolerance, F sorted with rounded doubles). Host checks covered 27 F tests and four D tests.
Next passed 277 tests, with the existing D23 and ordered lookahead tests ignored. All 2,000 generated cases passed.
Earlier [aggregate CPU results](aggregate-cpu.csv) used different C numbering. Current plans, counts, paired runs and traces live in /mnt/nvme/sn/bench/share/visibility.

## Checks after the aggregate review

The four DuckDB checks above covered selected targets. DuckDB has its own Cargo workspace. The root check skips that workspace, and the selected targets and 260 SQL comparisons missed the failures in `table_scan_multi_file`. From the worktree root run `bash target/duck.sh` with its working directory set to this checkout, or run the following and check Cargo's exit status. The trunk script ends with a count of passing test binaries, which can succeed even when Cargo failed.

```sh
(
  set -eu
  test -x "${RUSTUP_HOME:-$HOME/.rustup}/toolchains/ohm/bin/rustc"
  . /mnt/nvme/sn/ohm-env.sh
  export CARGO_TARGET_DIR="$PWD/target"
  export CARGO_BUILD_JOBS=6
  export DUCKDB_BIN=/tmp/duckdb-cli/duckdb
  cd crates/scandal-duckdb
  cargo +ohm -Zohm-defaults=no test --workspace --no-fail-fast --profile ci
)
```

Run `cargo +ohm -Zohm-defaults=no test --profile ci -p scandal-next-datafusion` in the same environment from the root. Both suites include `aggregate_review`. The generated queries now compare SQL text after rounding SUM and AVG to cents. Unrounded floating results still use 13 significant digits. Cases 5000–9999 use seeds 100–199.

### Reduction and host arithmetic

The original scalar rewrite appended expression columns and saved their ordinals as if they were ordinary column aggregates. Replay used a different set of overload checks and could reject the same SUM. Both paths now bind the serialized description of the physical schema, keys, measures and input slice. The description keeps the input expression or physical ordinal with each measure. A scalar bind builds the temporary columns from those expressions. Old aggregate bindings need replanning. BIGINT SUM and SUM_NO_OVERFLOW already had the correct grouped plan. Their test now requires `wide_sum` and still compares the values, including totals above i64 and NULL groups.

DuckDB decimal AVG keeps the unscaled sum and count through the merge. In this DuckDB build the scale factor is a DOUBLE and enters the denominator with the count. The wide overload divides in long double before returning DOUBLE. The small overload divides in double. DataFusion receives its own count and sum state and performs the final division. The exact comparisons use scalar and grouped AVG across all 779 precision and scale combinations up to DECIMAL(38,38), signed integers and doubles.

DataFusion's decimal accumulator keeps the low bits at its physical width. A precision-checking cast used to reject partial sums before they could cancel. Case 4972 exercises cancellation through DISTINCT, 752 exercises wrapping and 1484 exercises a 39-digit product that still fits i128. New cases 7184, 7185, 9834 and 9835 exposed the same product issue as 1484 before the fix, in both scalar and grouped SUM. All now match.

Finding 4 remains open. DuckDB can raise on an overflowing HUGEINT prefix even when the wider scan state returns the exact representable total after cancellation.

### File revisions

A pinned local descriptor sees in-place writes. DuckDB's handle metadata omits inode change time. On Unix the Next plan cache checks change time for an authorized local handle. It only accepts a path stat with the same device and inode. DataFusion checks open descriptors against the footer revision at planning, scan start and completion, including change time on Unix.

Neither host gets a signal when the last read of an individual file completes. `Progress::Done` covers the entire scan and may never be polled after a LIMIT. The precise rule needs the new engine's per-object scope (D67, D77, D79). Record the revision with the open handle before loading the footer. When the last region that can request bytes closes and its last outstanding read lands, have the host recheck that handle once before accepting completion. A metadata-only scope checks at close. Send any difference through the scan's failure path with the path of the file. DuckDB needs change time on the handle for this check even when mtime was restored.

### Verification

- The adapted `bash target/duck.sh` returned Cargo's status. All 12 targets passed, with 379 tests passing and three existing ignores (two S3 cases and host qualification).
- The full DataFusion host suite passed. After splitting the AVG and wrapping regressions and adding the smaller signed integers, I reran all host tests except the unchanged generator. All 30 of those passed.
- Seeds 100–199 produced zero mismatches in 5,000 cases per host. DuckDB had 133 pairs of errors and DataFusion had 82. Those compare error status only. DataFusion showed aggregate emission in 3,751 plans. Totals include host fallbacks and metadata answers.
- All 260 native comparisons matched across both hosts and formats. Each ran 22 TPC-H and 43 ClickBench queries on Parquet and Vortex. I used Ohm release builds of the comparison runners with timing removed, preserving DuckDB's typed checks and DataFusion's sorted comparison with rounded doubles.
