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
