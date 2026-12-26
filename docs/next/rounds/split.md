# D58 · splitting filters and outputs

Each cell counts **F/O/I** unique parts on dictionary values, keyed by field and rebound ExprId.
F and O are computations for filters and outputs (including keys and measure inputs).
I counts identity gathers. Potentially failing parts now count with their consumer.
A shared part counts at first use, filters first. Code reads and residual operations are excluded.
These are opportunities before D62 prices them. No sharing decision or data access is involved.

| ClickBench | F/O/I | ClickBench | F/O/I | TPC-H | F/O/I |
|---:|:---|---:|:---|---:|:---|
| 1 | 0/0/0 | 23 | 3/0/4 | 1 | 1/2/5 |
| 2 | 1/0/0 | 24 | 1/0/105 | 2 | 3/0/16 |
| 3 | 0/0/2 | 25 | 1/0/2 | 3 | 3/1/7 |
| 4 | 0/0/1 | 26 | 1/0/1 | 4 | 1/0/5 |
| 5 | 0/0/1 | 27 | 1/0/2 | 5 | 2/1/13 |
| 6 | 0/0/1 | 28 | 1/1/1 | 6 | 3/0/2 |
| 7 | 0/0/1 | 29 | 1/1/1 | 7 | 5/1/14 |
| 8 | 1/0/1 | 30 | 0/89/1 | 8 | 3/1/17 |
| 9 | 0/0/2 | 31 | 1/0/4 | 9 | 1/1/15 |
| 10 | 0/0/4 | 32 | 1/0/4 | 10 | 2/1/13 |
| 11 | 1/0/2 | 33 | 0/0/4 | 11 | 1/0/7 |
| 12 | 1/0/3 | 34 | 0/0/1 | 12 | 2/2/6 |
| 13 | 1/0/1 | 35 | 0/0/1 | 13 | 1/0/3 |
| 14 | 1/0/2 | 36 | 0/3/1 | 14 | 1/2/3 |
| 15 | 1/0/2 | 37 | 5/0/1 | 15 | 1/1/6 |
| 16 | 0/0/1 | 38 | 5/0/1 | 16 | 4/0/7 |
| 17 | 0/0/2 | 39 | 5/0/1 | 17 | 2/0/4 |
| 18 | 0/0/2 | 40 | 3/2/5 | 18 | 0/0/8 |
| 19 | 0/0/3 | 41 | 5/0/2 | 19 | 18/1/3 |
| 20 | 1/0/1 | 42 | 5/0/2 | 20 | 3/0/12 |
| 21 | 1/0/0 | 43 | 4/0/1 | 21 | 2/0/15 |
| 22 | 2/0/2 |  |  | 22 | 1/0/4 |

## Reproduce

From the workspace root with the round's Ohm environment, run
`cargo +ohm -Zscript crates/scandal-next/src/split/bench.rs --test`.
Replace `--test` with `--bench` for Divan. Only splitting a query at the struct and its
referenced dictionaries runs inside each iteration. Parsing, binding and interval fusion happen once.
The standalone script keeps the crate manifest unchanged.

The fixture reads `benchmarks/sql/clickbench_queries.sql` and
`crates/scandal-next-datafusion/examples/queries/tpch.sql`. It models one logical struct per suite
(105 fields for hits), all fields dictionary-coded, ClickBench integers as i64,
TPC-H numbers as f64 and dates as strings.
Join keys and arguments of host operations (regex, time extraction, truncation, substring)
are outputs. Mixed OR stays intact. Subqueries share the field namespace, qualified for aliases.
Counts describe this schema and binding model. Actual host conversion and file encodings can differ.

## Integration

Keep one `Expressions` per query. Give `Expressions::conjuncts` the original required and
advisory filters before calling `split` on individual terms in order. Use `split` directly
for outputs, keys, measures and unnest expressions. Repeat for parts at visited children.
Reuse the Concat template on each intersecting child.

## Pieces review, before changes

All three findings reproduced with the Ohm library tests filtered by `review_`.

- 2. No List arm exists in Shape. Given only offsets 0 and 4, the old splitter returned length 4 for a view of length 2. It had no way to supply the sizes.
- 3. With the host marking Not volatile, the recommended preprocessing accepted one term for two identical calls joined by AND.
- 4. With nullable codes over nonnullable i32, the test interpreter raised `Cannot cast AllInvalid to NonNullable` instead of returning 42 from CASE on a missing code.

### 2. List contract for plan.rs

`Shape` currently offers Dict, Struct, Concat, Leaf, Packed and Unopened. A leaf returning
whole lists stays a leaf. Splitting needs a List shape with the following child plans.

| Index | Child | Coordinates |
|---|---|---|
| 0 | offsets | N + 1 integer boundaries, or N starts with sizes |
| 1 | elements | independent element domain with the list's element type |
| 2 | validity | N nonnullable booleans for a nullable list |
| 3 | sizes | optional N integer lengths, including for overlapping or unordered views |

The plan constructor should validate the child types and counts. Given named plan fields,
the missing arm in `Node::from` is
`Shape::List { offsets, sizes, .. } => Self::list(offsets, sizes.as_deref())`.
`Node::list` borrows just the two mapping types. `Child::list_index` routes parts even
when validity is absent. Length needs sizes alone for views, otherwise adjacent boundaries,
plus validity where present. Only element work crosses domains. The test uses real ColumnPlan
children and the recipe, without inventing a parent shape. End-to-end list scans still await
the plan change and frontier wiring.

### 3. Host boundary

DataFusion 56 compares the scalar UDF signature's volatility to `Volatility::Volatile`
in `ScalarFunctionExpr::is_volatile_node`. The physical tree check protects
`scandal-datafusion/src/exec/project.rs`, opaque expressions and dynamic filters.
The ordinary filter route in `expr/mod.rs` calls Vortex's converter. There is no universal
volatility gate there. At the pinned Vortex revision, `test_row_index_conversion_and_raw_projection`
in `vortex-datafusion/src/convert/exprs/tests.rs` explicitly checks that the row index
is volatile and convertible. This is a scan-dependent leaf, distinct from a random UDF.

[DuckDB's bound function](https://github.com/duckdb/duckdb/blob/main/src/planner/expression/bound_function_expression.cpp)
checks `FunctionStability::VOLATILE`, lambdas and children. The unnest rule calls
`IsVolatile()`. The general adapter in `scandal-duckdb/adapter/src/convert/expr/functions.rs`
recognizes names and operand shapes. It has no conversion for random(), but it does not
carry stability into the resulting Vortex function. Hosts must check original calls before
lowering loses identity and mark only deterministic row-local conversions safe.

Both splitter entry points use the same recursive check, including bound list lambdas
and the built-in row index. A rejection leaves the whole expression with the host before
partitioning, interning or deduplication. Interning is private. The regression supplies
a host classification for Not and checks both filter classes and the pure control.
Bridge conclusions come from source inspection. No host binaries or bridge tests were run.

### 4. Guarded null

The review correctly identified a failure in the test interpreter. The same case already
passed through recipes before changes, including the demanded error. Removed the interpreter's
eager path and the splitter’s per-part fallibility flag. See [recipes](recipes.md).

### Verification

Ohm passed all 20 split and recipe tests, including 20,000 nested seeds with 489 matching
division errors and 20,000 dictionary cases. The debug Divan script ran all 65 queries
with `--test` and produced the counts above. The separate `scandal` generated execution
suite passed seeds 0 through 1,999 in 6,250 executions with `-Zohm-defaults=no`.
No performance measurements or full workspace run.
