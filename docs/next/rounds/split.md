# D58 · splitting filters and outputs

Each cell counts **F/O/I/S** unique parts on dictionary values, keyed by field and rebound ExprId.
F and O are infallible computations for filters and outputs (including keys and measure inputs).
I counts identity gathers. S counts potentially fallible computations restricted to selected codes.
A shared part counts at first use, filters first. Code reads and residual operations are excluded.
These are opportunities before D62 prices them. No sharing decision or data access is involved.

| ClickBench | F/O/I/S | ClickBench | F/O/I/S | TPC-H | F/O/I/S |
|---:|:---|---:|:---|---:|:---|
| 1 | 0/0/0/0 | 23 | 3/0/4/0 | 1 | 1/0/5/2 |
| 2 | 1/0/0/0 | 24 | 1/0/105/0 | 2 | 3/0/16/0 |
| 3 | 0/0/2/0 | 25 | 1/0/2/0 | 3 | 3/0/7/1 |
| 4 | 0/0/1/0 | 26 | 1/0/1/0 | 4 | 1/0/5/0 |
| 5 | 0/0/1/0 | 27 | 1/0/2/0 | 5 | 2/0/13/1 |
| 6 | 0/0/1/0 | 28 | 1/1/1/0 | 6 | 3/0/2/0 |
| 7 | 0/0/1/0 | 29 | 1/1/1/0 | 7 | 5/0/14/1 |
| 8 | 1/0/1/0 | 30 | 0/0/1/89 | 8 | 3/0/17/1 |
| 9 | 0/0/2/0 | 31 | 1/0/4/0 | 9 | 1/0/15/1 |
| 10 | 0/0/4/0 | 32 | 1/0/4/0 | 10 | 2/0/13/1 |
| 11 | 1/0/2/0 | 33 | 0/0/4/0 | 11 | 1/0/7/0 |
| 12 | 1/0/3/0 | 34 | 0/0/1/0 | 12 | 2/2/6/0 |
| 13 | 1/0/1/0 | 35 | 0/0/1/0 | 13 | 1/0/3/0 |
| 14 | 1/0/2/0 | 36 | 0/0/1/3 | 14 | 1/1/3/1 |
| 15 | 1/0/2/0 | 37 | 5/0/1/0 | 15 | 1/0/6/1 |
| 16 | 0/0/1/0 | 38 | 5/0/1/0 | 16 | 4/0/7/0 |
| 17 | 0/0/2/0 | 39 | 5/0/1/0 | 17 | 2/0/4/0 |
| 18 | 0/0/2/0 | 40 | 3/2/5/0 | 18 | 0/0/8/0 |
| 19 | 0/0/3/0 | 41 | 5/0/2/0 | 19 | 18/0/3/1 |
| 20 | 1/0/1/0 | 42 | 5/0/2/0 | 20 | 3/0/12/0 |
| 21 | 1/0/0/0 | 43 | 4/0/1/0 | 21 | 2/0/15/0 |
| 22 | 2/0/2/0 |  |  | 22 | 1/0/4/0 |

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

Keep one `Expressions` per query. Split once per visited node. Reuse the Concat template on each
intersecting child. List needs offsets at child 0, elements at 1 and optional validity at 2.
The host must identify deterministic row-local calls because Vortex signatures omit volatility.
Resolve residual references under their written guards before mapping selections to entries.
An invalid struct or null code demands the original expression on a typed null.

Ohm checks passed for 20,000 nested cases (489 matched errors), four focused tests and 2,000
`generated_cases` seeds with `-Zohm-defaults=no` for custom-labels. Divan ran all 65 cases in debug.
