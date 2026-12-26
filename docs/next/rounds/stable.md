# Stable expressions

Before the change at 9bcf0da9 a volatile UDF named try_variant_get passed conversion,
an IS NULL filter and the UNNEST projection splitter. Both DataFusion adapters now use
ExpressionConverter::try_convert before native or opaque lowering, including each split output.
The host still checks live filter snapshots and protects rewrites that duplicate expressions.

DuckDB's IsConsistent checks bound FunctionStability recursively at the expression class boundary.
Only CONSISTENT calls pass. CONSISTENT_WITHIN_QUERY can enter as a folded value only.
The standalone adapter/tests/stability.cpp test links cpp/expr.cpp with DuckDB 2.0.
Before the change a bound strlen passed with both unsafe stabilities and with SetFallible.

DuckDB exposes CanThrow. Rejecting whole trees on it lost 6 ClickBench and 4 TPC-H plans
per adapter to narrowing projections and blocked IEEE float arithmetic. We use GetErrorMode
per call and retain the existing typed arithmetic and checked integer cast conversions.
DataFusion 56 has no general PhysicalExpr throw flag. Scandal uses scalar signatures and cast types.
Fallible conditions cannot prove a zone from a dictionary superset. Next may compute an entry
speculatively but must surface its error only for a demanded code, after deletes and guards.

SQL parity against each host alone passed for both adapters. DataFusion integer 1/x fails
at zero, DuckDB division succeeds. Bad text casts fail on live rows. Untaken CASE arms
succeed. Both DuckDB file readers also succeed after deleting the bad row and checkpointing.

Byte-identical physical plans for 43 ClickBench and 22 TPC-H SF1 queries on each of four
adapters (260/260). Parquet, 8 partitions or threads. DataFusion used hits 0–9 and DuckDB dq10.
Plan-only copies of compare and duckdb_native_suites and raw plans in /mnt/nvme/sn/bench/stable.
Ohm ci profile with defaults disabled. No workload execution or timing comparison.
Passed 81 DataFusion library tests, 12 Next DataFusion integration tests, 8 targeted DuckDB
tests, the standalone C++ check and 12 Next recipe tests including the 20,000-case decoded oracle.
