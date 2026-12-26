# Fused sums

Base c0767b8c includes the parallel scalar scan changes. The present grouped
path gives eval_grouped_partials the original bound expressions. Slots::fused
interns common products and sums in 512-row blocks with range-proven i64
partials. Owner had already executed each argument before grouping.

On the joined base DataFusion T1 Parquet at one took 11,375 M Owner Ir,
6,182 M in DecimalMath (Callgrind). Precision 39 forced the wide path.
Both engines now accept that i128 carrier when each operation fits i64.
Scalar sums use one run of the same kernel. Unrelated filter zone ends
no longer force partials (base Vortex T6 handed over 733 vs 46).
Group kernel tests 65 passed, 1 ignored. Aggregate planner 29 passed.
Generated seeds 0–1999 passed (6,250 executions).
