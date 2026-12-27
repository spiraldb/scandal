# DuckDB grouped merge experiment

Base a6d0b9c92. The historical C32 plans in tpjob/prior show a
column-selection projection even in DuckDB. The old Scandal plan casts
counts to HUGEINT and prints sum, so the claimed four narrow states
cannot be inferred from that plan. The new base can bound a pinned
directory by its address space (100 files × 2^40 rows), enough for
SMALLINT sums. DuckDB's aggregate state layout helper wires primitive
and named struct export. The binary scatter helper lacks a clustered
path, so the experiment supplies one.

## Bounded integer trial

Same Ohm release flags, 8 workers, quiet.sh, three rotated rounds.
Each process profiles one query. C32 breaks ties on both keys. RegionID
orders by key. Compare every row including 17 significant digits for AVG.
DuckDB still inserts a column-reference projection below the hash table
even with direct references. No extraction, casts, aggregate filters or
finalizer projection on the trial queries.

Under 512 MB the trial used 241,631,232 bytes of temporary space on
12M rows in Parquet. All 6M groups checked against their two input
positions, including 1.2M all-NULL groups, with zero discrepancies.
Export layout was registered. This does not establish which spill
representation DuckDB used.

Medians in seconds, RSS in GiB. CPU columns are per-operator times
from DuckDB's JSON profiler. Rows in each set are base, trial, reader.

| Case | Wall | CPU | RSS | Scan | Projections | Hash | Top N |
|---|---:|---:|---:|---:|---:|---:|---:|
| parquet-c32 base | 5.563 | 42.373 | 9.167 | 3.865 | 1.699 | 35.876 | 1.341 |
| parquet-c32 trial | 4.185 | 31.238 | 6.834 | 3.769 | 0.046 | 26.839 | 1.452 |
| parquet-c32 native | 4.541 | 33.919 | 7.035 | 3.634 | 0.028 | 29.679 | 1.627 |
| parquet-region base | 0.577 | 4.48 | 0.237 | 3.806 | 0.119 | 0.564 | 0 |
| parquet-region trial | 0.573 | 4.47 | 0.231 | 3.975 | 0.006 | 0.477 | 0 |
| parquet-region native | 0.428 | 3.128 | 0.28 | 1.602 | 0.009 | 1.569 | 0 |
| vortex-c32 base | 4.787 | 36.723 | 9.587 | 3.402 | 1.206 | 30.645 | 1.045 |
| vortex-c32 trial | 3.372 | 25.914 | 7.193 | 3.385 | 0.027 | 21.393 | 1.006 |
| vortex-c32 native | 3.34 | 25.588 | 6.805 | 2.363 | 0.017 | 22.741 | 0.98 |
| vortex-region base | 0.363 | 2.799 | 0.406 | 2.518 | 0.025 | 0.229 | 0 |
| vortex-region trial | 0.377 | 2.836 | 0.389 | 2.709 | 0.002 | 0.21 | 0 |
| vortex-region native | 0.278 | 1.966 | 0.174 | 1.043 | 0.009 | 1.052 | 0 |

## Shared output

A grouped SQL sum is a nullable column. Empty groups yield NULL and
checked overflow fails the batch. DataFusion keeps wrapping integer sums.
DuckDB receives wide integer sums as HUGEINT (Vortex requires i256
storage at precision 39). AVG requests the sum and the count separately.
DuckDB's optimizer can expand scalar DECIMAL AVG to SUM and COUNT
even when neither is explicitly requested. In that case its own division projection remains.
An explicit FILTER can mask the argument before grouping when both CASE
branches are safe. The previous rule declined these filters altogether.

Parquet C32 sampled with a process CPU timer on the trial binary had
0.9% of samples in singleton integer SUM widening and 0.7% in the mean
equivalent. Page decompression accounted for 3.8%. The two widened
columns occupy 1.60 GB across 99,997,497 rows. The trial's measured
scan gap was 0.14 s, much smaller than the earlier study's 0.91 s.
