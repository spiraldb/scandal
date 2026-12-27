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

## Final comparisons

A separate three-way rotation with the full rewrite. Same units and
answer checks as above. The extra chunk exporter avoids two full-width
temporary columns. In isolation it took Parquet scan CPU from 2.80 to
2.63 s (three alternating pairs, wall 3.46 to 3.40 s). Checked updates
remain for arbitrary calls. On bounded input the optimizer can remove
the overflow checks from constant-count scatter.

| Case | Wall | CPU | RSS | Scan | Projections | Hash | Top N |
|---|---:|---:|---:|---:|---:|---:|---:|
| parquet-c32 base | 4.687 | 36.861 | 9.211 | 3.284 | 1.253 | 30.885 | 1.046 |
| parquet-c32 final | 3.584 | 27.061 | 6.827 | 2.718 | 0.029 | 22.909 | 1.119 |
| parquet-c32 native | 3.41 | 26.23 | 7.121 | 3.012 | 0.016 | 22.232 | 1.044 |
| parquet-region base | 0.59 | 4.599 | 0.23 | 3.881 | 0.118 | 0.589 | 0 |
| parquet-region final | 0.474 | 3.694 | 0.213 | 3.138 | 0.005 | 0.542 | 0 |
| parquet-region native | 0.399 | 3.026 | 0.28 | 1.451 | 0.008 | 1.551 | 0 |
| vortex-c32 base | 4.69 | 36.394 | 9.549 | 3.475 | 1.211 | 30.249 | 1.049 |
| vortex-c32 final | 3.351 | 25.796 | 7.058 | 2.884 | 0.029 | 21.709 | 1.027 |
| vortex-c32 native | 3.361 | 25.605 | 6.802 | 2.145 | 0.016 | 22.731 | 1.015 |
| vortex-region base | 0.38 | 2.905 | 0.389 | 2.656 | 0.026 | 0.227 | 0 |
| vortex-region final | 0.362 | 2.771 | 0.361 | 2.561 | 0.002 | 0.211 | 0 |
| vortex-region native | 0.287 | 2.01 | 0.168 | 1.099 | 0.008 | 1.05 | 0 |

The final 512 MB run used 233,832,448 bytes of temporary space and
returned 6,000,000 groups, 1,200,000 all-NULL, zero mismatches.
The RegionID input had 9,040 distinct groups. The scan returned millions
of partials across batches, so a 1,000-fold reduction at the scan
boundary was not demonstrated.

Five fresh alternating Parquet C32 pairs after the 5.1% wall miss
gave 3.350 s final against 3.422 native, 26.220 vs 26.222 CPU seconds
and 6.835 vs 7.069 GiB peak RSS. Scan CPU was 2.714 vs 2.855 s.
The difference did not persist.

Adding ResolutionWidth or OS to RegionID bracketed a 1,000-fold
input-to-result reduction (188,182 or 63,467 groups). All rows matched
across three rotations. The rewrite beat base but native still won,
particularly on scan CPU. Same units and column order as above.

| Case | Wall | CPU | RSS | Scan | Projections | Hash | Top N |
|---|---:|---:|---:|---:|---:|---:|---:|
| parquet-width base | 0.848 | 6.564 | 0.436 | 4.931 | 0.159 | 1.475 | 0 |
| parquet-width final | 0.697 | 5.375 | 0.42 | 4.143 | 0.007 | 1.231 | 0 |
| parquet-width native | 0.56 | 4.201 | 0.492 | 1.895 | 0.01 | 2.268 | 0 |
| parquet-os base | 1.057 | 6.895 | 0.292 | 6.501 | 0.22 | 1.497 | 0 |
| parquet-os final | 0.855 | 5.847 | 0.288 | 5.353 | 0.009 | 1.304 | 0 |
| parquet-os native | 0.673 | 5.009 | 0.359 | 2.329 | 0.014 | 2.671 | 0 |
| vortex-width base | 0.762 | 5.789 | 0.635 | 4.395 | 0.145 | 1.219 | 0 |
| vortex-width final | 0.738 | 5.649 | 0.624 | 4.482 | 0.006 | 1.128 | 0 |
| vortex-width native | 0.52 | 3.821 | 0.347 | 1.469 | 0.012 | 2.434 | 0 |
| vortex-os base | 1.01 | 6.712 | 0.537 | 6.167 | 0.193 | 1.293 | 0 |
| vortex-os final | 0.968 | 6.503 | 0.527 | 6.171 | 0.008 | 1.233 | 0 |
| vortex-os native | 0.608 | 4.182 | 0.241 | 1.885 | 0.018 | 2.762 | 0 |

All 56 query-format hashes per host matched the stored results.
Eight DuckDB and six DataFusion cases triggered extra pairs. Three
DuckDB wall deltas above 5% after three pairs cleared on five fresh
pairs. Base to final medians in ms were 111 to 103 for Parquet C40,
115 to 114 for Parquet T18 (profiled), and 1,633 to 1,581 for Vortex
C13. C13 CPU still rose 4.3%. These checks do not establish parity on
every input or exercise every aggregate overload under spill.
