# Reuse of expanded values

Keep a direct read or a result no larger than its physical range immediately.
A byproduct of a larger read also qualifies if its footprint fits the bytes
worth transferring to avoid a trip at the observed depth. Otherwise only
its key competes at the value's cost per byte. A second completed make
admits the value. Rechecking an unresolved input cannot promote it.

Eight workers, Parquet, three scans of a registered DataFusion table per
process. CPU seconds by scan with DuckDB's budget (100.6 GiB). Raw CPU,
wall, read calls, data and dictionary inflates, hits, reset peak RSS and
store bytes for both budgets are in bench/j15plan/keeping/scans.csv.

| Query | Keep all | Omit embedded dictionaries | Admit on reuse |
|---|---|---|---|
| C20 | 11.67/4.54/4.53 | 9.40/9.68/9.78 | 11.49/12.73/5.52 |
| C21 | 13.52/5.41/5.36 | 10.89/10.93/10.54 | 12.15/13.99/5.96 |
| C22 | 16.79/6.47/6.45 | 13.98/13.30/13.73 | 16.98/19.49/7.72 |

Keeping everything wins on repeated scans that fit. At 1 GiB eager C21
reused only 11 of 1,795 dictionaries on scan two. Delayed admission saved
63 on scan two and 263 on scan three. The point lookup (id 543210 of 2M)
took two reads each time and one dictionary inflate only on scan one.
The mixed-chunk test separately verifies a skipped dictionary range.

Paired first-scan CPU ratios to omitting embedded dictionaries, three
ab.py pairs except nine for DataFusion C21. T1 compares to trunk.
All hashes matched. Absolute times above come from separate loaded runs.

| Host | C20 | C21 | C22 | T1 |
|---|---:|---:|---:|---:|
| DataFusion | 1.022 | 1.022 | 1.014 | .989 |
| DuckDB | 1.027 | 1.025 | 1.013 | 1.016 |

DuckDB gives the store the full buffer manager maximum alongside the scan.
DuckDB C21 first peak RSS was 5.52 GB eager, 1.29 GB without embedded
entries and 1.49 GB with admission. About 4.23 GB of the peak difference
is attributable to retention. The corresponding eager DataFusion store
held 4.80 GB. Store weights and RSS overlap with live pages. A sensible
soft budget is available headroom after live scan and aggregate demand,
reclaiming cold entries under pressure. No fixed fraction or limit change.

Across three passes the largest peak increase was C20 at 100.6 GiB
(+126,220 KiB, with 900 dictionary hits on pass three). RSS includes
allocator slack. Tests passed for 21 targeted cases, three store Loom
models and 2,000 differential Parquet cases.
