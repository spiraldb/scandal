# Feeding the cursor

First comparison, 5ab8a297f to f2b1773ac. Three alternating rounds on node 1, 8 workers,
Ohm binaries kept by the numbers experiment. SQL answers matched. Median reads and decimal MB.

| SQL | reads | MB | minor faults, thousands |
|---|---:|---:|---:|
| DuckDB V-C22 | 2783 → 4233 | 2293 → 2295 | 93 → 83 |
| DataFusion V-C20 | 1522 → 4721 | 1831 → 1830 | 45 → 27 |
| P-C20 | 1141 → 1141 | 2074 → 2074 | 322 → 389 |
| P-T1 | 113 → 223 | 52 → 52 | 32 → 28 |
| P-T6 | 239 → 214 | 48 → 48 | 20 → 25 |

P-top at one worker changed the work itself, from 46 to 79 MB and 33 to 50 handoffs.
P-C20 cannot be explained by a change in read count. Attribution in progress.
