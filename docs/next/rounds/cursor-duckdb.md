# DuckDB cursor at eight workers

`SET scandal_next_cursor=true` selects cursor for next_* scans, as does
`SCANDAL_NEXT_ENGINE=cursor`. DuckDB supplies the owner device, bank,
clock, wakes, pipeline workers and sinks. Both hosts use the same bound
scan, catalog zones and dense prefix check. The core also decides whether
metadata alone answers a scalar query.

## Three rotated runs, median ms

Ohm release, defaults and LTO off, 16 codegen units. One quiet.sh session
per format under two minutes. The other reader is the fastest excluding
first in arms-proof at eight. S is current Scandal, D is DuckDB native.
The last four columns measure cursor. All 108 hashes agreed per query
across both formats. No fallback. Raw samples and the driver using
`benchmarks/arms/run.py` are in `/mnt/nvme/sn/bench/cursor-duckdb`.

| Case | First | Other | Cursor | CPU ms | Reads | MB | Rows handed over |
|---|---:|---:|---:|---:|---:|---:|---:|
| P-C2 | 132.7 | S 136.1 | 148.8 | 1217 | 1998 | 96.3 | 8 |
| P-C20 | 1226.1 | D 1077.5 | 1221.1 | 10161 | 1098 | 2073.4 | 8 |
| P-C24 | 85.1 | S 97.6 | 115.3 | 826 | 404 | 134.9 | 53714 |
| P-T1 | 82.8 | S 89.3 | 87.3 | 625 | 98 | 52.2 | 196 |
| P-T6 | 43.5 | S 49.6 | 44.3 | 303 | 192 | 48.1 | 8 |
| P-T18 | 117.8 | S 112.1 | 128.4 | 800 | 236 | 48.5 | 1650487 |
| V-C2 | 73.5 | V1 76.9 | 70.2 | 470 | 413 | 67.4 | 8 |
| V-C20 | 257.2 | S 295.2 | 323.5 | 2748 | 1731 | 1830.7 | 8 |
| V-C24 | 53.0 | V2 69.0 | 86.0 | 485 | 428 | 77.2 | 160371 |
| V-T1 | 373.9 | V2 67.1 | 68.3 | 472 | 66 | 40.2 | 276 |
| V-T6 | 20.2 | S 20.4 | 23.0 | 120 | 70 | 34.5 | 8 |
| V-T18 | 89.1 | S 82.5 | 93.5 | 544 | 122 | 44.6 | 1650531 |

Cursor / faster control was 1.15× geometrically. V-C24 was worst at
1.62×, with 428 reads against first's 312 despite reading 10 MB less.

## Gaps

Before output, both hosts report fallback to owner for UNNEST, nested
fields, fallible tests, deferred layouts or deletes (.duckdb), and TopK
with catalog zones. The ranked offset test got 28,086 candidates before
fallback and requires 10. Multi-file C24 uses moving advice on cursor.
Execution failures remain errors. No replay of a partially delivered scan.

DuckDB passed 140 tests with three existing skips. Both arms tests and
22 cursor tests passed, including two sets of 2,000 generated cases.
Also passed 241 adapter tests, 36 DataFusion tests, 11 standalone DuckDB
format tests on their default driver and 2,000 generated execution seeds.
No full benchmark suite or Loom run.
