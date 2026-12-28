# Joined36

Layouts 94d9a28f7, Small 1aa85d00b, Fewer 14be798fa and Sweep ab88305e0.
The base is c1beef3af. Before renaming these notes, the diff against
joined35 (70e057269) covered exactly the 27 Take files. Formatting,
Lance index sharing and the EXPLAIN trailer check have identical patch IDs.

Joining keeps whole extents while workers have ready work. To feed idle
workers, the link caps transfers by the greater of a worker turn and a
wave of request service. Each declared input stays whole. LIMIT and
Top-N refill one stretch at a time.

## Gate

One complete workspace run passed 2,616 tests (49 skipped). DuckDB passed
334 parallel and 75 serial (3 skipped). Both format and Clippy checks
passed, as did 8 + 1 + 20 Loom models and their log checks.
Scan, worker and Gather generators passed 2,000 cases each, parking 50,000.
Each host passed 40 × 50 aggregate queries. Logs and pairs are in bench/joined36.

## Against joined35

Eight workers, both hosts and formats. All 20 answers matched.
Geometric means of CPU / wall ratios from three ab.py pairs per case.
Seven fresh pairs replaced two noisy DuckDB wall results over 1.10.
Parquet C6 settled at 0.93 and Vortex C23 at 1.00. Generator builds overlapped.

| C6 | T1 | T6 | C21 | C23 | Overall |
|---|---|---|---|---|---|
| .987 / .963 | .981 / .917 | .973 / .950 | 1.007 / .990 | .995 / 1.010 | .989 / .966 |
