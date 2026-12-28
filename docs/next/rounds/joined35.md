# Joined35

Layouts 94d9a28f7, Small 1aa85d00b, Fewer 14be798fa, Sweep ab88305e0 and Take 3815206a3.
Gather pins revisions through the same async wrapper as discovery. Both hosts check position ordinals.
DuckDB EXPLAIN checks the trailer against its u16 bound. Lance shares its mini-block index explicitly.

## Joining reads

Keep ab88305e0. Only split for idle workers when transfer outlasts both a worker turn and a wave of request service.
The link supplies speed and mean service time. Each declared input stays whole.
Before Take, 12c03f0ff raised DataFusion Parquet T1 from 133 reads to 220–260 and cost 13% CPU.
The active-reader cap eb5379212 made 438–501 reads. With Take the chosen rule made 134–136 vs 133–136 uncapped.
Eight-worker ab.py CPU / wall over uncapped, three pairs except DataFusion Vortex S14 at 10× (11 pairs, 0.98 / 0.77).
DuckDB Vortex T14 1.01 / 0.94, T17 1.00 / 0.97. Parquet T1 and C21 respectively
DataFusion 0.95 / 0.90 and 0.99 / 1.00, DuckDB 0.98 / 0.98 and 0.99 / 0.98. Answers matched.

DataFusion at 30 ms, 100 MiB/s, median requests trunk → merged for LIMIT, Top-N, C41.
Parquet 2 → 2, 16 → 16, 337 → 337. Vortex 3 → 3, 23 → 22, 242 → 242.
Five pairs, 15 for Vortex Top-N and C41. LIMIT and Top-N still refill one stretch.
No per-run guarantee. Vortex C41 median bytes rose from 17.25 to 17.82 MB with overlapping ranges.

## Gate and comparison

Final workspace 2,620 passed in one run (49 skipped), no-default 1,060 (21 skipped),
DuckDB 335 parallel + 75 serial (3 skipped), 15 doctests, 29 Loom models and log checks passed.
Both Clippies and format checks, renderer, 19 Python tests, controls and replays passed.
All 35 generator campaigns passed at 2,000 each except parking at 50,000. Both mixed modes passed.
fair.py ran all four arms in turn at eight workers. All 1,040 hashes matched. Other builds started during the run.
Geometric CPU / wall vs trunk 0.983 / 0.981, current Scandal 0.752 / 0.649, readers 0.729 / 0.695.
Eight ClickBench CPU samples exceeded 1.10× trunk. Single pass, raw data and logs in bench/joined35.
