# Joined34

Joined33 119c491eb includes Explain. Merged Parking 5aef145ec, Index
c6907d6df, Tails f7cc3f745, Shapes dd76a5a20 and Gatherfix cb7db6e4e. The first transfer window uses queued plus flying bytes both when
learning survival and when refilling. Pulling a read cannot buy another
window. The queued-only check and separate dense projection offer are gone.
Filter and projected pages compete for one remaining wait. The queue
checks physical capacity again when subscribing. An index enters the
ordinary map auction and nested Parquet uses the selected suffix.

A shared predicate page used two seats for three columns. With b < 3,
b < a and a test on c, only a and b went out. Each page now gets one
offer at first use, excluding every column the winner already needs.
Projected Parquet groups keep physical leaf ordinals. Vortex indexes
nested partials lazily and stops at nullable parents. EXPLAIN tests count
the directory's all-valid constant at either page granularity. The deleted
object fixture forces a GET so a cached snapshot cannot mask the deletion.

A metadata reduction now publishes attained extrema before flushing.
The timestamp fixture decodes no page for a witnessed bound and reads
the page when the directional bound lies beyond the witness.

## Gate

| Part | Passed | Skipped |
|---|---:|---:|
| Workspace, including retests | 2,600 | 49 |
| No default features | 1,060 | 21 |
| DuckDB parallel and serial | 334 + 75 | 3 |
| Doc tests | 15 | 0 |
| Loom with log checks | 8 + 1 + 20 | 0 |

Both format checks and both Clippy commands passed. Renderer, 19 Python
tests, five controls, ten replays, three saved cases and both negative
replay checks passed. Counts include the four workspace failures retested
in the 713-test Next run and its timestamp failure retested separately.

All 34 workspace generators passed in 130 shards plus four DuckDB
aggregate shards. Parking covered seeds 0–199,999. Each other campaign
ran 2,000 cases, including 40 × 50 queries for each host aggregate test.
The mixed differential passed 2,000 each with and without page indexes.
Logs and raw measurements are in `bench/joined34`.

## Eight workers

At c0e1c0b37 all 260 main answers, 180 nested executions and 3,672
stream answers matched by hash. DuckDB's nested harness supplied the
Shapes tables and SQL. Streams used nine queries per client locally
and at 30 ms, checked against the single local reader for each host and
format. Reused Joined32's 780 main samples. Machine load differs across
runs, so the unpaired means cannot establish a speedup.

Candidate over baseline, geometric means of CPU / wall. Lower wins.
If either exceeded 1.10, three alternating pairs replaced both ratios
with medians. All paired answers matched. Main and nested used
`ab.py -w 8`. Streams alternated whole runs at the same client count.

| Suite | Host | Format | Joined32 | Current Scandal | Reader |
|---|---|---|---:|---:|---:|
| 65 | DataFusion | Parquet | 0.789 / 0.821 | 0.512 / 0.331 | 0.498 / 0.458 |
| 65 | DataFusion | Vortex | 0.767 / 0.823 | 0.488 / 0.378 | 0.421 / 0.389 |
| 65 | DuckDB | Parquet | 0.815 / 0.798 | 0.588 / 0.487 | 0.522 / 0.459 |
| 65 | DuckDB | Vortex | 0.782 / 0.768 | 0.518 / 0.420 | 0.533 / 0.407 |
| 65 | Both | Both | 0.788 / 0.802 | 0.525 / 0.400 | 0.492 / 0.427 |
| Nested | Both | Both | — | 0.436 / 0.513 | 0.496 / 0.592 |
| Streams 1 | Both | Both | — | 0.896 / 0.512 | 0.805 / 0.418 |
| Streams 16 | Both | Both | — | 0.829 / 0.633 | 0.748 / 0.552 |

[Losses sorted by larger ratio](joined34.csv). None of ten main pairs
stayed above 1.10. Of 28 nested pairs, 27 did. S14 on DuckDB Vortex took
3.515× reader wall time at 1.052× CPU, reading 42 MB in two or three
requests against 15. S2 on DataFusion Vortex cost 2.087× current CPU.
All four stream losses were local DuckDB runs. No speed repairs.
