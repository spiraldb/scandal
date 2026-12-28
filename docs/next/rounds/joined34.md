# Joined34

Joined33 contains Explain. Added Parking, Index, Tails, Shapes and Gather
fixes. The first transfer window uses queued plus flying bytes both when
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
