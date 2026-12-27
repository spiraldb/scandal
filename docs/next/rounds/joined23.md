# Joined23

The three merges bring in Top-N (b2b155e18), recorded delete counts
(62c2f2844) and grouping through 717810b0e. DuckDB's grouped rewrite
was already in joined22. Scalar reductions still consume encoded runs.
Grouped integer inputs share decoded values across slices. Projections
share dictionary values and expand the run index once.

## C23 request overlap

The original eight-worker Vortex trace in `bench/topn/final/df-C23-v-10-8-r.*`
records totals. It cannot recover the exact peak or individual gaps.
751 GETs at 30 ms imply 22.53 seconds of latency in 3.427 seconds of
execution, hence at least 6.57 overlapping GETs on average. Even the
453 extra GETs alone would need 13.59 seconds in series. At 100 MiB/s
with 3 MiB of burst credit, 342,379,116 bytes plus one initial wait
need at least 3.265 seconds. At most 162 ms remained above that floor.
The 298-GET path transferred 828,434,408 bytes. The extra bytes alone
cost 4.64 seconds, more than the entire new scan.

At b2b155e18 the scan joined 8.77 MB of gaps. The final fitted link
(282 ms including queueing, 104.7 MB/s) prices a fully exposed trip at
29.5 MB. `Estimate::cost_ns` discounts queued work down to zero wait.
The puller uses a different limit for ordinary pages. `Link::gap` caps
trip bytes at the recent mean read size, then the scheduler takes the
larger of this and bytes drained during worker movement, capped at the
next span length. Only pending neighbors that fit credit can join.
The full-run scan mean was 457 kB. Top-N never supplies a positions
request, so the scatter rule for the old second scan no longer applies.

## Checks

All 40 stored cursor hashes matched at eight workers on DataFusion
and DuckDB, Parquet and Vortex, C0, C8, C23–26, C32, T3, T10 and T18.
The RegionID grouping in group-cost.md on 10M Vortex rows used 0.809×
the CPU of the archived joined22 DataFusion cursor (range 0.805–0.843).
Run `bash ../bench/j23/pair` for the `ab.py -w 8` command. Results and
test logs are under `/mnt/nvme/sn/bench/j23`.

57 targeted tests passed, including 2,000 cases each for Top-N, heaps,
scan evaluation, worker scans, mixed aggregates, Iceberg snapshots
and Lance tables. Full suites and lint remain with integration.
Joined22 is included through 7aa41a5f7. The final catch-up changed
only joined22's report.
