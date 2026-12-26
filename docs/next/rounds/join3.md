# Large scans with the shared planner

**31 of 56 pairs met both 5% limits, short of 45.** Of the 25 misses, 12 exceeded both limits and 13 exceeded wall time alone. Every LIKE pair missed. Seven of eight Top 100 pairs passed. Hits Parquet at eight workers was the exception.

| Large file and query | Rows | 8 CPU/wall Δ% | Active cores P→J | 32 CPU/wall Δ% | Active cores P→J |
|---|---:|---:|---:|---:|---:|
| HP full | 99,997,497 | -16.1/+35.8 | 8.44→5.22 | -29.6/+31.8 | 14.39→7.69 |
| HP 1% | 1,005,457 | +18.9/+52.3 | 9.63→7.51 | -2.5/+33.4 | 11.96→8.74 |
| HP 50% | 49,964,611 | +22.9/+52.0 | 9.56→7.73 | -1.3/+28.5 | 12.04→9.24 |
| HP LIKE | 1,138,479 | +9.5/+12.8 | 8.52→8.27 | +2.6/+10.4 | 15.07→14.01 |
| HP count | 1 | -99.4/-98.7 | 3.76→1.62 | -98.8/-98.8 | 3.58→3.44 |
| HP sum | 6,506 | -7.4/-1.4 | 8.36→7.85 | -10.2/+1.2 | 12.84→11.39 |
| HP Top 100 | 100 | -44.1/+13.1 | 7.46→3.69 | -53.9/-24.8 | 6.93→4.25 |
| HV full | 99,997,497 | -25.4/+129.4 | 6.32→2.06 | -38.5/-4.5 | 3.47→2.24 |
| HV 1% | 1,005,457 | -3.7/-4.3 | 4.50→4.53 | -13.9/+3.3 | 5.12→4.27 |
| HV 50% | 49,964,611 | +0.3/-4.2 | 4.48→4.69 | -14.9/-13.1 | 5.06→4.96 |
| HV LIKE | 1,138,479 | +11.6/+22.8 | 9.06→8.23 | -5.2/+14.8 | 12.68→10.47 |
| HV count | 1 | -99.3/-98.4 | 3.91→1.65 | -98.8/-98.7 | 3.86→3.68 |
| HV sum | 6,506 | -9.1/-6.2 | 8.20→7.95 | -21.6/-15.9 | 14.07→13.13 |
| HV Top 100 | 100 | -41.0/-16.1 | 5.02→3.52 | -44.2/-8.6 | 5.52→3.37 |
| LP full | 179,998,372 | +7.9/+18.8 | 8.55→7.76 | +1.1/+4.4 | 15.11→14.64 |
| LP 1% | 1,800,090 | -1.2/-17.6 | 2.73→3.27 | -29.3/-24.9 | 4.25→4.00 |
| LP 50% | 89,987,369 | +29.1/+36.9 | 7.74→7.30 | +13.4/+35.7 | 12.26→10.24 |
| LP LIKE | 51,428,430 | +20.4/+34.7 | 8.32→7.44 | +9.4/+59.6 | 15.37→10.54 |
| LP count | 1 | -99.7/-99.4 | 3.91→1.95 | -99.1/-99.1 | 3.60→3.51 |
| LP sum | 3 | +24.2/+28.0 | 8.15→7.91 | +8.5/+29.1 | 14.71→12.37 |
| LP Top 100 | 100 | -90.4/-70.3 | 4.96→1.60 | -95.3/-82.4 | 6.81→1.83 |
| LV full | 59,986,052 | -6.7/+45.7 | 7.07→4.52 | -37.1/+13.1 | 7.82→4.35 |
| LV 1% | 600,570 | -80.0/-83.3 | 1.15→1.38 | -78.4/-82.8 | 1.44→1.80 |
| LV 50% | 29,999,793 | -16.7/-46.3 | 2.16→3.35 | -49.3/-49.6 | 3.70→3.72 |
| LV LIKE | 17,136,444 | +2.0/+61.3 | 7.41→4.68 | -17.3/+7.5 | 12.33→9.49 |
| LV count | 1 | -99.1/-98.2 | 4.00→2.01 | -99.1/-98.0 | 5.85→2.67 |
| LV sum | 3 | +19.3/+39.6 | 8.13→6.95 | +3.9/+19.1 | 14.74→12.85 |
| LV Top 100 | 100 | -96.4/-80.6 | 8.06→1.49 | -97.8/-85.9 | 10.90→1.72 |

[All 56 pairs](join3-paired.csv) include physical counts, three CPU and wall samples per engine in ns, and an owner and likely cause for each miss. [Diagnostic profiles](join3-profile.csv) give median phase CPU and summed worker park time for the two filters, LIKE, sum and Top 100. Present has no separate planner timer. The profiles are separate instrumented runs. They identify where to look and do not decompose the uninstrumented timing difference.

H covers all 100 ClickBench hits files. L uses lineitem SF30 for Parquet (P) and SF10 for Vortex (V). The 1% and 50% labels describe the intended predicate selectivity. The row counts give the actual selectivity. Rows agreed throughout. Full scans check row totals against the plan. Other cases compare ordered values, merged aggregates or the 100 smallest WatchID or l_orderkey values with multiplicities.

The 24 predicate pairs include the final change to bound expression IDs. All eight Top 100 pairs include the final queued-prefix check. Full scans, counts and sums use the earlier build with the same code paths for those queries.

Both engines start with footers resolved, two Tokio readers and 128 device slots. Timed output is dropped except for Top 100. The counts build records an independent pass, so adaptive work can vary between counting and timing. Both builds use Ohm 1.100.0-18, experimental defaults and LTO off, 16 codegen units. Counts precede timings. Each comparison uses three alternating pairs on the 16 threads of node 1 in one quiet.sh session. CPU and wall deltas compare medians with present. Active cores are median process CPU divided by median wall, including readers. The active core columns show present → joined. A negative delta is a reduction. No time comparison crosses sessions.

## Where work goes

The [planner controls](lattice.md) vary file count, schema width and worker count independently. Hits Parquet 1% pays for two reads and two decodes per group on both engines. Scope listings are shared, price snapshots touch overlapping active extents, and a forced obligation can bypass pricing. The planner still spends 131 µs per group in the 100-file, eight-worker control. At 32 workers the separate phase replay measures about 4.6 worker-seconds parked against 1.8 for present. The critical path includes returning to the planner between the predicate and projection.

A dictionary with an unavoidable code input can start both together. If an entry predicate could spare the codes, its expected saving must pay for the exposed extra trip. An eight-worker span trace found 2,930 adjacent request boundaries in each of sum and LIKE. Contiguous private inputs of one region can now exceed a device slot’s nominal share without splitting. A separate span replay found zero such boundaries in sum and 35 in LIKE. Direct projection can receive either completion first. On lineitem Parquet, sum uses 3,018 and 3,036 reads and LIKE uses 3,045 and 2,991 at 8 and 32 workers respectively. Sum’s remaining small reads include optional index trials. Both queries still have extra recipes for dictionary and grouping work. The LIKE profile at 32 workers recorded 564 ms of planner CPU over 1,465 groups.

The [bound trace](join3-bounds.csv) records each new host bound, cumulative submitted reads and bytes, outstanding reads and the first row of the arriving batch. On hits Vortex, resident file minima led to row 96,000,000 first at both worker counts. In a diagnostic pass with the ordinary admission rule, the first bound at eight workers arrived after 126 submissions with 124 outstanding. With ranked feedback, it arrived after 13 with 11 outstanding. At 32 workers 56 remained outstanding at the first bound. A region consults the latest observed generation when deciding new work. Earlier submissions can still land. The host checks these candidates against its current heap. The eight-worker run emitted 112 batches against 247. At 32 workers it emitted 173 against 305. Both runs passed both limits. The joined reads still totalled 163 MB and 251 MB respectively across the 100 files.

[Age in heap updates](join3-age.csv) tracks hits Vortex Top 100 in a separate diagnostic run. A counter sampled at output planning and at host receipt advances after each new bound. It can race with publication. At eight workers 110 of 162 planned prefixes arrived. Of those, 19 were planned before the first bound. The median age was 8 changes and the 95th percentile was 55. At 32 workers 171 of 207 arrived, 71 planned before the first bound. The median was 26 changes and the 95th percentile was 69. Rechecking queued prefixes can avoid the entire submission when nothing remains eligible. The host still rejects stale candidates from partial and outstanding work.

Wide projections release fewer, larger batches on hits and lineitem Vortex. Lineitem Parquet full still opens more pages at the same number of output batches. Pressure cuts and ordinary admission keep their existing rules. The aligned and interior counters in the CSV count only pressure divisions.

## Verification

Core, Loom, Tokio device, the planner library, allocation, address, lattice review, list cuts, ownership, scaling and simulation checks passed. Scan and reference ran 20,000 cases each, parallel ran 2,000 each at 2, 8 and 32 workers, and both single-slot modes passed 17,577 healthy pairs each. Both 20,000-case mixed interpreter modes passed. The five reader seam suites, 24 lattice work replays, 2,000 generated execution cases, Parquet differential, DuckDB SQL and DataFusion passed. In the planner library 485 tests passed. The four List execution checks and the zero-column lookahead check remain ignored. No independent architectural review was performed.

The [planner](../planner.md) and [inventory](lattice.md) describe the 54 concepts in use.
