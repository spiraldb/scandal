| Large file and query | Rows | 8 CPU/wall Δ% | Active cores P→J | 32 CPU/wall Δ% | Active cores P→J |
|---|---:|---:|---:|---:|---:|
| HP full | 99,997,497 | -12.9/+32.0 | 8.39→5.54 | -29.4/+63.8 | 14.39→6.20 |
| HP 1% | 1,005,457 | +25.8/+42.5 | 9.70→8.56 | +10.2/+36.5 | 11.27→9.10 |
| HP 50% | 49,964,611 | +39.7/+61.4 | 9.69→8.39 | +11.3/+35.5 | 11.65→9.58 |
| HP LIKE | 1,138,479 | +24.5/+29.9 | 8.48→8.13 | +10.8/+25.9 | 15.07→13.25 |
| HP count | 1 | -99.3/-98.3 | 3.76→1.58 | -98.8/-98.8 | 3.49→3.49 |
| HP sum | 6,506 | +5.3/+14.6 | 8.35→7.68 | -0.3/+23.2 | 14.01→11.33 |
| HP Top 100 | 100 | +15.9/+66.2 | 7.84→5.47 | -18.4/-8.6 | 6.62→5.91 |
| HV full | 99,997,497 | -28.6/+122.4 | 6.45→2.07 | -37.1/-2.9 | 3.36→2.17 |
| HV 1% | 1,005,457 | +14.1/+2.5 | 4.55→5.06 | +5.2/+10.9 | 5.27→5.00 |
| HV 50% | 49,964,611 | +16.0/+6.6 | 4.99→5.43 | +6.6/+4.8 | 5.37→5.46 |
| HV LIKE | 1,138,479 | +42.9/+54.2 | 8.73→8.09 | +17.9/+36.3 | 11.91→10.30 |
| HV count | 1 | -99.4/-98.4 | 3.93→1.56 | -98.8/-98.8 | 3.74→3.89 |
| HV sum | 6,506 | -14.2/-11.0 | 8.18→7.88 | -15.8/-2.3 | 14.71→12.67 |
| HV Top 100 | 100 | +146.4/+378.0 | 5.40→2.78 | +52.7/+150.6 | 4.95→3.02 |
| LP full | 179,998,372 | +5.0/+7.0 | 8.52→8.36 | -0.3/+11.0 | 15.45→13.86 |
| LP 1% | 1,800,090 | +7.9/+2.3 | 2.80→2.95 | -19.6/-2.8 | 3.95→3.27 |
| LP 50% | 89,987,369 | +39.9/+48.9 | 7.61→7.15 | +13.9/+30.1 | 11.25→9.86 |
| LP LIKE | 51,428,430 | +53.1/+78.8 | 8.28→7.09 | +47.3/+150.6 | 14.86→8.73 |
| LP count | 1 | -99.7/-99.2 | 3.75→1.67 | -99.2/-99.3 | 3.55→3.82 |
| LP sum | 3 | +46.8/+51.4 | 8.14→7.90 | +19.5/+40.3 | 15.11→12.87 |
| LP Top 100 | 100 | -89.0/-64.8 | 4.78→1.50 | -94.0/-79.7 | 5.59→1.65 |
| LV full | 59,986,052 | -6.6/+52.0 | 7.38→4.53 | -36.5/+24.2 | 8.08→4.13 |
| LV 1% | 600,570 | -1.2/+3.7 | 1.12→1.07 | -17.1/+2.3 | 1.38→1.12 |
| LV 50% | 29,999,793 | +20.1/+30.1 | 1.95→1.80 | -35.3/+12.2 | 3.25→1.87 |
| LV LIKE | 17,136,444 | +4.0/+67.3 | 7.13→4.43 | -14.4/+18.9 | 11.12→8.01 |
| LV count | 1 | -99.3/-98.4 | 3.98→1.66 | -98.7/-98.0 | 5.50→3.69 |
| LV sum | 3 | +14.3/+44.2 | 8.08→6.41 | +4.1/+15.3 | 13.96→12.61 |
| LV Top 100 | 100 | -82.0/+9.0 | 8.63→1.43 | -91.4/-36.2 | 10.66→1.44 |

[All 56 large pairs](join3-paired.csv) and [72 small pairs](join3-small.csv) give rows, reads, bytes, codecs, recipes, batches, cuts and three CPU/wall pairs in ns.
H spans all 100 hits files. L is lineitem SF30 for Parquet (P) and SF10 for Vortex (V). Small scans use hits_0 and SF1 at 1, 8 and 32 workers.
Rows agreed throughout. Large full checks totals against the plan. Other checks compare ordered values, merged aggregates or the 100 smallest WatchID or l_orderkey values.
Footers resolved first. Both engines use two Tokio readers and 128 slots. Timed output is dropped except for Top 100. Adaptive work counts describe one separate pass.
Ohm 1.100.0-18, defaults and LTO off, 16 codegen units. Counts first, then three alternating pairs per quiet.sh session on 16 threads. No comparison across sessions.
Changes compare median process CPU and wall with present. Active cores are median CPU divided by median wall, present → joined, including device threads.
**18/56 cleared both +5% limits, short of 45.** Of 38 misses, 23 exceeded both, 12 wall alone and 3 CPU alone. Every 50% and LIKE pair missed. The large CSV gives likely causes and owners.
Small files ran once without tuning and cleared both limits on 32/72. Counts preceded the last service and memory adjustments. Timings preceded the lock optimizations. Large runs include both.
[Separate instrumented replay](join3-profile.csv) gives phase CPU and summed worker park ns for 1%, 50%, LIKE, sum and Top 100. Present has no planner timer. These are diagnostic medians.
At eight workers HP 1% used identical reads, bytes and codecs. Its replay spent 426 ms planning and 101 worker-ms parked against present’s 17. HP half parked less than present yet missed on CPU.
HV LIKE spent 718 ms planning and 451 worker-ms parked against 35. LP LIKE at 32 issued 5,729 vs 3,293 reads at equal codec count. Its replay spent 1,310 ms planning.
Wide Vortex gives workers far fewer independently deliverable batches. HV Top 100 at 32 delivered 608 vs 287 candidate batches before the heap rejected the excess.

Prediction before tracing HP 1% at eight was that two waves counted waits as work. I expected empty ready queues and all available reads in flight.
[Each park](join3-parks.csv) records turn start, worker, limits, queues and reasons before the change. Of 2,317 parks, the 16-region ceiling stopped 1,790, issuer preference 426, host backlog 25 and no fresh work 76.
Ready was empty 1,847 times, held for the issuer 469 and assigned once. Issue was already done 1,662 times, notified 631 and absent 24. Handoff saw 1,697 ordered gaps, 380 empty and 240 waiting on the host.
Both engines returned 1,005,457 rows for 1,800 reads, 879,092,239 bytes and 1,800 codecs. Recipes were 8,200 and 8,267.
The lower of the high mark and two waves counted flights and closed suffixes as supply. The capped parks had at least 1,015,573,184 bytes free. In 272 even the ready queue was nonempty.
Admission now compares ready service across CPUs with observed flight time and fitted latency plus transfer for pending bytes. Credit limits unmet demand. Slow hosts apply backpressure.
An issuer can take unclaimed work. Flights supply no CPU turns. The eight-worker device test failed at 16 regions with 16 bytes drawn. Now all 100 start before any park and all 200 dependent reads complete.
A lease covering every possible user can publish without locking for each recipe. The 16-slot test took 37 lock acquisitions before and at most five after, including a split.
Only closing rows can retire a declaration. Eight disjoint waits caused 36 reach checks before and zero now. The last user still releases the shared result and its pins.

Group ends precede pressure cuts. The smaller side’s CPU times idle workers, capped at remaining CPU, must pay for handoff, setup and repeated kernels.
Crossings and extra grouping tables must cost under 10% of the work. Fast samples at least 2× apart distinguish setup from row cost. Winning proofs and initial Top bounds precede speculative division.
Cuts in the CSV count Ask::Divide only. Adjacent row groups share the footer proof. Dictionary declarations retain the original reach across both children.
Merged edeb0855, a211f2c3 and 4b40f3fd in order. Lattice still rejects List execution explicitly. The four List and one zero-column lookahead tests remain ignored.
Core, Loom, Tokio device, next, addresses, 24 lattice_work replays, 2,000 generated cases, both 20,000-case interpreter modes, Parquet differential, DuckDB SQL and DataFusion passed.
Scan and reference each passed 20,000 cases, parallel 2,000 each at 2/8/32 workers, and both single-slot modes 5,097 pairs each. All five readers matched Serial.
