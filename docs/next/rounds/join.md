# Owner Scan with Lattice
All 72 pairs agreed on ordered values or merged partials. Wall regressed over 5% in 46 pairs, including all 20 CPU regressions.
At 32 workers LV sum took 26% less CPU but 431% more wall. The worker pool spent 95% of its capacity parked against 15% for present.
[All pairs](join-paired.csv) include reads, bytes, codec calls, recipes, batches, three raw pairs, medians, owners and attribution.

Merged seam then facts and applied validity. Removed old scope, fetch, seam Naive and lay.rs. Only the separate simulator uses Naive.
Workers and Serial lend GroupScratch through Inputs. LV sum is within 5% at one worker. The core review fixes remain separate.
Only final placement seals. Retained footer bytes no longer block independent groups. Grouped partials can split without shared obligations.
A prefix can publish its suffix before asking for local output slots. Crossing scopes still bind first. No query-specific scheduling.
Core and next suites, Tokio device tests, 2,000 generated_cases, 20,000 generated_scan and 2,000 generated_parallel each at 2/8/32 passed.
Both 20,000-case interpreters and lattice_work passed. Arrow, DuckDB, Lance, Parquet and Vortex matched Serial at 1/2/8/32.
Fresh histories can change optional work. Parquet saw 70 extra filtered bytes and on another query 3,395 vs 2,555 recipes.
Tests check identical ordered batches, no duplicate bytes and equal unfiltered extents. Filtered extents and recipe differences are logged.

Hits_0 (H), SF1 lineitem (L), Parquet (P), Vortex (V). Warm files, footer resolved, two Tokio Local readers per arm, 128 slots.
Ohm 1.100.0-18 release, defaults and LTO off, 16 codegen units. Run lattice FILE join-counts with join-counts and SPANS=1 first.
Then join-time without counters and join-profile with counters in one quiet.sh session. Three alternating pairs after warmup on 16 threads.
Cells give percent change in summed process CPU / wall against present at the same worker count. Positive is slower.

| Query | 1 | 8 | 32 |
|---|---:|---:|---:|
| HP full | -10.2/-8.3 | -10.1/+17.5 | -36.4/+11.6 |
| HP 1% | +23.6/+35.3 | +5.7/+13.5 | -21.7/+0.5 |
| HP 50% | +7.5/+18.4 | +8.8/+13.8 | -23.3/+1.8 |
| HP LIKE | +17.9/+17.9 | +7.6/+8.0 | -12.5/+10.9 |
| HP count | -23.0/-27.7 | -74.5/-72.3 | -67.2/-37.0 |
| HP sum | -31.3/-30.9 | -44.7/+194.2 | -55.3/+169.9 |
| HV full | -21.2/+2.1 | -50.3/+237.7 | -59.1/+252.3 |
| HV 1% | +9.6/+9.0 | +0.0/+8.0 | -19.7/+6.2 |
| HV 50% | +10.2/+9.8 | -6.9/+1.6 | -21.9/+1.0 |
| HV LIKE | -8.7/-7.8 | -13.1/-7.2 | -32.3/-16.6 |
| HV count | -27.1/-22.2 | -68.1/-51.7 | -72.6/-41.2 |
| HV sum | +3.2/+3.4 | -21.6/+292.1 | -51.3/+284.7 |
| LP full | -0.9/+2.6 | +9.9/+19.8 | -1.7/+12.5 |
| LP 1% | +20.0/+22.9 | -4.4/+14.5 | -30.2/+7.9 |
| LP 50% | +10.6/+9.0 | +18.5/+6.7 | +6.2/+5.5 |
| LP LIKE | +10.7/+9.2 | +2.4/+33.0 | +0.3/+117.1 |
| LP count | -75.4/-74.4 | -89.6/-84.3 | -88.3/-84.1 |
| LP sum | +19.4/+16.8 | +28.1/+138.8 | -22.8/+160.3 |
| LV full | +0.5/+25.3 | -30.2/+51.0 | -47.3/+19.4 |
| LV 1% | +11.4/+11.7 | -4.0/+13.7 | -40.0/-2.4 |
| LV 50% | +33.4/+35.2 | +27.4/+35.6 | -22.1/+21.8 |
| LV LIKE | +11.4/+13.3 | -16.8/+358.3 | -36.9/+398.5 |
| LV count | -81.9/-82.3 | -93.3/-90.0 | -90.1/-83.2 |
| LV sum | +3.3/+2.1 | -12.7/+339.6 | -26.2/+431.0 |

Core joins exact neighbors within one park and evidence class. HP full packs 9 groups vs 20 reads. HP sum avoids seven reads using zones, saving 141,921 B.
LP LIKE fell from 196 to 147 reads vs 102/114/129. The projected chunks join. All 49 predicate dictionaries (75–82 B) precede codes in separate requests.
LP sum splits 98 dictionary prefixes (38/51 B), doubling 98 reads at identical bytes. LP ranges split one and read the whole last output chunk (+11,117/+11,413 B).
LP 1% also skips 47,607 predicate bytes. Planner owns refinement and dictionary gates. Reader owns 49 extra LP full codec calls.
LV full still takes 617 vs 464/526/557. There are 615 padding gaps totaling 2,468 B and one adjacent split. Present bridges 616/368/244 B and rereads 420 B.
HV full has 430 gaps and saves about 1 MB of rereads. HV ranges/LIKE and LV half skip 32/12/16 B of padding. HV/LV sum add 1,384/176 B of evidence.
HV sum cuts adapt to measured reduction cost, giving 60/13/8 counted batches but two timed. Counts describe one pass. All joined bytes match lattice-paired.

CSV wall shares split excess wall into CPU change at present CPU/wall and the residual change in overlap. Savings give negative shares.
Profile shares normalize positive CPU deltas across opens, decode plus evaluation, emit, Lattice and other (core, host, device and present planning).
These are estimates. LP half at 32 and LV half at 8 reversed CPU sign under profiling. No precise causal split is available there.
Lattice accounts for 78–100% of positive phase deltas on filters with CPU regressions. LP sum at 8 assigns 29% to planning and 53% to other work.
Planner cuts leave HV full one batch, LV full 12 vs 184–200, LV LIKE 12 vs 23 and LV sum 23 vs 91. Shared inputs can delay cuts even with many emits.
At 32 workers HP/HV/LP/LV sums park 95/95/87/95%. Core owns read joining and wake delays. Planner owns ready work. No isolated kernel regression.
