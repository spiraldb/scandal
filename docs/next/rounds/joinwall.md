# Join wall
Prediction before tracing at eight workers. LV sum serializes the suffix behind a crossing input or partial.
LV LIKE waits for each predicate before the next cut. HV full has many independent opens but a single region.
[Eight-worker timeline](joinwall-timeline.csv) from quiet replay 2 of 3, host ns from scan start, counters enabled after counts.
Each explore or resume starts a turn on first_row. Park gives outstanding slots. Ready follows the enabling landing.
Need, issue and land give byte intervals. Recipe events give domain end and elapsed ns at finish. Cut gives split and old end.
Idle shows parked and ready regions. No fresh work was available. Wakes can lead straight back to idle.
LV sum waited for evidence then a crossing 524288-row input. 11 of 22 cuts followed emit. The others preceded local reads.
Workers 0/1 emitted 12/11, 3 started evidence. The rest had no work. First data landed at 1.13 ms, first cut at 4.35.
LV LIKE cut after the predicate in all 11 cases. Workers 0/1 did 19/6 evaluations. All six peers waited for work.
The first code read landed at 1.21 ms. Evaluation ended at 3.51, cut at 3.76, next code read issued at 3.95.
HV full took the latest column end. One region parked four times for 431 reads, issued from 5 to 166 ms.
Workers 0/1 ran 110/199 decode recipes, peers had none. Max decode 3.50 of 91.70 ms. Vortex opens a flat segment
as an encoded array and can slice it. Counting final batches as runnable work misses the dependency on prefix progress.

The core quotes a handoff cost only below queue marks, bounded by two waves of admitted work. Closed suffixes consume credit only.
The planner seeks a live midpoint on a concat or common projected end under a guard. Sliceable codecs also allow interior cuts.
It prices crossing codec runs and grouped partial tables. Limits, expansion, scalar claims and unresolved visibility keep their existing order.
Ask::Divide publishes both halves before the next recipe. Binding shares crossing opens and dictionary work until the enclosing interval drains.
The format still opens each Vortex segment whole. Piece decodes consume slices. Each piece interprets only its overlapping zone claims.
Core engine changes are in mod.rs and schedule.rs for pressure, drive.rs and region.rs for publication and private slots in sealed layouts.
Shortfalls remain. LP sum and LIKE still need separate dictionary reads. HV full has many crossing inputs, repeated slice calls and more reads.
Byte excess over present comes from zone evidence on HV and LV sum and the last projected page on LP 50%.
HP sum at eight read 23,116 B above the original join but 118,805 B below present. Fresh histories can change evidence purchases.
All 72 outputs agreed. [Counts, all three timed pairs and medians](joinwall-paired.csv) include the original join for comparison.
HP/HV are hits_0 and LP/LV are SF1 lineitem in Parquet/Vortex. Warm files, footer resolved, two Tokio readers per side, 128 slots.
Ohm 1.100.0-18 release with defaults and LTO off, 16 codegen units. SPANS=1 join-counts first. Then join-time in one quiet.sh session.
Three alternating pairs after warmup on 16 threads. Percent process CPU / wall vs present. Last column compares CPU to the original join.
The 10% wall bar holds for 12/24 at eight and 10/24 at 32. Nine pairs read more than present. Single-worker CPU rose over 5%
on HP and HV count (+5.5 and +17.4 µs). Wall vs original join fell 61/68% on LV sum, 78/77% on LV LIKE and 63/68% on HV full.
LV full at 32 regressed 28% vs join. It ran 1,536 codec calls vs 192 in counts. Each new cut can add work across all columns.
Core, next, Tokio device, Loom, lattice_work, generated_cases (2,000) and all five readers against Serial passed.
Judge passed 20,000 scans and 2,000 parallel cases each at 2/8/32. Both interpreter runs passed 20,000 each.

| File and query | 1 | 8 | 32 | CPU 1 vs join |
|---|---:|---:|---:|---:|
| HP full | -11.5/-9.7 | -14.5/+6.9 | -36.4/+0.5 | -5.1 |
| HP 1% | +5.1/+15.3 | +13.6/+27.3 | -15.5/+19.5 | +0.4 |
| HP 50% | +5.4/+16.1 | +18.4/+22.3 | -20.5/+20.5 | -0.1 |
| HP LIKE | +13.3/+15.3 | +14.2/+41.4 | -11.7/+15.9 | -7.9 |
| HP count | -18.0/-17.3 | -75.6/-65.7 | -65.7/-39.1 | +8.6 |
| HP sum | -31.5/-29.9 | -26.6/+3.1 | -36.1/+7.4 | -0.6 |
| HV full | -36.2/-9.4 | -1.5/+62.7 | -7.4/+43.4 | +1.5 |
| HV 1% | +3.5/+3.2 | -2.6/-41.7 | -17.6/-42.2 | +0.5 |
| HV 50% | +4.1/+3.8 | -1.6/-43.3 | -14.9/-42.7 | -6.2 |
| HV LIKE | -5.8/-5.8 | +10.7/-24.6 | -21.9/-32.0 | -5.5 |
| HV count | -11.2/-17.9 | -67.2/-42.0 | -68.8/-34.4 | +28.8 |
| HV sum | +2.3/+2.9 | +16.9/+25.2 | +34.0/+42.3 | -9.8 |
| LP full | +1.1/+4.5 | +2.6/+11.2 | +0.5/+18.2 | -2.2 |
| LP 1% | +20.2/+21.0 | +109.1/+34.4 | +136.0/+47.0 | -4.4 |
| LP 50% | +13.5/+11.2 | +35.0/+9.7 | +33.0/+42.9 | -4.4 |
| LP LIKE | +11.3/+9.3 | -2.6/+48.7 | +4.9/+114.4 | -5.4 |
| LP count | -79.9/-78.7 | -93.0/-89.7 | -82.0/-80.8 | -41.6 |
| LP sum | +22.9/+19.3 | +20.4/+24.4 | +25.0/+56.3 | -1.3 |
| LV full | -15.7/+15.9 | -9.4/+20.9 | +5.8/+80.0 | -5.0 |
| LV 1% | +19.2/+20.6 | +128.5/-2.1 | +153.8/-2.2 | -8.7 |
| LV 50% | +33.9/+35.2 | +93.7/+2.7 | +138.5/+54.8 | -13.6 |
| LV LIKE | +6.8/+8.9 | +22.2/+29.0 | +7.5/+21.8 | -0.0 |
| LV count | -82.1/-80.4 | -93.5/-91.2 | -89.7/-83.1 | +2.1 |
| LV sum | +3.0/+1.9 | +16.0/+58.3 | +29.7/+67.7 | -0.0 |
