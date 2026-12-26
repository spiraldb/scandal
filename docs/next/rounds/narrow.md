| One-based Parquet query | DuckDB Next loop → host, bits | DataFusion Next loop → Arrow, bits |
|---|---|---|
| C3 AdvEngineID, AVG ResolutionWidth | 64 → 128 each | wrapping 64 → 64, f64 → f64 |
| C4 AVG UserID | 128 → 128 unless bounded | f64 → f64 |
| C28 AVG URL length | host | f64 → f64 |
| C30 ResolutionWidth + 0…89 | 64 → 128 once + count | wrapping 64 → 64 once + count |
| C31–33 IsRefresh, AVG ResolutionWidth | host | wrapping 64 → 64, f64 → f64 |
| Q6 product, Q18 inner quantity, Q22 inner AVG | host | 256 → 128, 128 → 128, 128 → 128 |
| C10/29, Q1/3/5/7–12/14/15/17/19/20, outer Q18/22 | host | host |

Baseline plans for all 43 ClickBench and 22 TPC-H queries in `/mnt/nvme/sn/bench/stable/*-after`. Host means no sum partial. Others have no SUM/AVG.
AVG adds a 64-bit count. Scalar IntegerSum holds i128 between reductions. DuckDB merges Wide as i128 before HUGEINT export. DataFusion decimal outputs are (38,4), (25,2), (38,2) respectively.
Predicted wide/narrow 2/1 ns per row, 0.4 for extrema, ~1 ns saved per merge, <2K faults and 15% less CPU.
Saved IDs, 262144 i64 rows, wide / narrow / extrema then narrow / checked, ns per row at 4 groups 1.55/.95/1.67/.95, at 100K 4.77/2.50/3.34/2.50.
At four groups i128 input took 1.91/.95/2.50 for the first three. A separate pass beat wide scatter at 100K but lost to checked i64. Skip it.
Grouped all-valid signed integers and decimal64/128 with ≥19 output digits use i64 for SUM and AVG, including Q18 when eligible. AVG reuses slot counts.
Type bounds or resident exact extrema times batch rows prove every prefix safe. Otherwise check conversion and addition, replay the original reducer on failure.
No extra zone reads. Masked, dictionary measures, unsigned, floating and scalar decimal reductions keep their paths. Preserve wrapping and widen at export.
At 65536 groups, Wide canonical decimal(39,0) still takes 2097152 bytes vs 524288 i64. Decimal(42,6) SumV2 fell from 2113536 to 2097156 with constant flags.
Grouped host SUM of 4M partials into 1024 keys, BIGINT / decimal(38,0), 8 / 16 bytes. DuckDB thread CPU 8.07/12.46 ns per partial, DataFusion AggregateExec 7.46/8.16.
DuckDB C3/4/30 delivered 82 rows each, 3280/1804/1804 encoded bytes. Scalar PartialMerger took 220/260 ns for wrapping/Wide. Saving ~3 µs per sum cannot justify scan-wide proof.
DataFusion requires its declared Arrow state. C3/4/30 and Q6 handed off 2863/2243/875 and 2254 encoded bytes including other states. Q18 emitted 1.50M inner groups.
Grouping through partial output, ns/input row before → after at 4 / 65536 groups. Wide 9.22→7.00 / 20.34→15.89, checked 8.90→7.32 / 14.30→11.44, AVG 8.58→7.00 / 12.08→11.44.
Decimal(15,2) 11.13→7.95 / 17.48→12.40, (32,6) 12.71→8.90 / 36.24→18.12, AVG(32,6) 12.40→8.90 / 43.54→18.75. Resident i64 bounds gave no additional win.
SF1 Vortex SUM(l_linenumber) by l_returnflag, default glibc, one worker, resident file. Same 35 reads, 3757036 bytes, 91 batches and three native totals.
Warm minor faults 8814→150→151 and thread CPU ms 70→51→48 for 875e8b99, scratch alone and both. Worker retains ≤16 MiB between calls, no input buffers.
Counts first, quiet.sh medians of 3–5 rounds, Ohm 1.100.0-18 release, no LTO, 16 units, DuckDB 2.0, prebuilt Ohm DataFusion for merge. Harnesses in `/mnt/nvme/sn/bench/narrow`.
Native parity on pushed queries above (10M hits, SF1), plus Q1 and final-only, transient and absent i64 overflow. Q1's 5916591 filtered products also matched DuckDB through grouped kernels.
Three regressions failed first, then 83 focused tests and 2000 generated cases passed. No whole-suite rerun.
