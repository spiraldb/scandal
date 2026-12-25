# D62 · resident dictionary sharing with 16 workers

`crates/scandal-next/examples/share.rs`, Vortex f76caba, Ohm release, LTO off and 16 codegen units.
One non-null dictionary per query, uniform pseudorandom u32 codes, u32 or 16.5-byte ASCII values.
Equality, IN of ten and middle-half range on both types, plus LIKE '%x%', byte length and ASCII upper.
Vortex lacks upper at this revision. A scalar function uses its view builder.
D = 10, 1K, 64K, 256K or 1M entries. R = selected rows still to come in 8 or 128 batches of 16K.
Each selects 16, 1,638 or 16,384 evenly spaced rows, plus R/D = ¼, ½, ¾, 1, 1½, 2, 4 where feasible.

Mode 0 evaluates each selected DictArray. Mode 1 builds a single canonical table on one worker.
Modes 2 and 3 divide the same table into 16K and 64K entries per key. A single range uses mode 1's path.
Workers claim the next range until all are claimed, then select codes and park batches in indexed slots.
Only after those jobs run out can a worker wait for the last range to publish the table.
Vortex take uses global codes. Workers copy packed bits or u64 lengths into one allocation under a lock.
Upper keeps each range's views as a chunk. Unsorted chunked take groups codes, gathers and restores order.

All 621 cases matched row for row across all four modes on node 1 (8–15, 24–31).
Raw files in `/mnt/nvme/sn/bench/share/`. The untimed `split-counts.csv` has 2,484 results.
With D = 1M and 128 full batches, upper peaked at 101 / 69 / 92 / 90 MB in mode order.
Peak counts live Rust heap above resident inputs, including outputs, excluding thread and slot setup.

## Wall time improves, CPU rises

One 155 s quiet session, CPU and memory bound to node 1. Mean busy cores from /proc/stat were
9.04 on node 1 and 0.32 elsewhere. `split-times.csv` has 22,356 samples, nine rotating trials per mode.
Compare medians within a case. CPU is process time. Thread startup, contexts and slot setup are excluded.
For R ≥ D, a wall win beats **both** per batch and the one-worker build. CPU passes if no higher than
the one-worker build. Ratios below are medians of case ratios. Only actual splits count.

| D | Range | Cases | Wall wins | CPU passes | Both | Wall / batch | Wall / one build | CPU / one build |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 64K | 16K | 81 | 63 | 11 | 11 | 0.81 | 0.68 | 1.06 |
| 256K | 16K | 45 | 39 | 0 | 0 | 0.46 | 0.39 | 1.22 |
| 256K | 64K | 45 | 32 | 4 | 2 | 0.63 | 0.51 | 1.04 |
| 1M | 16K | 27 | 24 | 0 | 0 | 0.53 | 0.26 | 1.44 |
| 1M | 64K | 27 | 24 | 0 | 0 | 0.51 | 0.25 | 1.37 |

At 256K and 1M, 16K ranges lost on every byte length case and on upper at 256K, R = D.
Even at R = 8D, 256K byte length took 1.24× batch wall time. No uniform threshold guarantees a win.

## Where to switch for wall time

Choose batch below the threshold and split at or above it. Each cell below is the geometric mean
of wall time divided by the fastest of the four modes, weighting cases equally within D.

| D | Range | ¼ | ½ | ¾ | 1 | 1½ | 2 |
|---|---|---:|---:|---:|---:|---:|---:|
| 64K | 16K | 1.110 | 1.075 | 1.057 | 1.045 | 1.047 | 1.060 |
| 256K | 16K | 1.095 | 1.082 | 1.108 | 1.147 | 1.175 | 1.216 |
| 256K | 64K | 1.359 | 1.283 | 1.259 | 1.252 | 1.257 | 1.277 |
| 1M | 16K | 1.125 | 1.114 | 1.143 | 1.199 | 1.276 | 1.386 |
| 1M | 64K | 1.088 | 1.085 | 1.121 | 1.182 | 1.265 | 1.381 |

Use 16K ranges at 64K from R ≈ D and at 256K from R ≈ D/2. At 1M, 64K gives 16 ranges
and a slight edge from R ≈ D/2. The ¼ and ½ rules are close there. With one rule across all 621 cases,
16K from ½ gives 1.088× best wall and 1.164× best CPU, versus 1.115× and 1.245× from 1.

## Gather cost

Replay on finished tables and selected codes, 128 full batches, D = 1M. Median CPU / wall ns per row.

| Output | One build | 16K | 64K |
|---|---:|---:|---:|
| Integer equality, bits | 2.91 / 0.305 | 2.96 / 0.294 | 2.97 / 0.306 |
| Byte length, u64 | 16.72 / 1.23 | 16.90 / 1.22 | 16.78 / 1.22 |
| Upper, views | 24.06 / 1.71 | 98.26 / 6.31 | 76.02 / 4.87 |

Flat gathers stayed within 2% on CPU. Length pays for assembly before take.
Chunked upper cost 4.08× or 3.16× the gather CPU, even though end-to-end wall fell
from 21.64 ns per row with one builder to 8.39 or 6.87 (batch 11.61).
