# Gather and announced positions

Four regressions reproduced on 6168a3e25. Cancellation left one unwanted
block, the head borrowed one byte despite reclaimable credit, two distinct
lanes packed 24 bytes instead of 16, and projecting one field twice decoded
it twice. Discovered page descriptions already shared Store entries.

Store holds descriptions and Reads lends live buffers. A packed selection
belongs to Gather. Its key is the pinned field and physical interval.
One interested batch keeps it alive and hands it on at retirement or
cancellation. Pressure checks next use among live batches before the head
borrows or waits. No end marker is needed. Hits scatter before scheduling.

Only requested codec units enter the union. Whole leaves are indivisible,
Lance exposes mini-block ends after refinement, and row-addressable leaves
need every lane requested before widening to the leaf. Sparse results carry
their row set for rank lookup. Speculative errors retry the original lanes.

## One driver

[Lookup inputs](lookups2.md), 32 warm files, 512 shuffled batches of 1,024,
eight announced. Stream cycles the permutation for 1,000 batches without
end(). Remote simulates 30 ms and 100 MiB/s. Rates and process peaks
including setup are single samples. CPU ratios use three local ab.py pairs
against 6168a3e25. The harness checks keys and order and materializes two
other columns without comparing them.

| File | Workload | Blocks before → now | Allocations before → now | k rows/s | RSS MiB | CPU ratio |
|---|---|---:|---:|---:|---:|---:|
| Parquet | train local | 96 → 96 | 323,991 → 153,217 | 1006 | 96.7 | 0.846 |
| Parquet | train remote | 96 → 96 | 323,999 → 153,226 | 972 | 96.9 | – |
| Parquet | stream local | 96 → 96 | 611,057 → 285,118 | 1173 | 104.6 | 0.836 |
| Vortex | train local | 96 → 96 | 242,722 → 129,804 | 1018 | 94.7 | 0.851 |
| Vortex | train remote | 96 → 96 | 242,728 → 129,809 | 1416 | 93.7 | – |
| Vortex | stream local | 96 → 96 | 452,713 → 237,334 | 1111 | 103.1 | 0.842 |
| Lance | train local | 1184 → 1387 | 1,430,963 → 1,347,877 | 366 | 107.3 | 0.998 |
| Lance | train remote | 1184 → 1387 | 1,432,569 → 1,347,877 | 351 | 106.9 | – |
| Lance | stream local | 1603 → 1474 | 2,629,315 → 2,377,387 | 427 | 115.2 | 0.950 |

Lance revisits holes requested in later windows. Epoch scatter results
rise by 203 (the counter measures outputs, not internal inflations).
Local reads rise from 142 to 256 at 10.09 → 10.08 MB, remote from 274 to
279 at 11.08 → 10.08 MB. Epoch CPU is level and stream CPU falls 5%.

Positions in order are 1, 100, 10,000 random and 10,000 clustered.
Local times are CPU, remote times simulated wall. Block counts are unchanged.

| File | Link | ms | Blocks | CPU ratio at 10,000 random |
|---|---|---:|---:|---:|
| Parquet | local | 2.9 / 34.4 / 52.7 / 18.1 | 3 / 87 / 96 / 30 | 1.020 |
| Parquet | remote | 31.4 / 50.9 / 63.9 / 42.1 | 3 / 87 / 96 / 30 | – |
| Vortex | local | 1.5 / 13.5 / 26.0 / 8.8 | 3 / 87 / 96 / 30 | 0.989 |
| Vortex | remote | 31.9 / 42.8 / 54.8 / 38.3 | 3 / 87 / 96 / 30 | – |
| Lance | local | 1.2 / 19.0 / 97.9 / 12.5 | 3 / 217 / 696 / 36 | 1.010 |
| Lance | remote | 61.2 / 94.7 / 160.6 / 70.0 | 3 / 217 / 696 / 36 | – |
