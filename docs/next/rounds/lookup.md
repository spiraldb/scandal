# Index lookup and shuffled reads

[Decision and lookup numbers](../probes.md). No engine changes. Disposable examples, fixtures and raw counters in `/mnt/nvme/sn/bench/lookup` at 7bb658f96.
Ohm 1.100.0-18 release, defaults and LTO off, 16 codegen units. One scan worker, eight cores allowed under quiet.sh. Local or simulated 30 ms per request, 1 GB/s shared, 30 MB burst. OS pages may be warm.
Start after open with inputs ready. Include filter and row set construction, Arrow conversion and checking. Position inputs contain just the hits. No index build or search cost.
All 256 cases in `matrix.csv` matched expected IDs. K = 32, 1,024, 32,768 or 1,000,000. Contiguous from one third in or uniform with jitter per stratum, all present or alternate keys shifted by one. Three rounds through 32K, one at 1M plus two repeated comparisons (`paired-*`).
Parquet uses Zstd and page statistics. Vortex uses the default writer. The 64-byte text starts with the hex key and has a repetitive suffix. Also used it for string lookup (`astr`) and wide projection (`aw`). `micro` isolates proof and membership.

## Shuffled positions

First 64 batches of 1,024 from a seeded permutation without replacement. Project text, scatter and check every byte. Each cell gives **bytes read per row / decode units per 1,024 rows / CPU µs per row / peak process MiB** including setup in peak.
Scan columns group 1, 8 or 64 batches per Cursor scan. RandomProbe keeps a 256 + 8 MiB cache across separate batches. Units are column decoder calls for Cursor and projection chunks touched for RandomProbe. Compare counts within each method.

| Input | One | Eight | 64 | RandomProbe |
|---|---:|---:|---:|---:|
| Parquet local | 51552/10/599/172 | 7533/1.25/65/188 | 942/.16/10/192 | 942/512/318/662 |
| Parquet 30 ms | 49937/10/670/645 | 7533/1.25/71/268 | 942/.16/11/260 | 942/512/309/662 |
| Vortex local | 137041/511/91/40 | 21438/80/17/41 | 2680/10/3/46 | 2680/511/47/213 |
| Vortex 30 ms | 137288/511/111/78 | 21438/80/20/111 | 2680/10/3.7/76 | 2680/511/47/213 |

Physical counts from one pass except Vortex remote (`bv-sim`, three). Rates below are median **thousands of rows/s**, three alternating rounds per comparison in one session.
- Over eight batches, separate scans / one union / RandomProbe on Parquet gave 1.62 / 13.62 / 2.16 locally and 1.24 / 9.99 / 1.85 remote. Vortex gave 9.72 / 50.18 / 16.66 and 5.77 / 37.54 / 11.91.
- Over 64 remote batches Vortex in table order gave 5.79 / 37.22 / 271.81 / 20.17. Parquet grouping eight vs 64 gave 11.52 vs 82.11. The cache saved reads but still repeated work on the same chunks.
