# Index lookup and shuffled reads

[Decision and lookup numbers](../probes.md). No engine changes. Disposable examples, fixtures and raw counters in `/mnt/nvme/sn/bench/lookup` at 7bb658f96.
Ohm 1.100.0-18 release, defaults and LTO off, 16 codegen units. One scan worker, eight cores allowed under quiet.sh. Local or simulated 30 ms per request, 1 GB/s shared, 30 MB burst. OS pages may be warm.
Start after open with inputs ready. Include filter and row set construction, Arrow conversion and checking. Positions contain just the hits. We excluded the cost of the external index. Old probes ran only as controls.
All 256 cases in `matrix.csv` matched expected IDs. K = 32, 1,024, 32,768 or 1,000,000. Contiguous from one third in or uniform with jitter per stratum, all present or alternate keys shifted by one. Three rounds through 32K, one at 1M plus two repeated comparisons (`paired-*`).
Parquet uses Zstd and page statistics. Vortex uses the default writer. The 64-byte text starts with the hex key and has a repetitive suffix. Also used it for string lookup (`astr`) and wide projection (`aw`). `micro` isolates proof and membership.

## Shuffled positions

Take the first 64 batches of 1,024 from a seeded permutation without replacement. Scatter and check every text byte. Lance 2.2 has 1,048,576 vectors of 256 float32 values. Copy all lanes and check the row ID in lane zero.
Cells give **bytes read per row / decode units per 1,024 rows / CPU µs per row / peak process MiB**. Peak includes setup. See `training.csv` for requests, elapsed time, peak RSS and Cursor memory charges.
Group 1, 8 or 64 batches per Cursor scan or native Lance take (`FileReader::read_tasks` with indices). RandomProbe keeps a 256 + 8 MiB cache across separate batches.
Compare decode counts within each method. Cursor counts column decoder calls, RandomProbe projection chunks and Lance take output tasks. The latter two hide Lance's inner decoder work.

| Input | One | Eight | 64 | RandomProbe |
|---|---:|---:|---:|---:|
| Parquet local | 51552/10/599/172 | 7533/1.25/65/188 | 942/0.16/10/192 | 942/512/318/662 |
| Parquet 30 ms | 49937/10/670/645 | 7533/1.25/71/268 | 942/0.16/11/260 | 942/512/309/661 |
| Vortex local | 137041/511/91/40 | 21438/80/17/41 | 2680/10/3/46 | 2680/511/47/213 |
| Vortex 30 ms | 137288/511/111/78 | 21438/80/20/111 | 2680/10/3.7/76 | 2680/511/47/213 |
| Lance local | 16388/128/15/41 | 16860/16/10/50 | 12746/2/7.7/120 | 1523/1/13/51 |
| Lance 30 ms | 16466/128/51/45 | 17072/16/40/58 | 12903/2/12/134 | 1523/1/38/52 |
| Lance take local | 1034/1/10/41 | 1102/1/11/60 | 1551/1/11/171 | — |
| Lance take 30 ms | 1034/1/32/39 | 1102/1/33/60 | 1551/1/29/132 | — |

The table uses one pass except for Vortex remote and Lance local (medians of three). Rates below are median **thousands of rows/s**, three alternating rounds per comparison in one session.
- Over eight batches, separate scans / one union / RandomProbe on Parquet gave 1.62 / 13.62 / 2.16 locally and 1.24 / 9.99 / 1.85 remote. Vortex gave 9.72 / 50.18 / 16.66 and 5.77 / 37.54 / 11.91.
- Over 64 remote batches Vortex in table order gave 5.79 / 37.22 / 271.81 / 20.17. Parquet grouping eight vs 64 gave 11.52 vs 82.11. Caching saved reads. Separate batches still repeated work on the same chunks.
- Over 64 local Lance batches Cursor gave 65.6 / 99.8 / 130.0, RandomProbe 88.6 and native take 199.8 / 200.3 / 213.8. Over eight remote batches separate scans / one union / RandomProbe gave 3.32 / 5.17 / 3.74. Native take gave 3.85 / 4.09.
- Grouping all 64 remotely reversed the local win. Cursor delivered 43.91 vs native 5.54. Cursor read 846 MB in 5,519 requests vs 102 MB in 47,467. Both allowed up to 128 requests in flight.

[Fixed records](../../../crates/scandal-next-lance/src/full_zip.rs) are grouped into [16 KiB runs](../../../crates/scandal-next/src/policy.rs) before scheduling. One scattered vector can bring 15 unwanted neighbours. A new driver with the same cuts would inherit that cost.
These are prefixes. We did not time a full epoch, train a model or implement either proposed driver. The experiment establishes reuse and the cost of read size. It leaves first-batch latency under a memory cap open.
