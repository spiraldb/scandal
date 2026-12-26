# Reads and region cost · ngates/sn-owner · 29 concepts
One gate visit joins across regions in address order within each source and evidence class. Eight adjacent bytes take one read.
Link prices gaps and caps joins per slot. The head gets first claim on padding. Only wanted bytes reach recipes.
Failed bytes still serialize admission. See [core-owner.md](../core-owner.md) for accounting and progress.

e0780a1f → worktree. Ohm 1.100.0-18 release, LTO off, 16 units. Counts first, 3 × 512 batches.
One quiet.sh session alternating versions by width, 3 × 1,024. Median summed thread CPU µs/batch
above paired raw, including device and drain. Reads per batch vary with wave size and clock feedback.
Dry runs freeze the clock and verify coverage. Both check sums, batches, recipes, bytes and refunds.
Bytes per batch in shape order are 262144, 262144, 264192, 6881280 and 1160.

| Shape workers | Resident µs | Device µs | Dry reads | Timed reads | Dry allocs | Dry locks |
|---|---:|---:|---:|---:|---:|---:|
| Large 1 | 4.2 → 3.5 | 21.5 → 13.0 | 4.00 → 1.00 | 4.00 → 0.31 | 46.3 → 35.3 | 6.0 → 5.5 |
| Small 1 | 5.0 → 4.4 | 21.1 → 16.5 | 4.00 → 1.09 | 4.00 → 0.45 | 47.4 → 36.5 | 6.0 → 5.7 |
| Dict 1 | 7.0 → 6.0 | 31.0 → 22.0 | 4.50 → 1.61 | 4.50 → 0.93 | 59.5 → 49.7 | 15.5 → 13.7 |
| Wide 1 | 197.2 → 120.1 | 491.1 → 282.4 | 105.00 → 105.00 | 105.00 → 77.89 | 668.1 → 404.2 | 27.0 → 23.7 |
| Files 1 | 4.0 → 2.7 | 16.5 → 10.7 | 2.00 → 2.00 | 2.00 → 2.00 | 34.4 → 26.1 | 4.2 → 4.2 |
| Large 8 | 8.0 → 5.7 | 52.1 → 34.3 | 4.00 → 0.38 | 4.00 → 1.06 | 45.5 → 33.6 | 4.7 → 4.4 |
| Small 8 | 11.7 → 5.3 | 59.8 → 38.7 | 4.00 → 0.52 | 4.00 → 1.07 | 45.9 → 33.9 | 5.1 → 4.9 |
| Dict 8 | 21.1 → 18.2 | 102.4 → 78.4 | 4.50 → 1.36 | 4.50 → 3.19 | 58.4 → 48.1 | 12.8 → 13.5 |
| Wide 8 | 247.0 → 171.8 | 945.8 → 526.7 | 105.00 → 72.66 | 105.00 → 80.67 | 661.1 → 438.4 | 29.7 → 24.0 |
| Files 8 | 5.8 → 4.3 | 49.7 → 35.3 | 2.00 → 2.00 | 2.00 → 2.00 | 34.3 → 26.1 | 4.3 → 4.4 |
| Large 32 | 13.6 → 11.1 | 77.4 → 63.4 | 4.00 → 0.49 | 4.00 → 1.48 | 44.9 → 33.3 | 4.9 → 4.9 |
| Small 32 | 14.9 → 12.6 | 78.6 → 63.0 | 4.00 → 0.59 | 4.00 → 1.38 | 45.1 → 33.8 | 5.4 → 5.7 |
| Dict 32 | 62.7 → 59.3 | 142.8 → 130.2 | 4.50 → 1.51 | 4.50 → 2.73 | 57.2 → 47.3 | 12.5 → 15.4 |
| Wide 32 | 301.3 → 208.9 | 1113.8 → 633.6 | 105.00 → 45.79 | 105.00 → 73.88 | 652.4 → 424.5 | 26.8 → 24.2 |
| Files 32 | 9.1 → 6.6 | 73.7 → 48.6 | 2.00 → 2.00 | 2.00 → 2.00 | 34.3 → 26.4 | 4.5 → 4.5 |

Wide missed 150 / 300 / 300 at 1 / 8 / 32 workers with 282.4 / 526.7 / 633.6 µs. Direct control gave 46.2 → 49.4, 46.4 → 55.8, 32.4 → 33.2 µs.
Moves into I/O per 1,024 Wide batches fell from 450 to 18 at 8 workers and from 122 to 19 at 32.
The high mark ignored move cost on empty queues. Dispatch samples include issue work and contention.
Hold the issuer through refill within 500 × learned move cost while another lease runs. A lone worker still switches.

## Wide at one worker
Amortized resident overhead fell from 620 to 378 ns/recipe. Device minus resident fell from 2,778 to 2,071 ns/physical read.
Baseline dry CPU samples with spins off, including resident, device and direct. Of 9,813 hits, 2,524 unresolved.
Across 9.54M recipes, Lease::drive 528, Layout::get 375, Job::runnable 267, make 253, slot 106,
Table::next 178, Run::run 130, Layout::slot 78. Each recipe also takes two supplied clock samples when timed.
Across 1.575M core reads, extent tree search 742 and range descent 322, offer 96, issue 85, watch 84,
resolve 75 and settle 52. Source::new 269 and Edge::bytes 98 include other arms. Inlining limits attribution.
Allocation stacks over 32 batches per arm, rounded and reconciled to dry counters including reallocations.
- 396 resident = 318 Value Arcs (one per recipe), 23 Layout::slot, 14 source, 10 ask/input growth,
  4 make and 27 remaining attach, drive, job, output and host allocations.
- Device added 272 = 105 backing and 105 charge Arcs, 18 pin/tree, 6 watch, 6 release, 7 issue,
  11 validation/replies/landing, 5 settle and 9 remaining file, queue and host allocations.
- Now 385 resident, 404 device. Private slots use indices, a flat edge vector and plain results.
  One waiter and exact success fit inline. Ranked vectors and stable extent indices replace repeated searches.
  Remaining costs include 318 opaque values, layout construction, dependency walks, validation and handoff.

Gatecost in thread µs, medians of 15 for refusal / landing / close alone / close after peer, 105 spans each.
- 2 workers 0.80 / 1.71 / 31.47 / 56.61 → 0.84 / 1.16 / 23.47 / 33.87
- 8 workers 1.22 / 2.89 / 35.83 / 59.80 → 0.90 / 1.92 / 23.81 / 40.16
- 32 workers 1.71 / 7.21 / 53.25 / 66.18 → 1.45 / 3.68 / 28.25 / 44.05
- 64 workers 1.43 / 7.87 / 59.56 / 66.32 → 1.29 / 6.01 / 36.50 / 48.05

99 core tests plus two floor checks. Five Loom models at two preemptions. 2,000 generated_cases.
20,000 each generated_scan and generated_reference. Parallel 2,000 each at 2/8/32. 5,097 one-slot pairs per mode.
Arrow, DuckDB, Lance, Parquet including nested and Vortex vs Serial at 1/2/8/32. 13 Tokio device tests.
Reader defaults then SCANDAL_CASE_COUNT=8 on final edits. No lineitem rerun or workspace build. Logs in /mnt/nvme/sn/bench/ownerreads (before and check).
