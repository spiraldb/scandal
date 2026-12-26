# Owner build · ngates/sn-owner
Regions own demand in rank and row order. One gate exit selects workers and registers Idle.
The bank asks weak routes in order. A completion can return another scan's reads.
A dropped read frees capacity and wakes eligible issuers. See core-owner.md for the 29 concepts.

## Paired floor
Ohm 1.100.0-18 release, LTO off, 16 units. Baseline a9a21b13 → this worktree.
Counts first, three rotations of 512 batches. CPU in one quiet.sh session, alternating
versions per width, three rotations of 1,024. Median summed thread µs per batch above
the matching raw control, including device and drain. Last three columns are device counts.

| Shape workers | Resident µs | Device µs | Reads | Allocations | Locks |
|---|---:|---:|---:|---:|---:|
| Large 1 | 5.5 → 4.5 | 18.6 → 20.2 | 1.00 → 4.00 | 38.38 → 46.34 | 4.50 → 5.99 |
| Small 1 | 5.9 → 4.7 | 20.0 → 21.2 | 1.00 → 4.00 | 38.45 → 47.45 | 4.53 → 5.98 |
| Dict 1 | 7.7 → 7.8 | 35.8 → 31.9 | 3.98 → 4.50 | 58.50 → 59.55 | 17.31 → 15.47 |
| Wide 1 | 175.6 → 194.2 | 508.5 → 490.0 | 105.00 → 105.00 | 676.11 → 668.11 | 29.00 → 27.00 |
| Files 1 | 3.5 → 3.4 | 14.1 → 15.6 | 2.00 → 2.00 | 32.38 → 34.35 | 2.18 → 4.19 |
| Large 8 | 8.0 → 7.3 | 48.1 → 49.2 | 1.00 → 4.00 | 38.00 → 45.26 | 3.79 → 4.67 |
| Small 8 | 6.7 → 8.0 | 47.2 → 47.1 | 1.00 → 4.00 | 38.58 → 45.86 | 4.25 → 5.35 |
| Dict 8 | 23.3 → 22.2 | 127.0 → 94.1 | 3.79 → 4.50 | 57.28 → 58.21 | 13.56 → 12.71 |
| Wide 8 | 189.8 → 187.6 | 896.8 → 878.1 | 105.00 → 105.00 | 670.08 → 661.12 | 30.29 → 28.50 |
| Files 8 | 5.3 → 6.3 | 37.0 → 58.3 | 2.00 → 2.00 | 32.44 → 34.31 | 2.44 → 4.31 |
| Large 32 | 13.9 → 13.0 | 78.4 → 70.5 | 1.00 → 4.00 | 37.17 → 44.84 | 4.25 → 5.00 |
| Small 32 | 16.2 → 13.2 | 90.1 → 69.2 | 1.00 → 4.00 | 37.65 → 45.12 | 4.43 → 6.08 |
| Dict 32 | 67.2 → 65.2 | 193.0 → 135.9 | 2.42 → 4.50 | 51.67 → 57.00 | 14.51 → 14.34 |
| Wide 32 | 298.3 → 289.6 | 1082.3 → 1019.3 | 105.00 → 105.00 | 656.50 → 651.49 | 29.55 → 25.18 |
| Files 32 | 7.2 → 6.9 | 60.6 → 58.2 | 2.00 → 2.00 | 32.41 → 34.47 | 3.32 → 4.64 |

Both arms check fingerprints, batch and recipe counts, byte coverage and final credit.
Bytes per batch in shape order are 262144, 262144, 264192, 6881280 and 1160.
Files uses separate objects and loses no joins. Eight adjacent one-byte regions on one
object now take eight reads instead of one. Large, Small and Dict also lose joins.
Wide counts a region through its last flight, even with 105 reads in the batch.
At 8, Files pays 21.3 µs more per batch alongside 1.87 more locks for individual claims.

Median changes into I/O per 1,024 device batches in shape order were 32, 39, 53, 465, 9
at 8 and 19, 18, 47, 115, 7 at 32. Wide still switches often at 8. Dispatch time includes waiting
and issuing. Median learned prices at 32 in ns were 153932, 100093, 75256, 930198, 219646.

Gatecost, 105 spans per region. Median thread µs of 15 for refusal / one landing /
close alone / close after a peer closed. Ordered map lookups still depend on tree depth.
- 2 workers 0.74 / 1.64 / 30.43 / 56.33
- 32 workers 1.46 / 4.86 / 43.78 / 60.98
- 64 workers 1.55 / 6.96 / 57.00 / 65.47

## Verification
- 88 core tests including 23 owner and 19 earlier review cases. Five Loom models at
  two preemptions include landing against exit and bank refill against front cancellation.
- 20,000 generated_scan and generated_reference each. 2,000 generated_parallel at each
  of 2, 8 and 32 workers. The judge races up to two workers in one step.
- 5,097 healthy one-slot pairs per mode, including one undriven. Nine overlap seeds
  including 1089 and 1834 repeated 300 times. Seed 5660 covers private failure expiry.
- Arrow, DuckDB, Lance, Parquet including nested, and Vortex against Serial. CI profile
  with Ohm defaults disabled. Final reader pass set SCANDAL_CASE_COUNT=8 after the
  default sweep. 13 Tokio device tests passed. The two active Naive witnesses
  still fail on delete reach and root positions pending the planner replacement.
- Failed bytes temporarily serialize frontier admission. Decoded weights debit the bank
  after allocation. A hard cap requires predeclared bounds and admission on refund.
- Logs and CSVs are in /mnt/nvme/sn/bench/ownerAB. No workspace or legacy scan suite.
