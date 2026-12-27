# Gather through Scan

Four pieces, 527 Rust lines in `gather` plus 96 net elsewhere. Excludes tests and shared fixed-record pricing (9414c0468). No format edits.

- The queue borrows immutable root positions. Start the first batch alone. Admit later batches by measured row width, room for a second copy and the position maps.
- A window sorts (position, ordinal) pairs and scans distinct positions once on the pinned plan. Later arrivals wait.
- Merge compact Arrow parts with those pairs. Interleave on demand in request order including duplicates. Stalls pin one window. Delivered batches carry their charges.
- Retain paid unnamed reads on this handle while leaving as much free as retained. Evict for known demand. Later scans still plan and decode.

Cancel skips delivery, retiring the scan if all members cancel. Required failure stops pulls. For deletes and residuals, keep the visibility mask, pass `Query.filter` and mark missing ordinals. Today positions must be valid.

## Does the union delay delivery?

Ohm, `/mnt/nvme/sn/bench/race/repaired`, scan 4db74e479 (`flow`). Medians of three rounds per quiet session. Unless stated, 65,536 rows in batches of 1,024, all announced, 8 workers, 64 MiB, simulated 30 ms and 1 GB/s.

Starting alone cut Lance first delivery from 127 to 7 ms local and 161 to 70 ms remote (`flow-first.csv`). Parquet sometimes paid an extra trip for refinement. With eight ahead and 256 MiB, starting alone cost Lance 539 versus 150 ms per epoch. Sparse first reads can leave fragments where later batches need whole pages.

All / eight / one ahead (`flow-window.csv`) decoded 169 / 775 / 4,866 B per row on Parquet and 41 / 207 / 1,325 on Vortex. Lance decoded 1,024 each time but read 3,733 / 9,840 / 20,198. Its longest gaps were 164 / 185 / 94 ms.

## Scan / direct

`flow-shared.csv` pairs scan with direct 26e797947 on the same scan memory bank and fixed-page policy. Both can take a whole page if every gap costs less than a request and input plus selection fits half the bank. CPU includes verification. Decode counts array bytes before scatter, including backing behind views.

| File | First ms | k rows/s | Max gap ms | Reads | Read B/row | Decode B/row | CPU µs/row | Charged MiB | RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Parquet | 39 / 63 | 836 / 515 | 13 / 32 | 1 / 9 | 11 / 14 | 169 / 632 | 0.75 / 1.37 | 13 / 14 | 48 / 45 |
| Vortex | 33 / 32 | 1,047 / 1,087 | 11 / 4 | 1 / 4 | 20 / 20 | 41 / 145 | 0.64 / 0.97 | 13 / 16 | 47 / 40 |
| Lance | 73 / 72 | 119 / 83 | 162 / 109 | 173 / 448 | 3,791 / 6,742 | 1,024 / 1,024 | 4.44 / 6.57 | 71 / 64 | 132 / 138 |

Scan exceeded 64 MiB on Lance. At 256 MiB both fit. All announced gave 297 / 221 k rows/s (`flow-common.csv`), eight ahead gave 138 / 201 (`flow-shared.csv`). For 32 large-file positions, scan lost about one remote trip cold on every format. Warm Lance took 1.39 / 0.71 ms despite zero reads (`flow-common.csv`).

## Limits and checks

All 396 scan cases matched the oracle and returned credit. Head borrowing and underestimated allocations exceeded 64 MiB in 5/144 epochs, 9/216 lookups and 4/12 large quarters. Peak charge reached 100 MiB, process RSS 583 MiB at that budget. Reserving another page still overshot and cost a third of eight-ahead throughput (`space-trial.csv`). The 1M-row Lance file saw a 3.1 s gap in its remote quarter.

I would use direct for sparse lookups and short notice. Keep unions for bulk demand where a long pause between windows is acceptable. The scan cannot promise a hard cap.

107 scan and 13 core tests passed, plus 2,000 cases each in both scan generators and the legacy generator. The 32-seed gather oracle mixed cancellation, dropped reads and held output within 64 KiB. RandomProbe (36 cases) and native Lance (12) used their own schedulers with one batch ahead. Neither exposes comparable decode or bank counts.
