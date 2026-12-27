# Direct gather

Joined 30d1561c9. Only pages.rs imports conflicted. Kept AggRequest for exact extrema and left the moved decoder imports in decode.
I would use direct for sparse lookups. Scan shares more work over a long shuffle. Neither offers a hard memory cap.

One pinned visible file, three scheduling concepts. Batches own output slots. Blocks carry waiting (batch, ordinal, lane) triples. Last arrivals enqueue ready blocks. The last worker gathers duplicates and releases scatter state before ordered delivery. To add deletes and residuals, test distinct group lanes before payload and mark excluded ordinals missing.

673 production lines in gather, 54 in bench/race/direct.rs. Through scan has 527 in gather. 4f9323004 and 721546692 moved 1,753 lines into shared decode and reads, net +107. Scan keeps urgency and cutoffs and pays a subscriber parameter and an Arc for traffic. Cleaner boundary, no scan speed claim. Both use the scan side's link-priced fixed records, whole-page decision and flight credit.

Admission starts with the head plus enough lanes to fill read seats. Delivery buys a longer lead. The host lends addresses. Keep paid ranges on this root until space is needed. Different lanes can still repeat setup and decode. Charge reads at pull, reserve maps, slots, selections, layouts and codec pieces, compact indirect results before scatter. Estimates miss allocator and codec internals. A committed head can borrow.

## Direct / scan

Ohm e5b3b356c / 4db74e479. Medians of three alternating rounds in one quiet session, 65,536 rows in batches of 1,024, all announced, eight workers, 64 MiB. Remote adds 30 ms at 1 GB/s. Decode measures array bytes including views before scatter. CPU includes verification.

| File | First ms | k rows/s | Max gap ms | Read B/row | Decode B/row | CPU µs/row | Charged MiB | RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Parquet local | 2.8 / 9.0 | 1928 / 1583 | 5 / 13 | 11 / 11 | 632 / 169 | 1.29 / 0.71 | 13 / 13 | 46 / 47 |
| Parquet remote | 63 / 70 | 528 / 630 | 31 / 13 | 15 / 11 | 632 / 169 | 1.31 / 0.75 | 14 / 13 | 46 / 48 |
| Vortex local | 1.6 / 2.5 | 2179 / 2038 | 4 / 11 | 20 / 20 | 145 / 41 | 1.00 / 0.63 | 14 / 13 | 41 / 47 |
| Vortex remote | 32 / 33 | 1114 / 1033 | 4 / 11 | 20 / 20 | 145 / 41 | 0.94 / 0.66 | 13 / 13 | 40 / 46 |
| Lance local | 6.8 / 6.9 | 170 / 191 | 86 / 132 | 1026 / 1027 | 1024 / 1024 | 20.06 / 16.60 | 61 / 49 | 96 / 103 |
| Lance remote | 73 / 75 | 76 / 122 | 151 / 166 | 6562 / 3826 | 1024 / 1024 | 7.21 / 4.68 | 64 / 75 | 143 / 134 |

Lance remote took 482 / 174 reads. Eight ahead at 256 MiB reversed the result at 184 / 136 k rows/s. In a separate paired session, 1,024 cold local Parquet positions took 65 / 406 ms at 68 / 88 MiB charged and 122 / 304 MiB RSS.

Another paired session, 32 positions remote. Cold Parquet, Vortex and Lance took 97 / 127, 68 / 101 and 62 / 93 ms. Warm took 3.27 / 6.07, 1.15 / 2.29 and 0.77 / 1.53 ms with no reads. RandomProbe took 160, 109 and 72 ms cold, native Lance 128 ms. References have their own schedulers.

## Limits and checks

All 396 cases matched the oracle and released credit (31,631,688 rows). Over budget in 1/144 epochs, 9/216 lookups and 4/12 quarters. At 64 MiB, peak charge reached 73.2 MiB and process RSS reached 385 MiB including host and allocator. One warm Vortex lookup reached 273.7 MiB on 256 MiB. Large shuffles expose repeated work. Local Parquet at 64 MiB decoded 12,619 / 3,015 B per row. Remote Lance at 64 MiB took 231,179 / 53,469 reads. Direct paused up to 4.5 s between batches on large Parquet.

One risk in scan (gather/mod.rs:144–162,308–311). A cancelled member of a live window may still fail its neighbours on a private page error. This is a reading of the code. Direct tests that case.

009123f92 stops partial refunds waking waiters while the same head still owes credit. Simulator seed 1992 fell from 329,006 active steps on 7b10960e7 to 82,699 under the unchanged 300,000 ceiling. Passed 18 Loom models, gather, contracts, positions, core and list tests, both mixed generators and all simulator modes. Randomized runs used 2,000 cases. The simulator rerun used serial tests and opt-level 1 after loaded debug timeouts.

Raw runs and paired medians are in /mnt/nvme/sn/bench/race/repaired/driver-results.tar.gz. Compare wall times only within each paired session.
