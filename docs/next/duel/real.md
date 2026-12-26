# Both engines on real scans

`crates/scandal-next-datafusion/examples/duel.rs`. SQL plans once, then the one `NextExec` leaf runs by itself: a partition for each worker on its own Tokio thread, asleep unless the host's wake reaches it. Arrow batches are dropped.

- Build and run: `/mnt/nvme/sn/bench/duel/build.sh`, `run.sh [--workers 8] [--only V-T6,P-T12] [--rounds 3]` (quiet cores, two minutes at most). All cases at 8 take 75 s.
- Record: `recordall.sh` writes `/mnt/nvme/sn/bench/duel/<case>/`, fields in [duel-record.md](../duel-record.md). `--make` writes the files of P-page and P-group. `--plan` and `--capture` show the leaf and its tips. `table.py` prints the table below, `results/{1,8,32}` have all columns.
- Every pair gave the same rows or sums. Joins tell all before the first row, a top N replays the 17 bounds in `P-top/tips`.

First engine / new core, ms, medians of three rounds. Slept is summed over workers.

| Case | Wall 8 | Over ideal | CPU 8 (kernel) | All at work | Slept: read, peer | Reads | Peak MB | Handed | Visits | Wall 1 | Wall 32 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| V-T6 | 13.7 / 205 | 3.7 / 56 | 95 (13) / 254 (31) | 3.0 / 48 | 2, 14 / 19, 1046 | 110 / 86 | 9.8 / 44 | 46 / 733 | 1165 / 28003 | 57 / 173 | 14.0 / 236 |
| V-T8 | 30 / 262 | 2.3 / 20 | 236 (29) / 286 (170) | 1.2 / 5.8 | 0, 10 / 22, 11 | 218 / 27 | 29 / 440 | 94 / 1 | 936 / 804 | 147 / 220 | 26 / 280 |
| V-T2 | 5.1 / 10.7 | 5.0 / 10.3 | 23 (2) / 14.7 (5) | 1.2 / 1.3 | 0, 5 / 1, 3 | 17 / 13 | 19.3 / 35 | 13 / 1 | 155 / 235 | 16.1 / 9.4 | 3.8 / 24 |
| V-T18 | 13.3 / 19.3 | 1.5 / 2.1 | 88 (4) / 100 (5) | 0.9 / 2.5 | 0, 4 / 0, 24 | 55 / 55 | 12.1 / 74 | 91 / 11 | 549 / 1092 | 73 / 117 | 10.3 / 18.1 |
| P-T12 | 33 / 62 | 2.8 / 5.3 | 250 (20) / 441 (50) | 4.2 / 3.4 | 1, 12 / 1, 16 | 277 / 607 | 8.9 / 22 | 49 / 49 | 1838 / 13657 | 169 / 234 | 30 / 67 |
| P-top | 30 / 36 | 1.2 / 1.4 | 238 (23) / 270 (24) | 1.2 / 11.8 | 2, 9 / 3, 10 | 113 / 108 | 24 / 37 | 30 / 41 | 952 / 2574 | 263 / 148 | 30 / 30 |
| P-T6 | 41 / 73 | 2.2 / 4.0 | 319 (24) / 436 (43) | 3.1 / 5.0 | 1, 16 / 6, 32 | 303 / 479 | 9.5 / 25 | 49 / 144 | 1730 / 12770 | 205 / 267 | 41 / 108 |
| P-page | 37 / 37 | 3.7 / 3.7 | 138 (14) / 142 (11) | 2.4 / 9.6 | 32, 125 / 17, 74 | 25 / 28 | 61 / 84 | 5 / 5 | 379 / 1337 | 111 / 125 | 42 / 44 |
| P-group | 139 / 195 | 13.0 / 18.2 | 144 (13) / 198 (38) | 96 / 126 | 77, 888 / 73, 1073 | 11 / 11 | 42 / 156 | 1 / 1 | 183 / 4951 | 136 / 164 | 157 / 204 |
| P-sparse | 90 / 111 | 1.7 / 2.0 | 730 (53) / 826 (39) | 3.2 / 5.3 | 1, 25 / 2, 22 | 272 / 438 | 40 / 74 | 49 / 61 | 1317 / 13462 | 506 / 671 | 89 / 115 |
| V-sparse | 10.3 / 16.4 | 1.4 / 2.3 | 101 (43) / 110 (43) | 1.9 / 1.7 | 2, 8 / 1, 3 | 164 / 273 | 28 / 17.8 | 46 / 46 | 957 / 3397 | 34 / 34 | 12.0 / 21 |
| V-C2 | 89 / 901 | 1.5 / 15.6 | 660 (36) / 4432 (179) | 40 / 2.9 | 0, 2 / 2, 293 | 442 / 550 | 6.5 / 17.5 | 1500 / 12177 | 5918 / 316487 | 457 / 3211 | 69 / 1400 |
| P-LIKE | 197 / 203 | 1.4 / 1.4 | 1638 (109) / 1508 (107) | 1.2 / 0.7 | 4, 12 / 7, 46 | 180 / 180 | 159 / 140 | 144 / 144 | 1492 / 5415 | 1211 / 1261 | 134 / 135 |
| V-limit | 51 / 4017 | 23 / 1831 | 344 (82) / 5137 (505) | 2.2 / 6.6 | 22, 67 / 15, 10828 | 209 / 132 | 148 / 54 | 1 / 8 | 951 / 963839 | 64 / 3045 | 64 / 6886 |
| P-T6-30ms | 1521 / 1562 | 24 / 24 | 351 (40) / 432 (35) | 32 / 33 | 11707, 18 / 11881, 102 | 475 / 362 | 7.0 / 19.6 | 49 / 129 | 3454 / 15244 | 1071 / 10774 | 1160 / 1737 |
| V-T6-30ms | 249 / 683 | 4.0 / 10.9 | 107 (19) / 287 (27) | 32 / 310 | 1866, 7 / 3645, 1166 | 51 / 62 | 21 / 44 | 46 / 733 | 1306 / 27809 | 340 / 634 | 250 / 728 |
| P-hits | 307 / 225 | 2.5 / 1.8 | 1759 (163) / 1479 (174) | 5.3 / 1.2 | 12, 42 / 6, 52 | 46 / 18 | 548 / 818 | 61 / 18 | 985 / 1537 | 1476 / 1266 | 183 / 230 |
| P-hits-ord | 273 / 206 | 2.3 / 1.7 | 1734 (121) / 1442 (131) | 4.8 / 10.4 | 17, 55 / 5, 133 | 46 / 18 | 561 / 735 | 61 / 18 | 1663 / 1521 | 1628 / 1313 | 215 / 217 |
| V-hits | 158 / 192 | 2.4 / 2.9 | 1287 (99) / 1087 (166) | 2.7 / 12.4 | 6, 7 / 2, 5 | 425 / 622 | 313 / 840 | 72 / 16 | 1410 / 165460 | 1206 / 626 | 132 / 273 |

## What holds each back, at 8 workers (first engine; new core)

- **V-T6**: work ends after 14 ms at 3.7× the ideal; the core makes 733 partials for 46 and its workers sleep 1,046 of 1,639 ms while only a peer works.
- **V-T8**: nothing large; the core makes one batch of the table (440 MB), its other workers have ended for 1,527 of 2,095 ms, and it spends 170 ms in the kernel on 70,000 page faults.
- **V-T2**: starting is about a quarter of 5 ms; the core again makes one batch, and the median hides 10.6 to 21 ms.
- **V-C2**: 1.5×; the core makes 12,177 partials with 316,000 visits. Its wall jumps between 261 and 910 ms with the same counts, which I can't explain.
- **V-T18**: 1.5×; the core hands over 11 groups for 91 and sleeps more on peers.
- **P-T12, P-T6**: waits are small in both, CPU is the difference: the core takes 1.8× and 1.4×, with 2.2× and 1.6× the reads for the same bytes.
- **P-LIKE**: decoding, 1.4× in both.
- **P-hits, ordered or not**: the first engine wakes late (351 to 545 ms) and has 61 batches; the core is 1.3× faster in larger batches, with 1.3 to 1.5× the memory.
- **V-hits**: the core's workers run out early (256 ms after their last step), with 2.7× the memory and 165,000 visits.
- **P-top**: 1.2×; the core has its last worker at work after 12 ms, not 1.
- **V-limit**: the first engine reads 212 MB where 30 would do; the core reads 31 MB but makes 964,000 visits and takes 4 s.
- **30 ms store**: reads decide: on Parquet both sleep on them for 95% of the time. The core at one worker takes 10.8 s for 346 reads, as if one at a time. On Vortex it adds 1,166 ms of sleep on peers.
- **P-page**: five row groups of one page for each column, the last one tiny, so four pieces for eight workers in both. **P-group**: one piece of 6 M rows in both, so one worker works, though the recording has 1,148 stretches that could be apart.
- **P-sparse, V-sparse**: CPU, not waiting. On Vortex 43 ms of it is copying 95 MB out of the page cache.

## Where the core's extra CPU goes: Parquet T6

It is user time in the engine, not wakes, faults or contention: 113 of 133 ms at eight workers (means) are user time and there are no faults. The other 20 ms are kernel time, beside 1,800 more sleeps and 180 more reads. With all eight workers on one CPU, where nothing runs in parallel, it stays (260 / 385 ms), and at one worker it is 221 / 253. So it comes with having eight workers, not with their running together. Whether it is more instructions or more cache misses I can't tell: the counters are closed here (`perf_event_paranoid` 4). In the cases with many visits it is mostly 5 to 18 µs for each visit the first engine doesn't make, `core_visit_ns` in the recordings. That is a correlation.

## Where not to trust it

- 32 workers ran on 16 threads, because the whole machine would have stopped other work. Counts hold, times don't. At one worker V-C2, P-LIKE, V-limit and the 30 ms cases are one round, at 32 V-C2 and V-limit.
- "Over ideal" is a scale, not a goal: `needs_cpu_ns` leaves out calls, copying and Arrow, and moves by up to 15% between recordings. The device's part assumes that any reads can be joined, so the 30 ms cases can't reach 1. For a limit it is the first ten rows in file order, and a run in another order can beat P-top's.
- Only the core says why it waits in detail. The first engine's `frontier` covers most of its waits. Reader threads of the core count as CPU, not as workers.
- Counting costs up to about 5%, within the noise. Instructions per cycle are blank. Rows with deletes, lists and unnest can't be recorded.
