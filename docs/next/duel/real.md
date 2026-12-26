# Three engines on real scans

**First / core / cursor** in every cell. Each case uses the same DataFusion leaf
and device setup. Timings are milliseconds on node 1 under `quiet.sh`. Compare
arms within one case and worker count. At 32 workers the node has 16 hardware
threads. Each arm goes first once in three rounds. The table uses medians
except for kernel time (mean) and peak heap (separate run). Sleep is summed
across workers. Over ideal uses the original recording, including for V-T8,
whose replay now sends the bound halfway through the scan.

See [cursor host](../rounds/cursor-host.md#results-on-the-device) for acceptance
checks, read-count misses and the full tables at one and 32 workers. The
middle columns here are for eight workers. Raw logs and unrounded counts are
in `/mnt/nvme/sn/bench/duel/results-cursor-host`.

| Case | Wall 8 | Over ideal | CPU 8 (kernel) | All at work | Slept (read, peer) | Reads | Read MB | Peak MB | Handed | Visits | Wall 1 | Wall 32 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| V-T6 | 14.5 / 13.4 / 15.2 | 4.2 / 3.9 / 4.4 | 104 (13) / 75 (18) / 81 (14) | 3.1 / 2.9 / 3.0 | 2, 15 / 10, 17 / 17, 19 | 108 / 56 / 67 | 34.5 / 34.5 / 34.5 | 9.9 / 38 / 45 | 46 / 12 / 8 | 1130 / 1460 / 104 | 62 / 45 / 67 | 14.1 / 14.1 / 15.2 |
| V-T8 | 26 / 272 / 43 | 2.0 / 21 / 3.3 | 211 (24) / 287 (167) / 259 (25) | 1.1 / 10.5 / 3.3 | 0, 12 / 105, 14 / 51, 32 | 209 / 12 / 68 | 55.4 / 55.4 / 55.4 | 42 / 440 / 75 | 94 / 1 / 46 | 940 / 660 / 77 | 123 / 245 / 118 | 23 / 273 / 41 |
| V-T2 | 6.5 / 5.9 / 5.0 | 6.3 / 5.8 / 4.9 | 28 (2) / 26 (4) / 22 (1) | 1.7 / 1.5 / 1.8 | 0, 11 / 2, 7 / 5, 5 | 16 / 18 / 16 | 3.2 / 3.1 / 3.1 | 7.5 / 4.4 / 7.0 | 13 / 6 / 7 | 142 / 763 / 42 | 17.4 / 11.6 / 12.0 | 4.6 / 5.2 / 5.0 |
| V-T18 | 13.0 / 20 / 17.4 | 1.4 / 2.2 / 1.9 | 91 (7) / 105 (7) / 124 (5) | 0.9 / 1.0 / 0.5 | 0, 4 / 1, 25 / 4, 8 | 55 / 28 / 23 | 14.9 / 14.9 / 14.9 | 15.4 / 73 / 48 | 91 / 12 / 46 | 553 / 1047 / 21 | 70 / 109 / 87 | 10.0 / 15.2 / 13.5 |
| P-T12 | 36 / 68 / 30 | 3.1 / 5.9 / 2.7 | 276 (22) / 479 (37) / 205 (17) | 3.1 / 5.1 / 2.5 | 1, 13 / 2, 17 / 4, 24 | 263 / 616 / 193 | 39.7 / 39.8 / 39.7 | 10.5 / 23 / 108 | 49 / 49 / 49 | 1754 / 13687 / 132 | 184 / 240 / 114 | 32 / 63 / 25 |
| P-top | 26 / 32 / 60 | 1.0 / 1.3 / 2.4 | 212 (30) / 213 (24) / 449 (51) | 1.3 / 9.9 / 0.7 | 2, 10 / 4, 10 / 13, 6 | 110 / 101 / 212 | 63.3 / 55.5 / 116.4 | 31 / 39 / 99 | 29 / 25 / 24 | 937 / 2549 / 165 | 248 / 233 / 241 | 29 / 27 / 83 |
| P-T6 | 40 / 81 / 37 | 2.2 / 4.5 / 2.0 | 319 (26) / 424 (32) / 256 (21) | 2.9 / 3.0 / 2.1 | 1, 18 / 20, 129 / 7, 31 | 296 / 373 / 196 | 48.1 / 48.1 / 48.1 | 8.7 / 24 / 110 | 49 / 49 / 8 | 1706 / 9791 / 108 | 208 / 441 / 164 | 37 / 59 / 30 |
| P-page | 43 / 47 / 42 | 4.2 / 4.7 / 4.1 | 162 (16) / 176 (20) / 188 (28) | 28 / 4.9 / 3.4 | 43, 130 / 53, 145 / 34, 102 | 25 / 28 / 17 | 42.2 / 42.2 / 42.2 | 52 / 91 / 149 | 5 / 5 / 5 | 349 / 1463 / 38 | 112 / 110 / 93 | 41 / 41 / 40 |
| P-group | 149 / 176 / 115 | 13.9 / 16.4 / 10.7 | 153 (23) / 179 (17) / 159 (18) | 97 / 57 / 73 | 119, 910 / 86, 1129 / 82, 596 | 11 / 11 / 3 | 39.4 / 39.4 / 39.4 | 49 / 157 / 159 | 1 / 1 / 1 | 203 / 5080 / 9 | 135 / 160 / 104 | 144 / 168 / 115 |
| P-sparse | 86 / 107 / 83 | 1.6 / 2.0 / 1.5 | 689 (49) / 818 (47) / 639 (46) | 1.5 / 2.5 / 2.3 | 1, 24 / 2, 29 / 8, 33 | 273 / 467 / 157 | 116.7 / 114.8 / 121.6 | 45 / 82 / 386 | 49 / 63 / 49 | 1339 / 12761 / 135 | 524 / 672 / 506 | 76 / 94 / 74 |
| V-sparse | 11.0 / 23 / 24 | 1.5 / 3.1 / 3.4 | 110 (42) / 117 (41) / 124 (38) | 2.2 / 2.0 / 2.5 | 2, 8 / 34, 4 / 41, 19 | 135 / 189 / 180 | 95.4 / 95.4 / 95.4 | 33 / 15.5 / 104 | 46 / 46 / 171 | 874 / 5229 / 165 | 33 / 37 / 53 | 12.0 / 24 / 22 |
| V-C2 | 77 / 123 / 51 | 1.3 / 2.1 / 0.9 | 609 (34) / 661 (32) / 399 (17) | 17.3 / 1.5 / 1.1 | 0, 2 / 2, 68 / 5, 8 | 442 / 332 / 219 | 60.9 / 60.9 / 60.9 | 5.8 / 91 / 23 | 1500 / 136 / 8 | 5899 / 7683 / 135 | 420 / 569 / 305 | 53 / 78 / 37 |
| P-LIKE | 181 / 209 / 186 | 1.3 / 1.5 / 1.3 | 1538 (116) / 1482 (98) / 1530 (117) | 1.1 / 2.9 / 0.6 | 3, 12 / 20, 85 / 16, 14 | 180 / 180 / 180 | 285.9 / 285.9 / 285.9 | 152 / 128 / 528 | 144 / 144 / 8 | 1498 / 5299 / 114 | 1243 / 1290 / 1252 | 129 / 134 / 135 |
| V-limit | 65 / 3632 / 34 | 30 / 1656 / 15.3 | 420 (131) / 4772 (549) / 69 (13) | 1.9 / 6.7 / 6.7 | 66, 99 / 26, 9806 / 35, 86 | 225 / 120 / 133 | 216.3 / 30.7 / 30.7 | 165 / 54 / 38 | 1 / 8 / 5 | 1086 / 961894 / 162 | 56 / 3110 / 33 | 68 / 6738 / 28 |
| P-T6-30ms | 1493 / 999 / 447 | 23 / 15.7 / 7.0 | 384 (43) / 494 (42) / 288 (45) | 32 / 34 / 33 | 11486, 26 / 7386, 88 / 3259, 34 | 476 / 381 / 196 | 48.1 / 48.1 / 48.1 | 5.5 / 25 / 96 | 49 / 49 / 8 | 3358 / 10919 / 88 | 1069 / 10926 / 592 | 1192 / 858 / 437 |
| V-T6-30ms | 279 / 224 / 286 | 4.5 / 3.6 / 4.6 | 118 (21) / 88 (20) / 93 (18) | 32 / 64 / 64 | 2087, 8 / 1668, 24 / 2166, 22 | 56 / 53 / 72 | 34.5 / 34.5 / 34.5 | 20 / 33 / 47 | 46 / 12 / 8 | 1312 / 1536 / 80 | 340 / 221 / 389 | 251 / 224 / 223 |
| P-hits | 265 / 238 / 222 | 2.2 / 1.9 / 1.8 | 1681 (142) / 1537 (225) / 1738 (415) | 4.9 / 9.4 / 3.9 | 12, 39 / 21, 67 / 61, 65 | 46 / 18 / 8 | 288.6 / 288.6 / 288.6 | 624 / 626 / 1267 | 61 / 18 / 18 | 1093 / 1724 / 12 | 1362 / 1191 / 1390 | 181 / 196 / 164 |
| P-hits-ord | 254 / 242 / 299 | 2.1 / 2.0 / 2.5 | 1678 (125) / 1432 (140) / 1482 (189) | 5.9 / 76 / 6.0 | 14, 36 / 1, 115 / 810, 34 | 46 / 18 / 10 | 288.6 / 288.6 / 288.6 | 496 / 780 / 850 | 61 / 18 / 18 | 1244 / 1327 / 27 | 1386 / 1199 / 1381 | 177 / 179 / 155 |
| V-hits | 158 / 175 / 242 | 2.4 / 2.6 / 3.7 | 1253 (116) / 997 (104) / 1571 (142) | 2.7 / 12.0 / 1.4 | 5, 7 / 13, 8 / 58, 6 | 382 / 599 / 32 | 229.6 / 228.1 / 227.8 | 316 / 671 / 400 | 72 / 16 / 237 | 1369 / 130425 / 30 | 893 / 642 / 1131 | 123 / 220 / 207 |

## Original two-engine replay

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
