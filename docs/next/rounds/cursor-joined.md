# Joined cursor

Merged ngates/sn-cursor at e736454e into ngates/sn-cursor-host at
4bd2dcda. Both the pinned-image example and the DataFusion host now
drive the same page subscriptions, decisions, credit, delivery and
terminal row count. The image supplies bytes at registration. The
device puts requests on its pending queue. The scan shares one price
book, with immutable reader snapshots and compare-and-swap updates.
The measured grain and spare-on-sleep rule are in the scheduler.
Whole aligned groups use the existing bank charge, refunded on drop.
The dense cold estimate includes two expanded views and encoded spans.
Storage for page ends is still planned a file at a time.

Stretches use the maximum page width within each file. A limit follows
the next test page boundary so it can stop without opening a second page
to complete a stretch. Ordered reverse completion now gives three
five-row-width handoffs (5, 5, 2) for the same twelve positions. Decoded
pages are released after the last intersecting handoff.

Unbounded cursor Loom and its log check passed, including the landing
model (8,136 schedules). Both 2,000-case suites and the nine other
lattice cursor regressions passed after reconciliation.

## Reading the counters

The existing Visits figures are **not comparable**. The first engine
instruments its shared locks. Core instruments its gates. Cursor
increments the gate counter at bank submission but omits its local
page, seat, stretch and column mutexes, atomic state changes and queues.
None of the three counts all atomic operations. Omit Visits from the
comparison. Use the read events, worker time, process CPU and minor
faults instead.

Each check run records per-column pages, input rows, returned array
bytes, slices, filters, concatenations and elapsed decode nanoseconds
in projection then filter-only order. Returned bytes include backing
storage and deferred representations. A filter is a positional gather
request. A slice alone requires no gather. The folds vector records group
table evaluations, partial rows, elapsed group nanoseconds and elapsed
handoff nanoseconds including grouping. The timer includes scheduling
delays. These are separate observations from the timed medians.

## Before the second review changes

At 9c3d8d78, the 19 checks agreed at both worker counts. Each cell gives
first / core / cursor. The ratio divides cursor wall time by the faster
control in the same three-round quiet.sh session. Times are milliseconds.
The geometric mean is 0.876 at one and 0.958 at eight. V-hits hands over
two batches with 181 concatenations across 105 columns, despite reading
811 pages. Its one-worker ratio is 1.19 and its eight-worker ratio is
4.27. V-sparse ties at one and costs 1.46 at eight.

The Ohm release build used 16 codegen units and no LTO. Raw logs are
in bench/duel/results-cursor-merged. Count the three implementation
directories as in review 2, excluding tests, at 1,572 lines.

| Case | Wall 1 | × best | Over ideal | CPU 1 (kernel) | All at work | Sleep (read, peer) | Reads | MB | Peak MB | Handed | Minor faults |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| V-T6 | 56.6 / 39.9 / 43.3 | 1.09 | 2.03 / 1.43 / 1.55 | 67 (10) / 45 (13) / 53 (14) | 0.4 / 0.5 / 0.5 | 0, 0 / 7, 0 / 3, 0 | 107 / 16 / 16 | 34.5 / 34.5 / 34.5 | 3.0 / 46 / 38 | 46 / 1 / 1 | 53 / 464 / 1291 |
| V-T2 | 17.5 / 10.8 / 10.0 | 0.93 | 2.12 / 1.31 / 1.21 | 18.8 (1) / 10.8 (1) / 10.0 (1) | 0.4 / 0.4 / 0.4 | 0, 0 / 1, 0 / 1, 0 | 20 / 3 / 4 | 3.2 / 3.1 / 3.1 | 1.9 / 5.5 / 3.7 | 13 / 1 / 7 | 0 / 0 / 0 |
| P-T6 | 203.0 / 460.5 / 165.5 | 0.82 | 1.40 / 3.17 / 1.14 | 224 (13) / 459 (18) / 182 (18) | 0.4 / 0.5 / 0.4 | 0, 0 / 15, 12 / 1, 0 | 226 / 359 / 196 | 48.1 / 48.1 / 48.1 | 1.6 / 3.5 / 60 | 49 / 49 / 1 | 0 / 0 / 6 |
| P-T12 | 167.3 / 215.3 / 110.8 | 0.66 | 1.82 / 2.35 / 1.21 | 183 (18) / 235 (15) / 125 (12) | 0.3 / 0.4 / 0.4 | 0, 0 / 0, 0 / 1, 0 | 258 / 326 / 212 | 39.7 / 39.7 / 39.7 | 6.2 / 5.2 / 56 | 49 / 49 / 49 | 0 / 0 / 0 |
| P-LIKE | 1208.5 / 1235.6 / 1293.1 | 1.07 | 1.07 / 1.09 / 1.14 | 1299 (97) / 1325 (95) / 1379 (97) | 0.2 / 0.3 / 0.3 | 0, 0 / 1, 0 / 10, 1 | 180 / 180 / 180 | 285.9 / 285.9 / 285.9 | 31 / 84 / 77 | 144 / 144 / 1 | 7182 / 3535 / 3035 |
| P-hits | 1425.1 / 1234.2 / 1449.8 | **1.17** | 1.45 / 1.26 / 1.48 | 1512 (90) / 1425 (179) / 1450 (238) | 0.5 / 0.5 / 0.5 | 2, 0 / 1, 0 / 186, 0 | 47 / 18 / 4 | 288.6 / 288.6 / 288.6 | 144 / 340 / 506 | 61 / 18 / 18 | 2103 / 43795 / 71160 |
| P-hits-ord | 1438.0 / 1223.1 / 1384.1 | **1.13** | 1.49 / 1.27 / 1.44 | 1524 (85) / 1385 (147) / 1385 (191) | 0.5 / 0.5 / 0.5 | 2, 0 / 0, 0 / 162, 0 | 47 / 18 / 4 | 288.6 / 288.6 / 288.6 | 142 / 356 / 499 | 61 / 18 / 18 | 102 / 35376 / 49949 |
| V-hits | 879.2 / 761.4 / 907.9 | **1.19** | 1.67 / 1.44 / 1.72 | 973 (79) / 860 (275) / 908 (315) | 0.7 / 0.6 / 0.7 | 0, 0 / 3, 0 / 150, 0 | 443 / 16 / 2 | 229.7 / 227.8 / 227.8 | 95 / 1183 / 1088 | 72 / 2 / 2 | 1860 / 106085 / 130156 |
| V-T8 | 110.7 / 239.6 / 107.2 | 0.97 | 1.08 / 2.34 / 1.05 | 128 (14) / 254 (133) / 118 (16) | 0.3 / 0.3 / 0.4 | 0, 0 / 6, 0 / 6, 0 | 164 / 12 / 24 | 55.4 / 55.4 / 55.4 | 9.2 / 440 / 57 | 91 / 1 / 46 | 77 / 60771 / 0 |
| V-C2 | 408.7 / 454.9 / 289.3 | 0.71 | 0.88 / 0.98 / 0.62 | 438 (20) / 470 (22) / 300 (27) | 0.4 / 0.5 / 0.5 | 0, 0 / 8, 3 / 10, 3 | 442 / 207 / 200 | 60.9 / 60.9 / 60.9 | 1.6 / 16.0 / 4.5 | 1500 / 100 / 1 | 7 / 25 / 0 |
| V-T18 | 68.1 / 79.8 / 68.5 | 1.01 | 0.94 / 1.10 / 0.94 | 73 (4) / 83 (4) / 72 (4) | 0.2 / 0.2 / 0.2 | 0, 0 / 1, 0 / 1, 0 | 39 / 8 / 6 | 14.9 / 14.9 / 14.9 | 3.4 / 135 / 38 | 91 / 1 / 12 | 0 / 5 / 0 |
| V-limit | 54.0 / 2657.0 / 28.1 | 0.52 | 3.75 / 184.70 / 1.96 | 75 (32) / 2665 (12) / 37 (11) | 0.5 / 0.6 / 0.7 | 11, 1 / 2, 1 / 2, 0 | 56 / 120 / 127 | 80.5 / 30.7 / 30.7 | 74 / 35 / 41 | 1 / 8 / 3 | 2207 / 0 / 9 |
| P-top | 245.5 / 237.2 / 177.4 | 0.75 | 1.22 / 1.18 / 0.88 | 271 (26) / 262 (23) / 192 (19) | 0.3 / 0.4 / 0.3 | 1, 0 / 0, 0 / 5, 1 | 130 / 121 / 106 | 79.5 / 73.2 / 59.2 | 6.7 / 9.2 / 15.2 | 39 / 38 / 27 | 5 / 0 / 627 |
| P-page | 106.9 / 104.4 / 89.5 | 0.86 | 1.32 / 1.29 / 1.11 | 118 (14) / 115 (14) / 99 (11) | 0.3 / 0.5 / 0.4 | 1, 0 / 2, 0 / 3, 0 | 27 / 32 / 25 | 42.2 / 42.2 / 42.2 | 16.7 / 43 / 78 | 5 / 5 / 5 | 3 / 0 / 84 |
| P-group | 132.6 / 159.4 / 104.6 | 0.79 | 1.55 / 1.86 / 1.22 | 134 (11) / 159 (11) / 105 (11) | 0.3 / 0.5 / 0.5 | 10, 1 / 10, 1 / 11, 0 | 11 / 11 / 5 | 39.4 / 39.4 / 39.4 | 41 / 150 / 77 | 1 / 1 / 1 | 28 / 35 / 0 |
| P-sparse | 506.6 / 529.4 / 501.6 | 0.99 | 1.17 / 1.22 / 1.15 | 551 (43) / 571 (36) / 542 (42) | 0.3 / 0.4 / 0.4 | 0, 0 / 0, 0 / 0, 0 | 243 / 260 / 152 | 117.3 / 115.7 / 121.6 | 6.6 / 8.2 / 184 | 49 / 49 / 49 | 0 / 0 / 2270 |
| V-sparse | 32.5 / 33.4 / 32.5 | 1.00 | 3.66 / 3.76 / 3.66 | 62 (34) / 61 (26) / 57 (28) | 0.3 / 0.4 / 0.3 | 0, 0 / 0, 0 / 4, 0 | 176 / 191 / 43 | 95.4 / 95.4 / 95.4 | 8.7 / 7.9 / 97 | 46 / 46 / 46 | 0 / 0 / 121 |
| P-T6-30ms | 1052.3 / 10910.2 / 587.3 | 0.56 | 7.29 / 75.59 / 4.07 | 237 (21) / 591 (27) / 196 (20) | 0.4 / 0.5 / 0.5 | 846, 0 / 10341, 20 / 422, 0 | 228 / 346 / 196 | 48.1 / 48.1 / 48.1 | 3.7 / 3.5 / 59 | 49 / 49 / 1 | 822 / 0 / 719 |
| V-T6-30ms | 313.7 / 221.8 / 195.3 | 0.88 | 5.02 / 3.55 / 3.13 | 78 (12) / 50 (14) / 54 (12) | 0.4 / 0.5 / 0.5 | 250, 0 / 186, 0 / 154, 0 | 65 / 16 / 16 | 34.5 / 34.5 / 34.5 | 12.8 / 46 / 38 | 46 / 1 / 1 | 464 / 523 / 415 |

| Case | Wall 8 | × best | Over ideal | CPU 8 (kernel) | All at work | Sleep (read, peer) | Reads | MB | Peak MB | Handed | Minor faults |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| V-T6 | 14.1 / 13.0 / 12.9 | 0.99 | 4.05 / 3.74 / 3.71 | 100 (14) / 70 (16) / 59 (13) | 3.1 / 2.6 / 3.6 | 1, 15 / 8, 17 / 19, 18 | 109 / 53 / 38 | 34.5 / 34.5 / 34.5 | 10.7 / 31 / 38 | 46 / 12 / 7 | 288 / 307 / 665 |
| V-T2 | 5.3 / 4.7 / 3.2 | 0.68 | 5.17 / 4.59 / 3.08 | 24 (3) / 22 (2) / 13.3 (1) | 1.2 / 2.8 / 1.2 | 0, 5 / 2, 5 / 1, 4 | 17 / 17 / 15 | 3.2 / 3.1 / 3.1 | 6.8 / 5.1 / 3.5 | 13 / 6 / 7 | 0 / 0 / 0 |
| P-T6 | 39.6 / 75.7 / 33.7 | 0.85 | 2.18 / 4.17 / 1.86 | 312 (26) / 393 (30) / 237 (20) | 2.5 / 2.1 / 1.9 | 1, 14 / 21, 126 / 10, 22 | 298 / 380 / 196 | 48.1 / 48.1 / 48.1 | 10.4 / 22 / 68 | 49 / 49 / 8 | 0 / 0 / 0 |
| P-T12 | 32.9 / 60.1 / 27.0 | 0.82 | 2.87 / 5.24 / 2.35 | 260 (24) / 413 (36) / 175 (16) | 2.5 / 4.7 / 1.9 | 1, 14 / 2, 25 / 5, 22 | 276 / 600 / 245 | 39.7 / 39.8 / 39.7 | 12.9 / 19.4 / 62 | 49 / 49 / 49 | 14 / 0 / 0 |
| P-LIKE | 174.1 / 202.4 / 180.2 | 1.04 | 1.23 / 1.43 / 1.27 | 1471 (110) / 1412 (97) / 1486 (114) | 1.2 / 1.5 / 0.6 | 2, 13 / 16, 37 / 17, 19 | 180 / 180 / 180 | 285.9 / 285.9 / 285.9 | 152 / 128 / 430 | 144 / 145 / 8 | 5492 / 2567 / 6924 |
| P-hits | 266.2 / 255.3 / 245.5 | 0.96 | 2.17 / 2.08 / 2.00 | 1808 (203) / 1549 (230) / 1541 (181) | 5.5 / 5.7 / 6.3 | 14, 40 / 0, 71 / 309, 38 | 46 / 18 / 12 | 288.6 / 288.6 / 288.6 | 543 / 758 / 526 | 61 / 18 / 18 | 37161 / 56925 / 37914 |
| P-hits-ord | 261.0 / 238.0 / 262.5 | **1.10** | 2.17 / 1.98 / 2.18 | 1754 (160) / 1511 (190) / 1531 (155) | 4.4 / 1.0 / 5.9 | 13, 45 / 2, 220 / 490, 49 | 46 / 18 / 12 | 288.6 / 288.6 / 288.6 | 598 / 660 / 722 | 61 / 18 / 18 | 21102 / 35022 / 27761 |
| V-hits | 152.8 / 195.5 / 652.9 | **4.27** | 2.32 / 2.96 / 9.90 | 1220 (102) / 1050 (202) / 1195 (517) | 2.6 / 15.4 / 62 | 6, 7 / 18, 8 / 1113, 32 | 441 / 593 / 2 | 229.7 / 227.8 / 227.8 | 306 / 725 / 1358 | 72 / 16 / 2 | 217 / 50923 / 229907 |
| V-T8 | 24.9 / 266.8 / 33.6 | **1.35** | 1.95 / 20.88 / 2.63 | 182 (26) / 280 (174) / 171 (24) | 1.1 / 7.6 / 3.2 | 0, 10 / 64, 11 / 34, 30 | 214 / 12 / 65 | 55.4 / 55.4 / 55.4 | 43 / 440 / 90 | 94 / 1 / 46 | 662 / 71937 / 1134 |
| V-C2 | 75.6 / 111.9 / 46.6 | 0.62 | 1.31 / 1.93 / 0.81 | 559 (30) / 622 (25) / 365 (22) | 24 / 1.5 / 1.2 | 0, 3 / 2, 67 / 5, 8 | 442 / 307 / 219 | 60.9 / 60.9 / 60.9 | 6.7 / 92 / 21 | 1500 / 132 / 8 | 91 / 0 / 0 |
| V-T18 | 14.2 / 21.5 / 18.3 | **1.29** | 1.56 / 2.36 / 2.01 | 90 (6) / 103 (7) / 100 (5) | 1.0 / 1.4 / 1.4 | 0, 5 / 0, 31 / 11, 25 | 55 / 28 / 12 | 14.9 / 14.9 / 14.9 | 11.7 / 70 / 90 | 91 / 12 / 12 | 0 / 134 / 31 |
| V-limit | 52.2 / 3781.6 / 19.4 | 0.37 | 23.81 / 1723.69 / 8.84 | 352 (85) / 4874 (555) / 57 (13) | 2.4 / 6.4 / 5.3 | 21, 61 / 33, 10261 / 22, 39 | 229 / 120 / 127 | 215.8 / 30.7 / 30.7 | 135 / 54 / 41 | 1 / 8 / 3 | 388 / 0 / 0 |
| P-top | 30.2 / 36.0 / 83.1 | **2.75** | 1.20 / 1.43 / 3.30 | 224 (24) / 260 (20) / 515 (52) | 1.4 / 2.0 / 0.8 | 3, 19 / 3, 9 / 22, 57 | 110 / 110 / 212 | 62.2 / 60.7 / 116.4 | 23 / 41 / 107 | 31 / 27 / 25 | 8 / 0 / 0 |
| P-page | 35.8 / 37.5 / 28.5 | 0.80 | 3.54 / 3.71 / 2.82 | 139 (14) / 140 (15) / 132 (14) | 4.3 / 10.7 / 1.9 | 27, 105 / 40, 117 / 31, 52 | 24 / 27 / 24 | 42.2 / 42.2 / 42.2 | 65 / 89 / 95 | 5 / 5 / 5 | 0 / 0 / 0 |
| P-group | 142.2 / 172.3 / 94.8 | 0.67 | 13.29 / 16.09 / 8.86 | 147 (15) / 175 (11) / 126 (13) | 101 / 54 / 60 | 79, 904 / 82, 1110 / 77, 506 | 11 / 11 / 5 | 39.4 / 39.4 / 39.4 | 45 / 154 / 100 | 1 / 1 / 1 | 1034 / 592 / 1362 |
| P-sparse | 92.1 / 98.0 / 86.4 | 0.94 | 1.70 / 1.80 / 1.59 | 748 (45) / 744 (50) / 648 (42) | 1.5 / 2.9 / 2.1 | 0, 31 / 2, 27 / 8, 38 | 260 / 485 / 156 | 117.3 / 114.5 / 121.6 | 47 / 56 / 200 | 49 / 67 / 49 | 0 / 0 / 0 |
| V-sparse | 10.3 / 17.7 / 15.0 | **1.46** | 1.42 / 2.45 / 2.08 | 97 (34) / 98 (32) / 89 (32) | 2.0 / 1.6 / 2.4 | 2, 7 / 15, 4 / 24, 8 | 164 / 189 / 89 | 95.4 / 95.4 / 95.4 | 30 / 16.8 / 97 | 46 / 46 / 46 | 0 / 0 / 0 |
| P-T6-30ms | 1493.5 / 1037.7 / 448.4 | 0.43 | 23.40 / 16.26 / 7.03 | 396 (46) / 475 (44) / 282 (37) | 32 / 33 / 32 | 11445, 24 / 7604, 114 / 3275, 34 | 478 / 350 / 196 | 48.1 / 48.1 / 48.1 | 6.0 / 32 / 68 | 49 / 49 / 8 | 0 / 0 / 0 |
| V-T6-30ms | 277.0 / 224.3 / 131.5 | 0.59 | 4.43 / 3.59 / 2.11 | 110 (16) / 82 (16) / 61 (11) | 32 / 64 / 34 | 2095, 8 / 1674, 28 / 965, 21 | 57 / 49 / 33 | 34.5 / 34.5 / 34.5 | 24 / 32 / 39 | 46 / 11 / 6 | 0 / 0 / 0 |

## Deletions after review 2

The shared execution loop and Book already existed at merge. Image reads
now take and complete actual device requests. The replay already did that.
No replay used the late installer either. Its replacement Loom test races
two settlements at the same page. Neither deletion changes replay work.

There is no idle take, active second test, spare queue or late-end bit.
The earlier cost round saw 0 / 0 / 2 spare starts. Choices load a snapshot.
A seat saves its samples until a stretch ends and publishes them together.
Removing the test-end cut gives one fixed stride sampled from the deciding
columns' first page lengths, including under a limit. This changes some
other strides too. At eight workers V-limit opened 142 pages versus 141
and requested 31.4 MB versus 30.7. V-T6 and P-T6 both opened the same
page counts as before but decoded 7.27 million rows each, previously
9.78 and 10.17. Neither V-hits (811 pages, 181 concatenations) nor
V-sparse (309 pages, 45 concatenations) got smaller. These are joint
observations, not isolated timing effects of the sample and stride changes.

The 19 eight-worker answers agreed in bench/duel/results-cursor-del.
Both 2,000-case suites and the five unbounded Loom models passed,
including log verification. There are 1,527 implementation lines.

## Step 3 stopped at the first delivery

`one_hit_short_on_a_crossing_page` has one worker, resident inputs, two
four-row test pages, one eight-row projection page and a limit of two.
The query and metadata are identical in both runs. Only one test value
differs. There is no device or polling delay to hide.

| Hits in first four | Correct positions | First page of output |
| --- | --- | --- |
| 2 | 0, 1 | The limit settles the suffix. Never open the second test page. |
| 1 | 0, 4 | Four rows are undecided. The output page cannot run yet. |

I tested the first transition of the proposed window in the device loop.
I admitted one stretch, removed the successor from settlement and moved
it to delivery. With the four-row stride the second run failed with
`Lost(0..8)`. The generated device suite also stopped at `Lost(0..38)`.
No stretch reached the doubling point in the small failure. Marks and
physical read order cannot unblock it. No output can be decoded and
there is no read, runnable test or delivery.

A wider stride reaching into the second page opens that test before
the first result is known. I tried eight. The first run failed with
`opened an unnecessary test page` and the existing lazy suffix test also
failed. The first test page is itself the minimum deciding unit.

The working driver gives a limit a successor on settlement and a moving
bound a delivery window with an overlap allowance. Keeping those separate
would retain exactly the branches step 3 removes. Counting settlement as
delivery for both lets later candidates through before the host can set a
bound. The proposed change in [holes](../duel/holes.md) needs a design
decision. It would let a prerequisite advance without widening the window.
I restored the working driver and kept the regression. The tables measure
the deletion pass. There is no new scheduler, handoff or bank in this run.

## Pinned image verification

Running the separate Vortex example exposed another duplicate in the
input path. P-T6 panicked on a nonresident dependency in a zone. The
page code already resolves cell dependencies from declared spans.
Zone and leaf inputs now use that same function. With the immediate
device the example's control comparison passed for V-T6 at one worker
and V-T2, P-T6, V-LIKE and P-hits at eight. The last comparison checked
two million rows across 105 columns. Both 2,000-case suites passed again,
as did the new crossing-page regression. Four native core tests passed.
The three directories now contain 1,524 implementation lines.

## Head dependencies and queues

A pending exposure is a counted continuation. The sole planner sees the
oldest unfinished handoff's last required row. The tests up to that row
can run even when speculation has stopped. A prefix decision joins its
predecessor independently of its test, as does ordered output. The window
resets on a new generation. An offer contains the stretch's new wants in
one list. The issuer sorts across lists before dividing a flight among
slots. The initial check at eight workers gave correct answers including
the two crossing-page variants. The cap changed V-hits from 2 to 98
reads for the same 227.8 MB. P-top fell from 212 reads to 139. V-T8
still took 232 reads. A single offer can be too small for joining.

For V-T18 I temporarily counted calls, key encodings and adjacent changes
inside the integer runs path in kernel/group_by/stream.rs during an
eight-worker replay. All three use primitive integer keys with no
dictionary codes. All three choose Runs and compare each neighbour.
First used 90 calls on 65,536 rows and one on 102,975, giving 1,500,075
partials. Core used eight on 524,288 and one on 1,806,911, giving
1,500,007. Cursor used eleven on 524,288 and one on 234,047, giving
1,500,010. The difference to take over is the size of the call.

## One grid, independent row work

The test grid now also serves the dense image. There is no dense planner
or second shape traversal for its estimate. DataFusion passes its task's
batch size for projections. A grouped handoff publishes a run of row
pieces using the existing 65,536-row split, with the measured take floor.
A weak directory shares byte inputs without retaining them. The last
piece releases page uses. Both generated suites passed. The three
implementation directories total 1,506 lines before review defect work.

The first device check caught a deletion too far. Three Parquet scans
failed with "expected struct". A file below the top concat can itself be
a concat of row groups. Restoring those field descriptions puts the count
at 1,515. They still use the same step and reservation as every other file.

## Review regressions

All five failed against adc5b5c1. Empty files no longer occupy an order
boundary. An unanswered read lands with its cause and refunds a device
slot. The bank charges the whole proposed handoff before admission, holds
it across landing and wakes refused scans on a return. The first oversized
handoff runs alone. A partition can reclaim a dropped seat. A new bound
can remove a settled page before the remaining columns issue. The tests
include two live scans contending for one slot. All 18 cursor tests passed
with both generators at 2,000, four native core tests and five Loom models.

## Handoff and head checks

Holding the charge through the output queue exposed idle peers. On
V-hits the first eight-worker check after changing the export size
recorded 2,081 worker-ms of peer sleep. A full region can put several
outputs on the queue without publishing any more CPU work. Ringing the
host then left 19 worker-ms of peer sleep in the next sample. The host
can now convert up to 65,536 compressed rows and take Arrow slices at
the task batch size. Crossing pages retain the reservation of the
stretch that bought them. The issuer and bank now reserve and issue in
one call. Read-ahead subscriptions carry the same live count as reads
that publish decodes.

A trial that admitted plans with every slot full failed both file
lookahead and dense refill tests. Restoring the slot check fixed both.
The V-T18 trial materializing integer pages before grouping increased
decoded representation size from 22 to 60 MB with no gain. Removed.

P-top at one worker stopped with two handoffs outstanding at a window
of one. Their page ends were 2,369,358 and 2,492,238. The second was
holding a payload needed by the first, waiting for advice coverage by
the third. The head rule already covers this. Follow the overlapping
ends from the oldest unfinished handoff until the first gap. There is
a twelve-row test with one slot and a one-byte bank. P-top then passed
all three worker counts. Both 2,000-case suites and all 17 other cursor
tests passed. The five unbounded Loom tests and log verification passed.

## Checking the projection

The previous P-top oracle read the final column as a number. The projection
puts EventTime first and SearchPhrase last. All three answers were empty.
The checker now uses EventTime by name, keeps earlier candidates when a
strict cutoff arrives, and in the untimed replay compares the ten sorted
keys against a fourth execution of first without advice. Ties are counted.
Resident zone facts are reconsidered when the generation changes within a
file. A take offers the columns needed by current advice together.

At one worker V-hits made 32 separate conversions, taking 800 ms of CPU
against core's 646 in the head6 session. In the size6 trial, applying the
same rows per two workers rule to conversion gave two conversions and
651 ms CPU against core's 657. The distinction matters when a very wide
encoded page is sliced repeatedly before export. DataFusion still gets
slices at the requested size. Keeping the remainder on a partition lost
65,024 rows to a remaining peer in the new lifetime test. The host queue
lets a restarted seat or any peer finish them.

## What counts against the window

Until the first decision there is one candidate. Once there is a handoff,
its chain of crossing pages is outside the window. A completed stretch
behind a slow predecessor also costs no window. Admission and memory
use the same walk. The 19 cursor tests passed with 2,000 cases per
generator. Only the four replays with a bound or limit use a finite
window. Retest them as pairs with both controls at all three widths.

## Size and checks after the device work

The review counts physical Rust lines in core cursor, lattice cursor and
lattice device, excluding tests. The merged baseline 9c3d8d78 is 1,572.
The start of the resumed work at 5fb11b9e is 1,524. After the one grid
and queue changes adc5b5c1 is 1,515. The five regression fixes at
3f1e6de5 give 1,583. With the host and head follow-ups, 1328da53 is
1,668, split 456 / 371 / 841. The reduction holds before the fixes
and does not hold after them. Outside those directories the net change
since 5fb11b9e is 15 lines in the bank, 11 in the scan host, 29 in the
DataFusion host and execution plan, and 7 in the replay example.

The native core passed four cursor tests. All five unbounded Loom tests
passed with log verification. Both 2,000-case generators and the other
17 lattice cursor tests passed. All nine DataFusion lifetime tests passed.
The [three-arm replay](../duel/real.md) has the per-case counts and
timings. Tests covering an unanswered request, a restart and crossing
advice use one poller. The bank tests exercise contention between cursor
scans. They do not cover a core scan sharing the bank with a cursor scan.
