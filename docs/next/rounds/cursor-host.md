# Cursor on the DataFusion device

Merged ngates/sn-duel at bf78e6ec. The build uses Ohm with defaults off,
six jobs, release with LTO off and 16 codegen units. All arms share the
executable. Cursor registers its blocked work on byte slots from a take.
An issued Read carries the exact slots back, so delivery needs no scan
directory lock. Device submission uses the process bank. For now the
flight window is local to one scan. Concurrent scans can oversubscribe it.

## Fable prerequisites

The scheduler issues exclusive Worker handles. A terminal Failure carries
the first cause. Each delivered stretch must be decided and counts its
input once, including rejected rows. No live work with input outstanding
returns Lost(0..remaining). Settlement and late installation alone may
cover pages, with one arrival bit per late node crossing. An existing
bank Charge follows a funded handoff through drop or unwind.

Four native core tests passed including the failure broadcast to 129
handles and refund on unwind. Unbounded Loom with target-scoped flags
and scripts/check-loom-log.sh passed 158974 two-taker, 1024 sleep,
1435 cancel, 13 two-node late-end and 8136 landing schedules.

Image driver tests including SCANDAL_CASE_COUNT=2000 passed. The device test used
one polling worker of 128, two adjacent spans joined, wake on landing,
payload error and read error each seen on a second worker. Use duel
--rounds 0 for checks only. It prints the three answers and read counts.

V-T6 first pass matched decimal revenue 123141078.2283 on all three
arms at 1/8/32. Cursor 131/103/90 reads, first 107/97/92, core 15/54/53.
One poller exposed one strip at a time, starving the issuer of neighbours.

V-T2 matched the 642 triples after join recheck. Cursor 22/13/11 reads.
The inherited replay initially installs even zero-row tips on first output.

P-T6 matched decimal revenue on all three arms. Cursor fetched
48,057,547 bytes in 196/198/206 reads. Each packed leaf and its adjacent
dictionary can use one device request.

P-T12 needs two input columns per comparison. Last arrival publishes
the test. Matched 30,988 rows. Cursor 200/197/200 reads. Give one
caller a share of the available device slots even with no peers.

P-LIKE matched count 1,278 in 180 reads of 285,948,747 bytes on every
arm. With the larger window V-T6 fell to 24/52/61 reads and V-T2 to
4/11/11. Both still matched the three-way oracle.

P-hits unordered matched 2,000,000 rows of 105 columns. The first
version split a dense handoff across issue turns (84/18/36 reads).
Queue all the new wants of a take as one list.

P-hits-ord and P-hits both matched 2,000,000 rows at 1/8/32. The ordered
path counts the previous delivery among each interval's dependencies.
Reverse completions on two unequal columns handed off the five intervals
in sequence and in file order. The duel itself compares row multisets.

V-hits matched 2,000,000 rows at 1/8/32 after visiting nested chunks,
including codes of a dictionary, in the demand walk. The landing uses
the visited descriptions. P-hits used 2/8/7 reads and ordered 2/5/3
with all wants of a take advertised together.

V-T8 replays the captured hints halfway through rows handed over. V-T2
now posts zero-row tips before the scan. V-T8 matched the recheck at
1/8/32, but the first run submitted all rows for decode before the
hint at 1 and 8. Refill an advice-sensitive window on delivery and
recheck decoded inputs on a later take. Count selected rows supplied
to page decoders, including pages decoded only for tests.

V-C2 visited 100 files on their Describe turns, with 1/8/30 batches
for 99,997,497 rows. Only the root file offsets are indexed at open.
The one-worker replay finalizes AVG in the host. At 8 and 32 the
checked states include the exact sum 151,345,005,230 and count 99,997,497.

Moving-window V-T8 before/after rows for 1/8/32 workers were
15,728,640/3,319,223, 15,728,640/5,763,465 and 16,777,216/4,160,322.
The check after settlement cut 262,017/0/523,091 rows. The join capture
itself depends on worker count. Compare answers only within a replay.

V-T18 matched key-weighted sums on 46 row claims from 46 and 12 pages,
1,500,037 partial rows against an upper bound of 1,500,045. Each worker
has its own GroupScratch.

V-limit gave ten rows on all three paths at 1/8/32. Cursor stopped
in file one with 141 pages, at most five per field and 30.7 MB.
It retired the unplanned suffix without pushing its work. The unequal
page test with enough hits in page one passed, including the one-page
bound. The real scan misses that bound. See [holes](../duel/holes.md).
The seven lattice cursor tests passed with SCANDAL_CASE_COUNT=2000.

The resident bound regression posts the hint between opening two
projected columns. The second sees 3 of 12 rows and the nine removals
are counted after settlement. All four device regressions passed,
as did the release check of scandal-next-vortex --example cursor.

An additional 2,000 generated cases on the device matched a direct
row oracle with out-of-order completions, unequal ends, two-column
tests, limits, one to four device slots and up to 128 seats. Half
the seeds polled just one seat.

The terminal check now preserves a device failure if the host later
cancels and checks the first cause before handing off waiting output.
All four native core tests, all five unbounded Loom models and the log
check passed again. The nine lattice tests passed with 2,000 cases per
generator. The device slot accounting test counts issued reads through
completion even when only one of 128 seats ever polls.

## Measurement protocol

The replay at 253e427f used the same release binary for all three arms.
The subsequent error checks affect cancellation and validation. The
benchmark runs on the 16 hardware threads of node 1, including at 32
workers. Compare arms only within one row at a single worker count.
Each case has a warm-up, three rounds with rotating first arm, a heap
run and a separate answer check. With the release example built here,
run from /mnt/nvme/sn/bench/duel with the following environment.

```sh
export DUEL=/mnt/nvme/sn/queries/target/release/examples/duel
export DUEL_RESULTS=/mnt/nvme/sn/bench/duel/results-cursor-host
./run.sh --workers 8 --rounds 3 --only V-T6,V-T2,P-T6,P-T12,P-LIKE,V-T8,V-C2,V-T18
```

The results directory contains the complete records by worker count,
with the command's case list in each session log name. Raw clock samples
are summarized by the harness. Heap MB measures the whole process above
its baseline. Visits are instrumented gate acquisitions. Cursor's page,
stretch and seat mutexes are local and do not increment that counter.
The wait-reason labels from the core are thread-local and can be stale on
the cursor path. The read and peer columns come from host timestamps.

## Results on the device

The three arms agreed on all 19 cases at 1, 8 and 32 workers. A second
check-only replay at c94f9e2b passed all 108 answers for the 12 requested
cases. It checked every limited URL against the predicate, counted 1/8/32
V-C2 partial rows and required nonzero, smaller post-bound decode counts.
Checks
compare a count and sum of row hashes after rechecking advice, sums
weighted by key hashes for grouping, top values for P-top and the
requested number for the unordered limit. The one-worker final AVG
goes through the existing integer conversion in the replay. At larger
worker counts the sum and count are checked separately. Reverse
landings check order independently of the real multiset check.

| Check | 1 | 8 | 32 |
| --- | --- | --- | --- |
| V-T8 input rows to decoders before the hint | 20,971,520 | 20,971,520 | 20,971,520 |
| V-T8 input rows to decoders after the hint | 2,028,855 | 2,915,167 | 2,915,167 |
| V-T8 rows removed after settlement | 1,179,113 | 1,176,940 | 0 |
| V-C2 files | 100 | 100 | 100 |
| V-C2 partial batches, median | 1 | 8 | 32 |
| V-T18 claims | 46 | 46 | 46 |
| V-limit files visited | 1 | 1 | 1 |
| V-limit most pages in one field | 5 | 5 | 5 |

The V-T8 counts come from the check in each timing session. They count
selected input rows across columns, including tests, before any codec's
internal widening. A late cut depends on scheduling. At 32 the recheck
on settled input removed nothing in that run. A separate deterministic
test forces this race. For V-C2 a lazy 100-file test fails on an early
file lookup and checks one partial for the sum of 0 through 299.
V-T18 produced 1,500,037 partial rows for 1,500,000 distinct keys on
46 claims, below the 1,500,045 ceiling. V-limit closed the suffix at the
tenth match but missed the one-page requirement on the real file.

### Requests above the 5% allowance

Count fewer requests as passing the read ceiling. The four overlapping
cases in [the original control](cursor.md) are under that ceiling at
every worker count. The closer comparison is the same replay against
each live engine. These are all the misses, including the extra cases
from real.md. Each pair is cursor / comparison.

| Workers | Compared with first | Compared with core |
| --- | --- | --- |
| 1 | V-limit 127/56 | V-T6 27/15, V-T8 24/12, V-T2 4/3, V-T18 23/8, P-top 136/121, V-limit 127/120, V-hits 259/16, V-T6-30ms 27/16 |
| 8 | P-top 212/110, V-sparse 180/135, V-T6-30ms 72/56 | V-T6 67/56, V-T8 68/12, V-limit 133/120, P-top 212/101, V-T6-30ms 72/53 |
| 32 | P-top 360/166, V-T6-30ms 62/57, V-sparse 156/82 | V-T6 71/53, V-T8 33/12, P-top 360/107, V-T6-30ms 62/53, V-limit 133/120 |

V-T8 gets fewer neighbours per issue when it waits for delivery to
expose the next wave. V-limit reads about as many bytes as core in
smaller requests. P-top also reads more bytes as concurrency grows.
V-hits takes 259 reads against core’s 16 at one worker. At eight it joins
many small requests without a comparable saving in CPU. P-hits at eight workers peaks at
1,267 MB for cursor versus 624 and 627 MB. These are group lifetimes,
with memory funding and earlier release left to the parallel prototype.

### One worker

First / core / cursor. Times, definitions and the [eight-worker table](../duel/real.md)
use the same conventions.

| Case | Wall 1 | Over ideal | CPU 1 (kernel) | All at work | Slept (read, peer) | Reads | Read MB | Peak MB | Handed | Visits |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| V-T6 | 62 / 45 / 67 | 2.2 / 1.6 / 2.4 | 74 (13) / 51 (13) / 76 (14) | 0.4 / 0.5 / 0.5 | 0, 0 / 6, 0 / 4, 0 | 107 / 15 / 27 | 34.5 / 34.5 / 34.5 | 2.9 / 46 / 50 | 46 / 1 / 1 | 911 / 345 / 39 |
| V-T8 | 123 / 245 / 118 | 1.2 / 2.4 / 1.2 | 149 (22) / 259 (136) / 130 (17) | 0.3 / 0.4 / 0.4 | 0, 0 / 7, 0 / 6, 0 | 164 / 12 / 24 | 55.4 / 55.4 / 55.4 | 10.4 / 440 / 57 | 91 / 1 / 46 | 644 / 333 / 21 |
| V-T2 | 17.4 / 11.6 / 12.0 | 2.1 / 1.4 / 1.4 | 19.1 (2) / 11.6 (1) / 11.9 (2) | 0.4 / 0.5 / 0.4 | 0, 0 / 1, 0 / 1, 0 | 20 / 3 / 4 | 3.2 / 3.1 / 3.1 | 1.9 / 5.5 / 3.6 | 13 / 1 / 7 | 97 / 97 / 12 |
| V-T18 | 70 / 109 / 87 | 1.0 / 1.5 / 1.2 | 76 (7) / 112 (31) / 92 (5) | 0.2 / 0.2 / 0.3 | 0, 0 / 2, 0 / 0, 0 | 39 / 8 / 23 | 14.9 / 14.9 / 14.9 | 3.4 / 135 / 31 | 91 / 1 / 46 | 369 / 83 / 27 |
| P-T12 | 184 / 240 / 114 | 2.0 / 2.6 / 1.2 | 205 (18) / 265 (20) / 128 (16) | 0.3 / 0.5 / 0.4 | 0, 0 / 0, 0 / 1, 0 | 262 / 326 / 196 | 39.7 / 39.7 / 39.7 | 4.2 / 4.5 / 87 | 49 / 49 / 49 | 1678 / 7371 / 48 |
| P-top | 248 / 233 / 241 | 1.2 / 1.1 / 1.2 | 277 (27) / 261 (25) / 267 (31) | 0.3 / 0.4 / 0.4 | 1, 0 / 0, 0 / 6, 1 | 131 / 121 / 136 | 80.5 / 73.2 / 83.1 | 4.8 / 7.1 / 16.8 | 39 / 35 / 39 | 972 / 3051 / 72 |
| P-T6 | 208 / 441 / 164 | 1.4 / 3.0 / 1.1 | 232 (18) / 438 (16) / 182 (15) | 0.4 / 0.5 / 0.4 | 0, 0 / 17, 15 / 1, 0 | 229 / 357 / 196 | 48.1 / 48.1 / 48.1 | 1.6 / 3.5 / 88 | 49 / 49 / 1 | 1406 / 8739 / 48 |
| P-page | 112 / 110 / 93 | 1.4 / 1.4 / 1.1 | 123 (12) / 123 (12) / 102 (19) | 0.4 / 0.6 / 0.5 | 1, 0 / 0, 0 / 3, 0 | 27 / 30 / 20 | 42.2 / 42.2 / 42.2 | 16.1 / 43 / 77 | 5 / 5 / 5 | 178 / 775 / 12 |
| P-group | 135 / 160 / 104 | 1.6 / 1.9 / 1.2 | 136 (13) / 160 (14) / 104 (11) | 0.4 / 0.5 / 0.5 | 12, 1 / 10, 1 / 10, 0 | 11 / 11 / 4 | 39.4 / 39.4 / 39.4 | 46 / 156 / 75 | 1 / 1 / 1 | 67 / 4594 / 12 |
| P-sparse | 524 / 672 / 506 | 1.2 / 1.6 / 1.2 | 575 (45) / 718 (42) / 546 (55) | 0.3 / 0.4 / 0.4 | 0, 0 / 0, 0 / 0, 0 | 243 / 247 / 152 | 117.3 / 116.4 / 121.6 | 8.6 / 7.8 / 382 | 49 / 49 / 49 | 1123 / 6529 / 81 |
| V-sparse | 33 / 37 / 53 | 3.8 / 4.2 / 6.0 | 64 (26) / 64 (26) / 78 (31) | 0.3 / 0.4 / 0.4 | 0, 0 / 0, 0 / 5, 0 | 174 / 192 / 85 | 95.4 / 95.4 / 95.4 | 7.6 / 7.3 / 104 | 46 / 46 / 171 | 840 / 2520 / 63 |
| V-C2 | 420 / 569 / 305 | 0.9 / 1.2 / 0.7 | 459 (29) / 589 (27) / 320 (29) | 0.5 / 0.6 / 0.5 | 0, 0 / 8, 5 / 12, 4 | 442 / 207 / 200 | 60.9 / 60.9 / 60.9 | 1.6 / 16.0 / 4.5 | 1500 / 100 / 1 | 4687 / 7914 / 300 |
| P-LIKE | 1243 / 1290 / 1252 | 1.1 / 1.1 / 1.1 | 1343 (87) / 1387 (90) / 1339 (89) | 0.2 / 0.3 / 0.3 | 0, 0 / 1, 0 / 11, 1 | 180 / 180 / 180 | 285.9 / 285.9 / 285.9 | 31 / 84 / 61 | 144 / 144 / 1 | 1444 / 4879 / 60 |
| V-limit | 56 / 3110 / 33 | 3.9 / 216 / 2.3 | 77 (36) / 3118 (8) / 42 (11) | 0.5 / 0.7 / 0.6 | 10, 1 / 2, 1 / 2, 0 | 56 / 120 / 127 | 80.5 / 30.7 / 30.7 | 74 / 35 / 37 | 1 / 8 / 5 | 256 / 1828561 / 114 |
| P-T6-30ms | 1069 / 10926 / 592 | 7.4 / 76 / 4.1 | 243 (24) / 604 (37) / 206 (27) | 0.4 / 0.5 / 0.5 | 853, 0 / 10344, 23 / 422, 0 | 228 / 346 / 196 | 48.1 / 48.1 / 48.1 | 3.9 / 3.5 / 88 | 49 / 49 / 1 | 1539 / 8517 / 48 |
| V-T6-30ms | 340 / 221 / 389 | 5.4 / 3.5 / 6.2 | 77 (13) / 50 (12) / 72 (11) | 0.4 / 0.5 / 0.5 | 276, 0 / 185, 0 / 330, 0 | 66 / 16 / 27 | 34.5 / 34.5 / 34.5 | 13.2 / 46 / 50 | 46 / 1 / 1 | 871 / 331 / 39 |
| P-hits | 1362 / 1191 / 1390 | 1.4 / 1.2 / 1.4 | 1452 (96) / 1345 (154) / 1389 (241) | 0.5 / 0.6 / 0.5 | 2, 0 / 2, 0 / 204, 0 | 47 / 18 / 2 | 288.6 / 288.6 / 288.6 | 123 / 227 / 737 | 61 / 18 / 18 | 291 / 495 / 6 |
| P-hits-ord | 1386 / 1199 / 1381 | 1.4 / 1.2 / 1.4 | 1475 (86) / 1293 (101) / 1381 (234) | 0.6 / 0.5 / 0.5 | 2, 0 / 6, 0 / 207, 0 | 47 / 18 / 2 | 288.6 / 288.6 / 288.6 | 116 / 239 / 750 | 61 / 18 / 18 | 291 / 495 / 6 |
| V-hits | 893 / 642 / 1131 | 1.7 / 1.2 / 2.1 | 988 (88) / 719 (112) / 1209 (80) | 0.5 / 0.5 / 0.6 | 0, 0 / 6, 0 / 3, 0 | 443 / 16 / 259 | 229.7 / 227.8 / 227.8 | 91 / 1128 / 214 | 72 / 2 / 237 | 1194 / 108 / 213 |

### 32 workers

| Case | Wall 32 | Over ideal | CPU 32 (kernel) | All at work | Slept (read, peer) | Reads | Read MB | Peak MB | Handed | Visits |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| V-T6 | 14.1 / 14.1 / 15.2 | 5.0 / 5.0 / 5.4 | 141 (29) / 114 (27) / 105 (20) | 5.5 / 8.3 / 5.3 | 24, 70 / 42, 70 / 70, 92 | 103 / 53 / 71 | 34.5 / 34.5 / 34.5 | 18.2 / 38 / 45 | 46 / 12 / 25 | 1720 / 3345 / 146 |
| V-T8 | 23 / 273 / 41 | 6.0 / 73 / 10.9 | 277 (32) / 302 (175) / 424 (41) | 10.6 / 12.9 / 6.0 | 27, 52 / 291, 51 / 120, 251 | 138 / 12 / 33 | 55.4 / 55.4 / 55.4 | 83 / 440 / 162 | 109 / 1 / 46 | 1179 / 1617 / 21 |
| V-T2 | 4.6 / 5.2 / 5.0 | 17.6 / 20 / 19.4 | 29 (2) / 27 (4) / 23 (3) | 1.9 / 3.6 / 2.3 | 1, 16 / 2, 14 / 8, 15 | 16 / 18 / 16 | 3.2 / 3.1 / 3.1 | 9.3 / 4.8 / 8.1 | 13 / 6 / 7 | 195 / 1007 / 48 |
| V-T18 | 10.0 / 15.2 / 13.5 | 4.4 / 6.7 / 5.9 | 125 (8) / 145 (13) / 171 (8) | 7.5 / 5.6 / 8.1 | 1, 25 / 12, 168 / 12, 40 | 47 / 28 / 21 | 14.9 / 14.9 / 14.9 | 30 / 115 / 83 | 91 / 12 / 46 | 628 / 2735 / 21 |
| P-T12 | 32 / 63 / 25 | 11.1 / 22 / 8.8 | 414 (64) / 641 (69) / 274 (20) | 6.1 / 13.7 / 6.1 | 9, 68 / 6, 78 / 13, 128 | 294 / 686 / 166 | 39.8 / 39.8 / 39.7 | 19.3 / 40 / 112 | 49 / 49 / 49 | 2426 / 17068 / 211 |
| P-top | 29 / 27 / 83 | 4.5 / 4.3 / 13.1 | 359 (38) / 325 (34) / 841 (74) | 4.7 / 11.6 / 12.5 | 28, 79 / 30, 82 / 157, 611 | 166 / 107 / 360 | 83.6 / 59.4 / 180.7 | 42 / 93 / 308 | 30 / 24 / 23 | 1821 / 4348 / 485 |
| P-T6 | 37 / 59 / 30 | 8.1 / 13.0 / 6.5 | 472 (55) / 602 (64) / 332 (18) | 7.6 / 16.3 / 5.6 | 13, 119 / 10, 102 / 35, 148 | 387 / 592 / 196 | 48.1 / 48.1 / 48.1 | 24 / 44 / 104 | 49 / 49 / 24 | 2675 / 14270 / 191 |
| P-page | 41 / 41 / 40 | 7.7 / 7.6 / 7.5 | 169 (16) / 181 (22) / 194 (15) | 30 / 38 / 30 | 182, 862 / 233, 748 / 192, 715 | 26 / 28 / 18 | 42.2 / 42.2 / 42.2 | 52 / 85 / 149 | 5 / 5 / 5 | 1205 / 4973 / 36 |
| P-group | 144 / 168 / 115 | 54 / 63 / 43 | 159 (13) / 184 (12) / 170 (15) | 107 / 87 / 78 | 322, 3926 / 331, 4752 / 256, 3040 | 11 / 11 / 4 | 39.4 / 39.4 / 39.4 | 50 / 158 / 164 | 1 / 1 / 1 | 595 / 6607 / 12 |
| P-sparse | 76 / 94 / 74 | 5.6 / 6.9 / 5.5 | 1034 (39) / 1136 (69) / 966 (44) | 4.0 / 32 / 16.2 | 17, 312 / 26, 197 / 46, 278 | 277 / 530 / 160 | 117.3 / 114.5 / 121.6 | 101 / 146 / 376 | 49 / 68 / 49 | 1631 / 16361 / 192 |
| V-sparse | 12.0 / 24 / 22 | 1.7 / 3.3 / 3.1 | 122 (47) / 176 (66) / 157 (43) | 4.3 / 11.3 / 3.9 | 80, 29 / 17, 15 / 162, 82 | 82 / 190 / 156 | 95.4 / 95.4 / 95.4 | 47 / 17.0 / 104 | 46 / 46 / 171 | 1163 / 6350 / 267 |
| V-C2 | 53 / 78 / 37 | 3.7 / 5.4 / 2.5 | 780 (54) / 957 (63) / 503 (28) | 8.6 / 19.9 / 4.6 | 0, 21 / 2, 179 / 10, 42 | 441 / 410 / 238 | 60.9 / 61.0 / 60.9 | 13.5 / 183 / 59 | 1500 / 141 / 32 | 6220 / 9438 / 267 |
| P-LIKE | 129 / 134 / 135 | 3.6 / 3.8 / 3.8 | 1941 (124) / 1944 (137) / 1961 (163) | 14.2 / 52 / 38 | 10, 189 / 76, 220 / 112, 224 | 180 / 180 / 180 | 285.9 / 285.9 / 285.9 | 272 / 293 / 818 | 144 / 145 / 30 | 1571 / 6675 / 197 |
| V-limit | 68 / 6738 / 28 | 31 / 3071 / 12.9 | 576 (205) / 34336 (15202) / 87 (15) | 19.8 / 23 / 21 | 702, 352 / 129, 44233 / 154, 357 | 296 / 120 / 133 | 272.5 / 30.7 / 30.7 | 218 / 118 / 39 | 1 / 8 / 5 | 4987 / 3097879 / 186 |
| P-T6-30ms | 1192 / 858 / 437 | 18.7 / 13.4 / 6.8 | 457 (57) / 636 (72) / 335 (29) | 33 / 95 / 96 | 36860, 99 / 25645, 101 / 12906, 162 | 330 / 434 / 196 | 48.1 / 48.1 / 48.1 | 11.3 / 34 / 99 | 49 / 49 / 27 | 8725 / 20338 / 156 |
| V-T6-30ms | 251 / 224 / 223 | 4.0 / 3.6 / 3.6 | 147 (21) / 117 (26) / 114 (22) | 95 / 162 / 97 | 7571, 36 / 6724, 114 / 6692, 105 | 57 / 53 / 62 | 34.5 / 34.5 / 34.5 | 21 / 30 / 44 | 46 / 12 / 27 | 2699 / 3698 / 103 |
| P-hits | 181 / 196 / 164 | 3.8 / 4.1 / 3.4 | 2391 (241) / 1944 (210) / 1982 (234) | 17.0 / 23 / 15.1 | 101, 412 / 107, 2150 / 196, 530 | 45 / 18 / 13 | 288.6 / 288.6 / 288.6 | 1110 / 1215 / 1757 | 61 / 18 / 18 | 4640 / 4491 / 24 |
| P-hits-ord | 177 / 179 / 155 | 5.1 / 5.1 / 4.5 | 2434 (162) / 1908 (220) / 1845 (139) | 55 / 120 / 5.2 | 75, 384 / 19, 2481 / 180, 854 | 45 / 18 / 17 | 288.6 / 288.6 / 288.6 | 1365 / 1224 / 761 | 60 / 18 / 18 | 6260 / 4032 / 42 |
| V-hits | 123 / 220 / 207 | 7.4 / 13.4 / 12.5 | 1715 (107) / 2002 (132) / 2199 (156) | 5.9 / 37 / 8.3 | 45, 33 / 10, 73 / 1732, 125 | 337 / 795 / 33 | 229.9 / 227.8 / 227.8 | 618 / 434 / 495 | 72 / 60 / 237 | 1889 / 355596 / 27 |
