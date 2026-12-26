# Where the cursor still loses to the first engine

From b4d7b1a49, eight workers, both engines in one executable, quiet.sh. Counters and a stack
sampler (perf is denied) before timing. Wall ms / CPU ms, medians of rotated runs. Under 5% is no difference.

| Cause | Size | State |
|---|---|---|
| Eight reader threads beside eight workers on eight cores | The same work costs more CPU when a sibling thread is busy: 343 dictionary pages of T1 took 100 vs 135 samples. Without siblings C23 is 577 / 666, T1 493 / 505, T18 644 / 658, against 612 / 817, 543 / 576, 690 / 768 with them | Repaired in DuckDB |
| Every ring of one seat woke all | C23 parked 275 vs 3342 times, V-C24 101 / 585, P-C24 289 / 737 | Repaired in DuckDB |
| Leaves of a page decoded one by one, joined by a copy | 12% of T1 samples | Repaired |
| One planning step at a time under a bound | C23: 423 steps with 36 ms CPU span the whole 123 ms, workers idle for about 40% | Design |
| Planning stops while all slots are in flight | C23 second scan: 105 columns through 8 slots, 5 to 6 ms per file with a hit, 49 vs 33 ms in all | Design |
| One column per take | T1: decoded on one worker, grouped on another, 42k vs 33k faults, 40 to 50 ms kernel | Design |

Changes, one commit each:
1. `Arrived::chunk` gives consecutive leaves of one codec, or dictionaries over the same entries, to one codec call.
2. `Config::ring` names the seat. DuckDB has a bell per worker. A seat that leaves with output passes its ring on.
   DataFusion leaves it empty, since a partition may never be polled again (D34).
3. Local cursor scans in DuckDB start with one reader, and reads and planning steps ring idle seats, which read
   themselves. One is the smallest pool, and the measured depth adds to it. Starting at eight instead gave the same
   wall and more CPU, and the measurement did not take the extra readers away, so the start is not neutral for CPU.

First, before, after (cnt.py, five runs, nine for the last three rows):

| Query | First | Before | After |
|---|---|---|---|
| DuckDB V-C23 | 101/632 | 148/917 | 137/778 |
| DuckDB V-C24 | 56/351 | 69/399 | 62/349 |
| DuckDB V-T6 | 22/100 | 26/129 | 23/105 |
| DuckDB V-C2 | 80/540 | 80/535 | 73/479 |
| DuckDB P-T1 | 89/597 | 95/662 | 91/605 |
| DuckDB P-T18 | 117/685 | 132/812 | 132/790 |
| DuckDB P-C24 | 93/643 | 106/763 | 109/764 |
| DataFusion V-C23 | 146/629 | 182/688 | 179/687 |
| DataFusion V-C27 | 461/4150 | 633/4418 | 558/4567 |

P-C24 had 841 to 757 CPU in five earlier runs and nothing in these nine, so I claim no gain.
C27 before was 571 in another session, against 588 after. I claim no gain there either.
short.py over the short list, both hosts and formats: all answers equal. Still behind the better of the others by
more than 10%: DuckDB V-C23 1.39, P-C24 1.30, V-T18 1.17, P-T18 1.13, P-T9 1.13, V-C24 1.10; DataFusion V-C23 1.44,
V-T6 1.21 (6 ms, less CPU), V-C27 1.19, V-C20 1.14, P-C24 1.12.

Not explained: T18 beyond the siblings, P-C24, and C27, C23, C20 and T6 on DataFusion, which I only timed.
Not measured: cold files, remote files, other worker counts.

Tests: 348 lattice tests with 2,000 cases, core cursor tests and 216 adapter plus 55 DuckDB scan tests at each commit
they touch; at the end also DataFusion, scandal-next-io and the Loom models. New: a generator branch for joined leaves
(reversing them fails three suites; nothing covered them before) and a Loom model for a leaving seat (fails without
the passed ring).
