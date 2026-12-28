# DataFusion at 7f09ba24c
A partition took a checked handle and tried Linux NOWAIT after Continue or Idle.
A short read moved with its prefix to the blocking pool (joined9, harden11).
Other local demand queued blocking calls that pulled again until empty.
Blocking alone raised P1 switches from 565 to 5128 (harden6).
Reopening raised T6 CPU from 327 to 397 ms (joined17).
Remote GETs used one runtime task per queued pull (faraway).
ReaderQueue counted queued calls. Only submissions locked the task set.
Idle armed Notify before stepping. A stopped poller required broadcast (lifetime).
Eight steps spanned batches (harden). Cooperative output and scan cuts already shipped.

## Decision

There is one local completion and one GET loop. A reader pulls again before
recruiting a peer. Only submission and cancellation lock the task set.
The checked file is borrowed through ArcSwap and released on the last departure.
A short NOWAIT moves the checked handle and initialized prefix to the pool.
Blocking alone cost 4.6% CPU on C21 at one partition and took parked
resumptions from 61 to 545 at eight. Keep the inline start.
The scan already cuts batches. The partition step budget covers both output
shapes, including steps producing nothing. It is the only explicit yield.

Keep broadcast for pending partitions. A worker-specific wake left
`a_parked_partition_cannot_keep_the_only_wake` stuck on a single read.
DataFusion may retain the chosen stream without polling it again or dropping it.
A peer must be able to finish without it. Register before stepping, park only
on Idle. The measurement counts returns from parking, not Notify calls.

## 12f0e802c against 7f09ba24c

Non-test lines in host, files and exec fell from 1,757 to 1,720.
Local ab.py medians, new / old, Vortex except Parquet Q1. T3 measures
the whole late-output query. No separate first-batch clock. All answers matched.

| Query | CPU 1 | CPU 8 | CPU 16 | Wall 8 | Wall 16 | Wall 16 shorter slices |
|---|---:|---:|---:|---:|---:|---:|
| C21 | .961 | .979 | .996 | .964 | 1.039 | 1.019 |
| T6 | .984 | .967 | .975 | .999 | 1.122 | 1.037 |
| Q1 | .992 | 1.001 | 1.000 | .982 | 1.470 | .999 |
| T3 | .994 | .960 | .992 | .988 | .980 | 1.084 |

Wall at 16 is inconclusive. Q1 ranged from .692 to 1.502 at the default
100 ms slice, with CPU within 0.4%. At 10 ms Q1 wall was 1.062 and at
20 ms .999. Other short repeats used 10 ms. ab.py omits wall at one.

One local pass had 16,697 → 13,331 voluntary process switches, mostly
saved on C21. Five instrumented passes had 8,324 → 7,609 resumptions
and 33,998 → 6,244 explicit yields. Some individual runs increased.
At 8 partitions, simulated 30 ms and 100 MiB/s, one Vortex run each
gave C41 46 → 38 GETs (6.364 MB both), 428 → 355 ms wall, 144 → 121 ms CPU.
T9 had 264 → 244 GETs (71.36 → 71.64 MB), 1,337 → 1,089 ms wall,
1,519 → 1,415 ms CPU. These are observations, not repeatable speed claims.
