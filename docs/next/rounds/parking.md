# Waiting for a wake

Run the scandal-next library test `generated_parking` with the fuzz profile
and `--features gather` for all three drivers.
`SCANDAL_SEED` is the first case and `SCANDAL_CASE_COUNT` the length.
A single host thread consumes each worker bit before entering step. Only
a ring can restore that bit after Idle. Pulling is a separate action with a
shared reader bell and a limited number of outstanding tokens. A successful
pull keeps the invitation until None. Completion alone gives back capacity.
The trace records the last fifty actions, live seats, runnable bits (65536
for readers) and bytes charged to the shared bank.

`generated_cases_on_workers` tests answers. It chooses even idle workers and
drains reads after every step. The cursor fixture completes reads in the same
turn. The toy simulator in tests/sim diagnoses a missing common bell, but
its workers pull before stepping and all resume together on reader demand
or a device seat becoming free. It cannot separate an idle reader from an
idle worker, or leave just the woken worker behind. Here the scheduler
fixtures supply small real plans and the host schedules each call separately.

A scan shares the bank with another scan, Gather or Load. Load has no
worker notification. Its caller resumes parsing on landing or returned
token, and the bank signals a refused pull. Dynamic advice tightens
between steps. Ranking produces its own marks. No system clock is read.

With four processes the 200,000 cases from seed zero passed in 14.8 s
(fuzz, Gather enabled). This includes single groups, several files, deferred
directory opens and varying costs per simulated clock tick. The ordinary
2,000 plus the three regressions took 8.41 s in the ci profile with Gather
and 7.56 s without it. This tests progress. The answer oracles stay separate.

## Calibration

50,000 seeds from zero with one or two scans, latched seats, one-byte pages
and zero simulated CPU inside a turn (test frame 5707fdc8c). The trunk
a032895d0 stalled 4,018 times. Reapplying 32777603c to 9614fa8cb^ on
scratch stalled 4,024 times, 4,013 seeds in common. That checkout needed
the ledger accessor from 7f7c10d12 and a Bytes constructor fix to compile.
47c951a2a passed all 50,000.

On scratch only, after declaring a hang, check whether the scheduler could
admit work immediately. In every case at least one sleeping scan could.
Classifying each seed once by its first such scan gives the following.

|neon-credit|Transition|Seeds|First|
|---|---|---:|---:|
|5A|Last queued entry discarded, no flight|199|6|
|5B|Pull refused for memory, blocked opens admission|3,824|11|
|2|Top-N retires, remaining awake worker leaves|1|49,228|

These three schedules run separately as regressions. No independent hang
from 3, 4 or 5C. A later landing or the producer's next poll can rescue a
missed ring. The generator neither forces that producer to leave at a
particular goal nor controls which slots die. The existing directed
`tests::pull` cases isolate those transitions with the peer already parked.

## Within a poll

The hidden gate model now uses real cursor seats. The last reader can
change eligibility while a worker temporarily holds the only gate inside
its final recheck. Even if the nudge goes to that worker and it leaves,
the peer must hear it unless the gate was taken. Loom explored 2,584
schedules. The gate and eligibility remain abstract.
