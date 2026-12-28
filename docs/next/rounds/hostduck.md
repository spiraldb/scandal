# DuckDB at 5e644ec7f
Local workers pull after Continue and Idle, keeping a handle until output or park.
Adding async local reads raised warm CPU 33–74% (async.md).
Remote tasks pull again until empty. Blocking callers help on Idle.
ReaderQueue reserves queued calls. Unbounded refill once spun (async.md).
The drain mutex covers entering and leaving submission, even for empty batches.
One bell per seat cut C23 parks from 3,342 to 275 (cursor-last.md).
Notify reaches all seats. Local reader demand picks a waiter, then reads pass it on.
Bind and device use a process clock. Pipeline steps and reads use a scan clock.
Directory cells publish discovered plans. LastFooter belongs to the old engine.

## Decisions at 50f5755e5

A probe counted registered waiters at output when more_reads was positive.
One of 112 local query executions caught it, Parquet Q3 with 16 threads
and two parked peers. This shows the missed handoff, not how long it lasts.
Output now passes demand like a read. The regression test uses Ask and two
registered bells. Keep the seat ring for work, the reader bell for demand
and notify for memory retries and multi-batch output. All use the same bells.

No async pool means the worker reads on demand and before parking. Waiting
until Idle alone raised Q1 CPU 7.5% at eight and 3.8% at sixteen, with
roughly twice the batches at eight. With a pool, one task takes one read.
Only a nonempty submission enters the drain lock. A single clock and read
completion serve both. Removed the local async experiment and host local flag.
Next and readers fell from 848 to 834 lines excluding tests.
No stale zone ordering found. Reduction locks the handoff of its sole
merger, released during merge and export. It stays.

## Measurements against 5e644ec7f

DuckDB native suites, Vortex dq10 and SF1, Parquet for Q1. All answers matched.
ab.py ratios new / old. Wall at one is unavailable. T6 and T3 at 8 and 16
use longer repeats with 5 ms slices because the 20 ms slices approached
query duration. Initial eight-thread wall ratios were 1.308 and 1.090.

| Query | CPU 1 | CPU 8 | CPU 16 | Wall 8 | Wall 16 |
|---|---:|---:|---:|---:|---:|
| C21 | .985 | 1.020 | 1.003 | .987 | .976 |
| T6 | .986 | .970 | 1.038 | .986 | 1.021 |
| Q1 | .993 | .973 | .999 | .939 | .902 |
| T3 | .989 | 1.013 | .970 | 1.018 | 1.011 |

Local HTTP with 30 ms per GET, eight threads, five runs each after T9
varied by 12% in the first pair. Median GETs, CPU ms and wall ms respectively
were C41 37 → 34, 153 → 145, 411 → 441 and T9 204 → 203, 1477 → 1467,
1167 → 1220. Remote wall medians rose with overlapping ranges and both
directions in paired runs. Parity is unproven. C41 returned no rows on dq10.

Eight further alternating pairs counted HEAD requests. Every run had two
for C41 and fourteen for T9. Median wall was 446 → 456 and 1126 → 1153 ms,
CPU 165 → 172 and 1530 → 1488 ms. Neither shows a consistent wall loss.
All 22 targeted tests passed, plus 2,000 aggregate comparisons (51 shared errors).
