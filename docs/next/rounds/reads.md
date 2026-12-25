# Reads

All seven findings reproduced before fixes with Ohm.
- 1. Pricing partial coverage failed to compile, E0599 on Reads::snapshot.
- 5. Concurrent flights on one revision both had ticket 0. Tickets now advance per scan.
- 6. The third scan got zero of one free slot after the second lost its waiter and retried.
  A failed sibling and retirement during eviction each reproduced the same stall.
- 7. Landing after end delivered one answer and kept four bytes. A silent drop delivered an error.
- 8. Four overlapping 256 KiB reads gave 222,222,222 B/s on a 1 GB/s link.
- 9. Across 4,096 sparse runs, first(1) did 4,098 visits and a covering clip did 12,288.
  RowSet::delivery_prefix and cloning now take under ten and zero respectively.
- 10. The later head waiting on slot 1 got zero flights under pressure.

One I/O owner issues (Span, waiter) packets. Retry with [] on grant, withdrawal or head change.
Only on memory refusal ask which slots the current head waits for. Only those pieces may borrow.
Losing the last pending piece passes a reservation on. Landing checks end under the bank lock.
Drain ready before touching scopes and upgrade weak addresses again. Flight still owns the guard.
Passing a bare Read to Device loses it pending the interface change. Empty spans use concat(&[]).

Share the core Link across roles. Successful reads supply issue and landing times.
The last eight samples give mean flight for queue cover and latency × bandwidth for gaps and prices.
The rate fit needs four samples and 1 MiB or 1 ms. Equal serial sizes retain the host rate.
The scenario oracle now tests this threshold. A window starting mid-queue can overstate latency.

Publish Reads::snapshot(at_ns) occasionally. It copies ranges in linear time, holding no buffers.
Prices::cost gives the signed change in joined bytes before credit limits as of that timestamp.
It subtracts landed and flying ranges, then compares pending work with and without the offer.
Multiple spans use local sorting and scratch for affected objects. Single spans without pending
neighbours need neither. At 1,000 objects a snapshot took 1 lock and 1,010 allocations.
The next 1,000 partial coverage questions took zero of each. Publication is outside fetch timings.
For D59 compare the cheapest exact filter continuation with its expected cost after evidence.
Buy when savings cover marginal transfer, exposed latency and CPU. Compare whole sets on one
snapshot so only the last user saves shared work. Output savings never count. Frontier wiring remains.

Ohm passed 98 core tests including two 20,000-seed byte checks and 2,000 paired quote checks,
six target-scoped Loom models and five selection tests. No old scan, format or full next suite.
Counts first, then one quiet.sh session, five alternating rounds, Ohm release LTO off, 16 units.
One verified 8-byte flight per span, 16 per packet, 1,000 objects. Median thread CPU ns per span.

| spans | workers | locks | alloc | fetch ns | total ns |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 1 | 2.125 | .170 | 405 | 432 |
| 10,000 | 32 | 2.125 | .171 | 387 | 448 |
| 100,000 | 1 | 2.125 | .237 | 532 | 559 |
| 100,000 | 32 | 2.125 | .237 | 544 | 639 |

One owner predicts flat fetch CPU. Both sizes stayed within 5% and below 1 µs.
Total CPU includes producers and handoff. At 100k this overhead rose from 27 to 95 ns.
Fetch meets the bars. Total CPU rose 14% at 100k.
