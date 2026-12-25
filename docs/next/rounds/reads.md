# Reads

Requested seam changes, smallest first
1. Add Buffer::empty(). Empty spans currently require concat(&[]).
2. Give Read a private completion guard so Device can report silent drops.
   Until then fetch::Flight wraps Read. Passing a bare Read to Device loses the guard.

Only the I/O role owns Reads<K,W>. issue takes (Span, first row, W), head and
issue time. Retry with [] on credit or head change. land consumes a Flight.
Drain ready into a packet before touching scopes. Dropping a Flight returns
credit, queues a failure and signals the scan. A waiter is a weak address
with live(). The receiver must still upgrade it before writing to a scope.

Each incoming Span needs one Source value lookup. The map, holes and flights
then use object numbers. A refused draw sweeps idle landed extents before
retry. Only the head's uncovered pieces may borrow. A gap costs at most one
Link trip and 64 KiB, with gaps at most half the flight. Credit covers the
whole backing. The seam cannot report extra allocations inside slice or concat.
Dead waiters cannot pin bytes. Idle data and weak records can stay until evict.
A sweep visits all records. A retry sorts pending pieces again.

Ohm lib tests passed, including 14 fetch tests and two byte oracles at 20,000
seeds each. Target-scoped Loom passed drop racing a landing and drain.
No scan integration, old scan trials, format runs or independent review.

Standalone example fetch, Ohm release, LTO off, 16 codegen units. Counts first.
Each request produced one eight-byte flight, verified on return. 1,000 objects,
interleaved, ample credit, numeric waiters, 16 per issue. At 32 workers one owns
Reads and 31 produce packets. Five alternating rounds in one quiet.sh session.
Median thread CPU ns per request includes teardown. Total adds packet production
and handoff. Locks count core acquisitions. Allocations include reallocations.

| spans | workers | locks | alloc | fetch ns | total ns |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 1 | 2.125 | .170 | 606 | 641 |
| 10,000 | 32 | 2.125 | .171 | 527 | 605 |
| 100,000 | 1 | 2.125 | .237 | 771 | 806 |
| 100,000 | 32 | 2.125 | .237 | 728 | 857 |

Predicted flat worker cost from single ownership.
A shared producer queue changed order. Bounded sends per packet added wakes.
Use ordered lanes handing off 16 packets together. Fetch alone meets the bars.
Total CPU still grew 6% at 100k. Physical reads scale linearly, CPU per span
rises with table size. Ordered lookup is logarithmic within an object.
