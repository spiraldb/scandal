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
