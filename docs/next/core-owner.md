# Ownership in scandal-next-core

## One order at the scan gate

A scan owns a frontier and a gate. Only a live gate can publish. The gate protects
region positions, the directory, extents, the output prefix and the worker choices.
The lock order is scan then bank. Frontier calls, decoding, resident lookup, device
submission, waiting and clock reads belong outside both locks.

An open position is (frontier rank, first root row). In ordered mode rank is first row.
The open interval stays in that order even when a worker holds its contents.
Fresh, ready and parked jobs occupy disjoint vectors in descending position order.
Parked jobs with exhausted read cursors wait separately so a refusal reaches the
first unsent demand directly. A claim takes the least eligible position.
An armed lease owns the region until cut, park, close or cancellation on loss.

A cut splits facts and intersects bindings with the children. A sealed, unaliased
layout binds directly by slot number and precludes further cuts. Private results
are plain options. Slots index the region's flat list of initial edges. Additional
edges belong to the slot that asked for More. Shared declarations intern
(work, domain rows, selection) in the directory with the declaring root reach.
A single maker runs the recipe. A lease enclosing the full reach can publish
without locking for a peer. It keeps the result and pins for any later split.
More extends that slot. Publication revisits its waiters. Required errors propagate and optional failed inputs supply no value.
An open interval intersecting the reach keeps the entry alive.

## Reading and landing

A binding pins disjoint extents by source including revision. A sorted vector
of offsets per source points into a slab. A split copies users to the right.
Park records remaining pieces, needs first. Cursors skip issued or known pieces.

Worker issue and device refill take the same gate. Check the first piece for
admission, then collect outstanding demands across parked regions. Recheck
splits, sort by source and address and collapse duplicate demands. A required
user makes a piece required. Never join evidence alone to required work.
A failed joined read affects all its pieces, even across regions.

Reserve wanted bytes in priority order before spending spare credit on gaps.
Only the first open position may borrow. Walk each source in address order.
Bridge unoccupied gaps strictly cheaper than a request at Link's fitted rate
and latency. Limit joins to that bandwidth-delay product divided by bank slots.
Without a positive product only touching pieces join, without a size limit.
A single piece can exceed the limit. Keep the head's run together when a
lower address would split it. Issue groups by earliest user, needs first.
Count each issuing region in flight until its last outstanding piece lands.

A consuming read owns one slot, a physical byte draw and a typed route home.
Read::wanted_bytes excludes gaps. Each flying extent records the next wanted
offset so landing skips padding even if a later binding now covers the gap.
Link samples physical bytes. Recipes see only their requested slices.
Completion settles adjacent replies for the same origin together. An exact
success holds its backing and charge inline. Splits or joins share one backing.
Landing visits only named regions. Any runnable slot makes its region ready.
The last binding releases its bytes. A successful backing can also serve workers
already binding when it was released. A failed range never gets that extension.
While failed bytes remain bound, new frontier leases run one at a time to order
last close against late More. Existing leases may finish and device issue continues.
A long-lived failed shared input can therefore reduce parallelism.

Bank::new(memory, slots, submit) takes one nonblocking function for all scans
on a device clock. Both turn and landing send owned waves outside both locks.
Completing or dropping a read asks weak routes in refusal order until full or
exhausted, even after end. Drop uses the issue timestamp and samples no rate.
An active submitter drains concurrent and synchronous refills before returning.
Keep its receiver alive through the last landing. A completion returns nothing.

## Workers and output

A host keeps a Worker per id. Explore takes fresh work, CPU takes the oldest ready
region and I/O issues a wave. Keep a productive role to its high mark, then prefer
the largest low deficit. The last issuer has priority for the next I/O wake.
The last worker can switch. Turn returns Did, Idle or Done.

Price a role move at the observed dispatch cost, smoothing with weight 1/8.
A role's high mark adds 500 times that cost to the low mark. Issuer preference
yields when another worker cannot take an available turn.
Measure service per region on leases running recipes, including those asking for
more bytes. Explore while queued ready service divided across workers falls short
of the next delivery. Use mean flight time including queueing and at least fitted
latency plus transfer for a pending span. Flights supply no ready service.
Allow the head through. Bound unfunded work by available bytes, including room
for waiting job records behind occupied slots. The host can stop exploration when
the expected time to drain its output covers service. Both next and drain sample
handoff intervals. Late timestamps never rewind the sample.
Packets use estimated service and a supplied millisecond budget. Claim ready jobs
individually. Private siblings can stay local.
A lone worker waits to decode later arrivals behind the ordered head.
It can still explore and issue reads ahead of that head.

Gate exit counts available fresh turns, ready packets and one possible issue.
It deducts workers already notified, selects idle workers and alone returns Idle.
The host drains take_wakes and retains permits that race with parking. Selection
persists until reentry. Output sets a separate host bit. End wakes all sleepers.
A closed ordered interval advances the prefix even if it emits nothing. Ranked
results leave in closing order. Taking a failure ends the scan at that item.
End discards later publications. Cancellation and losing a lease also end the scan.

Read admission uses bank credit. Decoded values debit after allocation and
aliases share the charge. At exhaustion a weighted close ends its packet.
Wait for releasable output, or advance the head to unblock ordered or shared
values. Handoff refunds before wake selection. Resident hits can overdraw too.

## What a hard limit would take

Each recipe must promise peak additional bytes before it runs, including scratch.
Rows and types suffice for fixed widths. Variable widths need size metadata.
Reserve that bound before dispatch and transfer actual weight to the result.
Refund the rest on success, or all on More, failure, unwind or cancellation.
Reserve resident bytes too and prohibit head borrowing under a hard limit.
Park refusals until refunds and retry the oldest dependency chain first.
Split or reject a chain whose pinned inputs plus bound cannot fit.
Today's opaque recipes provide neither those bounds nor a memory wait state.

## 29 execution concepts

1–7 are scan, gate, worker, role, mark, bank and link.
8–14 are frontier, region, facts, lease, layout, scope and declaration.
15–21 are binding, directory, slot, recipe, input, selection and key.
22–29 are source, span, edge, extent, read, packet, batch and output.

## Boundary

Formats supply structure and dependencies. The frontier controls which slots
are asked for. Naive still lacks shared delete reach and root row selection.
Evidence valuation, segment eligibility, fetching ahead, expression splitting,
aggregation and unnest remain planner or host integration work.
