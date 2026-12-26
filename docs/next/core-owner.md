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
A single maker runs the recipe. More extends that slot. Publication revisits its
waiters. Required errors propagate and optional failed inputs supply no value.
An open interval intersecting the reach keeps the entry alive, including a sibling
that has yet to enter. Directory retirement still examines shared entries on commit
and can search open intervals in rank mode.

## Reading and landing

A binding pins disjoint extents by source including revision. A sorted vector
of offsets per source points into a slab. A split leaves the left index valid
and copies the users to the right. A leading close advances the vector start.
The first waiter fits inline. Park records the remaining pieces, needs first.
Advancing a cursor skips pieces already issued or known.

Worker issue and device refill take the same gate. Check the first piece for
admission, then collect the parked prefix allowed by the flight mark. Recheck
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

The bank holds limits, actual usage and weak routes in first-refusal order.
Freeing capacity takes no credit for a waiter. After unlocking, ask each front
scan at its own gate until full or the queue is exhausted. Skip dead or empty
routes. A host must start every read returned by a turn **or a completion**, even
for a different scan. Drop has no recipient for new reads. It returns the slot
and asks the waiting gates to wake eligible issuers. Late reads settle after end.

## Workers and output

A host keeps a Worker per id. Explore takes fresh work, CPU takes the oldest ready
region and I/O issues a wave. Keep a productive role to its high mark, then prefer
the largest low deficit. The last issuer has priority for the next I/O wake.
While a peer holds a lease, keep the issuer through an empty queue if the
observed exploration interval fits the same move allowance as the high mark.
Dispatch and wake selection agree on this. The last worker can still switch.

Measure stock in time at observed exploration, flight completion and host drain
intervals. Low covers a wave plus refill where applicable. High adds 500 times
the learned move cost. A changed role samples the supplied clock across dispatch
and updates an exponential mean with weight 1/8. This includes contention and
issue work. A frozen clock leaves the configured seed unchanged.
Exploration has a two-wave cap with room for an ordered head to make progress.
Packet size uses estimated service and the supplied one millisecond clock budget.
A lease takes ready jobs individually so peers can help during a long recipe.
It can keep unopened private siblings locally until flush.

Gate exit counts available fresh turns, ready packets and one possible issue.
It deducts workers already notified, selects idle workers and alone returns Idle.
The host drains take_wakes and retains permits that race with parking. Selection
persists until reentry. Output sets a separate host bit. End wakes all sleepers.
A closed ordered interval advances the prefix even if it emits nothing. Ranked
results leave in closing order. Taking a failure ends the scan at that item.
End discards later publications. Cancellation and losing a lease also end the scan.

Nonzero decoded weights debit the bank and aliases share the backing charge
through handoff. The limit controls read admission. A recipe reports weight after
allocation, so enforcing a hard decoded limit needs a bound before running and
a way to retry admission on refund with head progress. Resident hits can overdraw too.

## 29 execution concepts

1–7 are scan, gate, worker, role, mark, bank and link.
8–14 are frontier, region, facts, lease, layout, scope and declaration.
15–21 are binding, directory, slot, recipe, input, selection and key.
22–29 are source, span, edge, extent, read, packet, batch and output.

Rates belong to link and stage measurements, sealing to binding, grain to packet,
and charges to the backing held by a slot or extent. A span hold is binding lifetime.
Worker selection is part of gate exit. Address sorting lasts one gate visit.

## Boundary

Formats supply structure and dependencies. The frontier controls which slots
are asked for. Naive still lacks shared delete reach and root row selection.
Evidence valuation, segment eligibility, fetching ahead, expression splitting,
aggregation and unnest remain planner or host integration work.
