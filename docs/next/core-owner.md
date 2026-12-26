# Ownership in scandal-next-core

## One order at the scan gate

A scan owns a frontier and a gate. Only a live gate can publish. The gate protects
region positions, the directory, extents, the output prefix and the worker choices.
The lock order is scan then bank. Frontier calls, decoding, resident lookup, device
submission, waiting and clock reads belong outside both locks.

An open position is (frontier rank, first root row). In ordered mode rank is first row.
The open interval stays in that order even when a worker holds its contents.
Fresh, ready and parked jobs use disjoint maps keyed by that position.
Parked jobs with exhausted read cursors wait separately so a refusal reaches the
first unsent demand directly. A claim takes the least eligible position.
An armed lease owns the region until cut, park, close or cancellation on loss.

A cut splits facts and intersects bindings with the children. A sealed, unaliased
layout binds slots privately and precludes further cuts. Shared declarations intern
(work, domain rows, selection) in the directory with the declaring root reach.
A single maker runs the recipe. More extends that slot. Publication revisits its
waiters. Required errors propagate and optional failed inputs supply no value.
An open interval intersecting the reach keeps the entry alive, including a sibling
that has yet to enter. Directory retirement still examines shared entries on commit
and can search open intervals in rank mode.

## Reading and landing

A binding holds disjoint extents by source (including revision) and byte range.
A parked region puts its position on the unresolved extents and keeps its own
remaining spans, needs before evidence, then source and offset. Splitting an
extent copies the interested positions. A shared byte can be in several demands.
Advancing a cursor skips bytes already issued or known.

A worker and a returning device use the same gate commit. Walk from the first
parked demand until the limit or first refusal. Check each piece, including splits
after registration. Join adjacent missing pieces of equal strength in that region.
Count a region in flight until its last physical read lands. Only the first open
position may borrow bytes. A head with many columns can send them in one turn.

A consuming read owns one slot, a byte draw and a typed route home. Completion
settles adjacent replies for the same origin together. Each successful allocation
carries one charge shared by its slices. Landing visits only covered extents and
their named regions. A region becomes ready when any requested slot can advance.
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
A notified decoder can keep its turn while the issuer waits. An active peer can
change roles when work would otherwise stall.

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
Worker selection is part of gate exit. There is no separate order for issue.

## Boundary

Formats supply structure and dependencies. The frontier controls which slots
are asked for. Naive still lacks shared delete reach and root row selection.
Evidence valuation, segment eligibility, fetching ahead, expression splitting,
aggregation and unnest remain planner or host integration work.
