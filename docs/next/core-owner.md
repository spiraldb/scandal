# One region, one place to commit · 0a1dcfcd
Read against owner.md and D54–72. Keep the plan, frontier and independent oracle. Change what can be owned simultaneously.
There are nine executable witnesses and ten relevant numbered findings. #10 is a struct builder bug outside this core.
## Values and authority
```
Scan { frontier, config, gate: Arc<Mutex<Live | End(reason)>> }
Live { bank, link, rates, open: ordered intervals, fresh: by (rank,start), ready, parked, output, shared, io }
Region { rows, facts, bindings, waits: [slot], pins, estimate_ns }    // unique, including while out
Lease { scan, position, region, unopened_rights, closed_prefix }        // armed until consumed
Binding = Private(layout, slots) | Shared(layout, references)         // same Slot, different addressability
Slot { work, domain_rows, under, inputs, spans, state: Idle | Waiting | Making | Made(Result) }
Shared { by_key: Key -> (root_cover, slot, pins) }                    // one per live key
Key = (Work including declaration/expr/generation, domain_rows, selection by value)
Edge { from: slot, users: root interval, to: extent | shared slot, strength: need | evidence | ahead(p) }
Io { extents: (source including revision,start) -> (end, pins, Missing | Flying | Known(Result)), issue_order }
Read { private origin, immutable span, issued_ns, settlement }       // linear device slot and reservation
Output { order, closed: position -> (end, optional Batch, charges) }  // take whole
Worker { role, scratch, optional groups }                           // host owns between calls
```
Only the shell enters the gate. Inside, one mutable Live owns all transitions, including I/O, with bank access in that order.
No frontier, recipe, submission callback, wait or clock read under it. Return detached payloads for destruction outside.
* Worker turn chooses Explore (fresh), I/O (issue), CPU (resumed). Claim exchanges a position for a Lease under the gate.
  Open keeps the interval even when its value is outside. An ordered scan takes first row, otherwise least rank then row.
  The worker calls next, enters, binds inputs once and runs ready slots in place until a real wait, cut, error or close.
  On a cold link the worker may switch to I/O at the first miss and return the reads in the same transaction as parking.
  With flights under way the I/O role pulls the waiting union in batches. Settle already arrived packets together without waiting.
  Immutable host hits by Source + range lend slices immediately. They cost memory but no flight. More extends the same slot.
  Ask inputs in dependency order. Required failure short circuits, optional failure lends None. Made is a notice, never a lookup table.
* Only Lease can cut, park or close. Cut consumes facts once, gives each child intersecting bindings and outstanding notices.
  The best child takes the claim. Unopened siblings are fresh. Pre-existing demand stays charged and is divided by reach.
  One lease may carry a contiguous run within its time grant. Private cuts keep unopened rights and the closed prefix in that lease.
  Flush the run at the grant boundary or before a shared operation. No new slot lifetime or route for delivering a batch.
  Register waits and test readiness in one transaction. A completion moves an enabled region directly to ready or the completing worker.
  A wake is a hint. Register and recheck before sleeping. Signal actual waiting hosts across scans on bank grants.
* Close retires scope pins, inserts the exact pair including zero rows, or advances a gap. Host take consumes the pair and its admission.
  In rank mode deliver in closing order. No narrowing, even under a new bound. Keep charges on the backing through host handoff.
* Only end(reason) can replace Live. Last delivery, first required error, cancel, scan drop and armed lease drop use it.
  Everyone publishing needs &mut Live. A return to End discards its own payload. Errors are visible immediately even behind a blocked head.
  No queue can receive after end. A device takes Reads directly from a turn at its commit point. There is no later submit callback.
  Already transferred reads keep their device credit. Only Read.complete(self, ...) or its destructor can return it to that origin.
## A cut never divides a private node
The rows of a slot are in its own domain. Even an entire dictionary can numerically fit inside one of its users.
Placement supplies the declaring node's reach in root rows, including all aliases, and the remaining legal boundaries.
Private creation needs a unique placement and `Region<Sealed>`. Only `Region<Divisible>` has split(self). The walk consumes it to obtain `Region<Sealed>`.
A scope which could be divided is shareable even when today there is only one user. An unexpected cut after sealing is a broken walk.
This is the extra cost over the proposed two-way geometric test. It removes every transition between private and shared.
Private layout positions are unique by construction in the placed plan. Repeated asks use that position and check only the selection.
For a shared ask intern the full key under the gate, independent of scope number or which sibling arrived first. Only the vacant
entry mints a maker right, taken once the inputs are ready and returned only for More. Install its answer there. Even a child that missed the notice sees the same prerequisite through its binding.
Keep the entry while any open interval intersects its reach, including unentered siblings. Remove it when that last interval closes.
A shared input must live at least as long as its user. Place a reused values plan once at the common declaring node, including mixed pages.
## Demand and cover
* Bind attaches a whole ask to the disjoint extent union before the worker can publish any results from it. A miss becomes a pin
  immediately. Only holes are new. Late joins see landed success or failure. No lazy request iterator or deferred release queue.
  Follow each demanded slot's own forward dependencies. Split intersects users per edge. A wake index may name positions but cannot grant credit.
* I/O chooses current head edges first, then other needs, admitted evidence, lastly ahead. Charge debt only for the head's uncovered part.
  Join contiguous holes under available credit. Batch draws, landings and refunds. Last pin erases Known, withdraws Missing or leaves
  Flying to its Read. Landing transfers a charge only into a pinned success. A pinned failure is remembered with no byte charge.
  D71 ahead has a span and likelihood but no recipe capability. Buy only near dry with neither need nor evidence waiting and spare credit.
  Coverage plus a survivor permits a real ask to attach. Closing withdraws unsent edges. A failed speculative read proves nothing.
* Count claimed until handed over, including running, parked, refused, flying, ready and closed behind a gap. Count each region once.
  Price stock in ns at the measured drain interval. Track exploration supply, issue/flight, decode and host take separately.
  D61 low is a wave plus refill (mean flight for reads), high adds 500 measured moves. Keep a productive role to high,
  else take largest eligible low deficit. Bound unreturned work even when latency grows. Recheck issue per hole, reserve head progress.
  A frontier suffix isn't explored stock. A cut cannot spend its parent's ticket twice. No speculative debt.
## Why each old trace stops
| Review | Ownership exclusion |
|---|---|
|1 unwind, head or tail|An open position outside Live is a Lease. Losing it consumes Live itself, independent of output order.|
|2 prerequisite|Inputs address permanent slots. A child's notice list has no authority to answer an input.|
|3 wrong borrower|Debt takes a head-intersecting edge. No parent mailbox or unrelated subscriber is a possible argument.|
|4 runaway|Only handoff or retirement removes a claim. Parking and finishing out of order cannot increase admission.|
|5 reread|Bind is acquisition of the pin itself. No accepted request exists without it when the last other pin retires.|
|6 duplicate|A divisible key has one directory entry, including late discovery. Private positions admit no second declaring region.|
|7 cancel|Publication consumes a live borrow. End has no queues. Pull transfers a read at issue, leaving no deferred submit.|
|8 abandoned|Only a pinned extent can own landed credit. Otherwise the reservation dies with the read.|
|9 failed byte|Known stores Result for the pin lifetime. Only Missing is issuable.|
|11 settlement|Opaque consuming read owns one return route. No mutable span, ticket constructor, disarm or target scan.|
## Seam and plan
Keep Frontier, Selection, layout, recipes, More and Batch. Add placement reach and sealing to the engine builder, opaque `Read<K>`
with complete and span(), pull instead of submit, host resident lookup, and an ahead offer of spans only. No format callback.
Formats give declarative structure, scope, identity and evidence. The engine binds keys, prices and schedules. No futures.
Frontier facts are one intersecting lattice. Price offers including exact conjuncts by expected exact continuation saved per cost,
using marginal joined bytes, delay and CPU. Each projection segment becomes eligible as soon as covered, even if another waits.
Dict, Deletes(child, deleted plan), separate validity and List are plans. Resolve deletes before fallible work. Split expressions
into codes, values, offsets and elements. Host Emit gives expressions, aggregates and unnest. Always push aggregates to zones first.
For grouping keep one worker-owned table across leases. Apply a keyed partial once on successful consume, discard on abort,
and move each table to final reduction at the barrier after last input. Where grouping loses, emit groups of one. No table in a region.
## Concept count
Count execution concepts once, excluding field names, configuration, payloads and implementation containers. Both use 26.
1. scan, worker, role, mark, wake, bank, charge, link, frontier, region, facts, layout, scope
2. declaration, slot, recipe, input, selection, key, source, span, extent, read, packet, batch, output
Today's extra 20 are stage, lane, sample, view, decision, event count, sleep key, wave, token, block, holding,
origin, inbox, subscriber, waiter, address, claim, request, delivery and returns. Total 46.
The design adds 9 to the common set, namely gate, lease, binding, seal, directory, edge, pin, issue order and rate. Total 35.
Delete the former protocols including promotion, reverse credit tracing, grant fences, release packets and second order in the bank.
Keep mark selection and wake semantics. The experiment reuses View, Decision, EventCount and SleepKey from the old crate.
## Prototype and revisions
crates/scandal-next-core/examples/owner beside floor. Same shape, Table, recipes, allocator and raw control. No seam or reader edits.
Prediction was that eliminating needless stage posts would make one commit per region cheap. The 32-worker tiny-file pilot refuted it.
A section is still shared by all claimants. Keep a contiguous resident run within the old 1 ms grant. One prefix leaves at commit.
A second wrong assumption was that the current head must already have a claim. A concurrent cut revealed a gap after later closes
filled the window and a pilot slept. Reserve a claim for the next row when no output is available. races.rs forces that interleaving.
Two workers also raced to install the same shared reference. The declaration now gets or initializes the directory's canonical reference.
Tests via `cargo +ohm test -p scandal-next-core --example owner`. 16 passed in debug and release with counts in release, plus 19 schedules of the actual gate lock under Loom
(target-scoped --cfg loom, --features loom, filter loom_). Other atomics outside the gate are not exhaustively modeled.
review.rs ports all nine witnesses to pulled, consuming reads. The original file is untouched. Eight outcomes match literally.
stalled_head line 168 expects Pending after a tail panic. That conflicts with immediate terminal failure. The original assertion failed.
The port requires End, zero credit and immediate Lost(1..2), then EOF. No artificial Pending. Additional tests cover #7 and #11,
delayed entry, the window gap, overlapping fragments followed by More, and a second free slot before division.
## Paired floor
Ohm 1.100.0-18 release, LTO off, 16 units. First --features counts, owner W 3 512. Then uninstrumented owner W 3 for W=1,32
in one node-1 quiet.sh session. Three rotations. Summed thread CPU µs/batch including device and host drain. Raw is median control.
Each delta is the median of three same-width differences. Large, Small and Dict 4,096 batches, Wide 512, Files 40,000 per timing arm.
Counts per batch are median **core mutex acquisitions / allocations including realloc / parks / resumes on another worker / device packets**.
Parks count transfers through the scheduler even back to self. Packets count outbound vectors before the device groups pending returns.
Thread startup, scan open, host channel internals' locks and the allocator's own locks are outside the lock count.

| Shape W | Raw | Resident Δ | Resident counts | Device Δ | Device counts |
|---|---:|---:|---|---:|---|
| Large 1 | 133.2 | +3.6 | 1.00 / 26.75 / 0.00 / 0.00 / 0.00 | +19.6 | 11.00 / 37.04 / 1.00 / 0.00 / 1.00 |
| Small 1 | 185.1 | +4.4 | 1.00 / 26.75 / 0.00 / 0.00 / 0.00 | +21.4 | 11.00 / 37.04 / 1.00 / 0.00 / 1.00 |
| Dict 1 | 133.6 | +5.7 | 4.63 / 31.13 / 0.00 / 0.00 / 0.00 | +24.5 | 12.50 / 43.55 / 1.25 / 0.00 / 1.12 |
| Wide 1 | 1091.3 | +125.6 | 4.00 / 386.00 / 0.00 / 0.00 / 0.00 | +327.9 | 17.00 / 543.08 / 2.00 / 0.00 / 2.00 |
| Files 1 | 5.4 | +2.9 | 0.04 / 22.11 / 0.00 / 0.00 / 0.00 | +23.1 | 17.00 / 33.08 / 2.00 / 0.00 / 2.00 |
| Large 32 | 141.8 | +11.7 | 1.05 / 26.78 / 0.00 / 0.00 / 0.00 | +100.5 | 10.60 / 36.39 / 1.00 / 0.88 / 0.74 |
| Small 32 | 197.4 | +11.1 | 1.10 / 26.79 / 0.00 / 0.00 / 0.00 | +104.3 | 10.78 / 36.40 / 1.00 / 0.89 / 0.76 |
| Dict 32 | 142.3 | +46.4 | 4.26 / 30.68 / 0.00 / 0.00 / 0.00 | +127.5 | 13.15 / 42.91 / 1.39 / 1.19 / 0.87 |
| Wide 32 | 1170.6 | +213.6 | 3.92 / 385.61 / 0.00 / 0.00 / 0.00 | +643.3 | 13.81 / 534.71 / 2.00 / 1.83 / 0.88 |
| Files 32 | 5.9 | +5.3 | 0.19 / 22.14 / 0.00 / 0.00 / 0.00 | +133.3 | 13.93 / 29.06 / 2.00 / 1.70 / 1.09 |

Both scan arms check batch count and fingerprint sum, recipe count including dictionary makers, physical reads and bytes, and zero final credit.
Resident uses a precharged immutable synthetic image, zero submissions. Device reads / bytes per batch in table order are 4 / 262144,
4 / 262144, 4.5 / 264192, 105 / 6881280 and 2 / 1160. Raw CSVs in /mnt/nvme/sn/bench/owner/{batched,batched-time}-{1,32}.csv.
Historical resident reference only, from corebuild4, approximately +30 Large, +590 Wide and +27 Files. No cross-session speed ratios.
Private hits avoid transfers. At 32, resident Files clears 10 µs, Large and Small narrowly miss, Dict misses and Wide costs 2.03 µs/column.
Prediction was that one I/O transaction per wait would be cheap enough. It still serializes issue and returns with every claimant.
At 32 a park normally changes worker on device. Batch already pending work at both boundaries. This lowered packet counts but leaves the
gate too expensive for device scans. Keep linear ownership. For production let one I/O role take a whole set of parked regions under
one commit. Keep the canonical pins in Live. Let the I/O lease sort and join a snapshot outside the lock, then validate only
changed spans on return. Only that live commit can mint Reads. A dropped I/O lease ends the scan like a dropped region lease.
## Limits of the experiment
Single root domain. with_grain certifies unique regular placements, otherwise all scopes use the directory. Cut-after-seal asserts.
The old seam still allocates Value Arcs. An atomic claim and OnceLock serialize makers. New scopes intern at ask. Names and slots use fresh storage.
One shared service estimate plus physical reads and mean flight, two-wave cap and a cold first request set. Independent host and
stage drain estimators, exact backing charges, cross-scan wake fairness and joining adjacent holes into one submission remain design work.
A weight learned after allocation may overdraw. The example shares overlaps at extent granularity. It does not split an existing
larger missing extent to lend only a subrange on debt. Unsupported walks can panic and abort. The floor is synthetic.
No format port, 320-query rerun, group tables, ahead activation, old engine suite or full judge in this experiment.
