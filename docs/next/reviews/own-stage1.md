# Build changed — stage 1 of own.md at c0f33e30

Keep one box per region and publish ready work immediately to any poller. Revise lines 100–102 before deleting the code that handles retries, demand and reach.
Checked share (e22ce0a6) against joined3 (14a4bd86, references below). Joined3 includes sn-local through 83d70334. Its four later counterexamples at 0b4429ba are tests only. No builds.

## Blockers

**1. The park can sleep through the answer or spin (72–86, 95–98).**
A checks shared S in `advance` and sees B making it. B publishes S and clears its waiters. A skips “made” S, counts only slow T and sleeps. S may be the guard that closes the region. With S alone there is no signal left.
Conversely a byte-free emit waiting on a private decode has zero byte cells. Counting that as runnable spins before handing off the decode’s want. Counting the emit’s own result waits on work only this driver can do.

Start from unreported `Job.waiting`, including results made since the last pass. Walk bound inputs through `spots/beyond`, including lost scopes. Follow unclaimed work to runnable leaves, observe a busy maker’s publication, and expose all certain sibling bytes together. Exclude ahead offers from waits.
Keep `drive.rs::advance` and deliver each `Made` once per asking region in order. Call `Frontier::next` on progress even with other asks outstanding. Let the planner wait, announce a semantic boundary, release a covered projection or close (`late`, `learn.rs::resume`, `release_ready`).
Preserve `lattice.rs:165–174` saving a sibling’s notice between Enter and Slots. Test `together::second_description_lands_between_enter_and_slots`, plus S finishing between advance and park.

**2. Failure and More are different ways out (66–68, 82–83, 159–160).**
A page needs X and Y. X fails, Y never lands. Decrementing 2 to 1 strands both the required error and the optional fallback. A missing earlier argument must not mask a later required error.
Wake on the first failed byte of a slot or failed required input, irrespective of the rest. Fail that slot, pass None only across an optional edge, let the lattice discard failed evidence. Keep `failed_piece_wakes_a_sealed_page_before_the_other_flight` and `Wide(false)` (one wake for 105 successful pieces).

Both halves wait on S. Its maker appends More then closes on another result. A peer subscribed only to S’s final value cannot issue the new bytes or take over. Dropping the maker must not fail S on More.
Keep one maker claim per attempt. Settle the grant, reject empty More, append pinned edges in order with original sources, inputs and selection, reopen and notify waiters atomically. Under that lock a peer sees the new attempt or subscribes to the current one. Retry hits inline. Only a terminal answer releases inputs.

**3. The box and its issue rights have different publication points (72–84).**
Arm P. An old flight lands, takes the box, queues it and a peer closes or cuts it. The original lease now hands over P’s wants, possibly under the left child’s identical position. Reverse the order and inline completion can precede arming.
Prepare subscriptions off gate. At lease flush under the gate check Live, publish open ranges, settle grant ownership and commit arming with the eligible wants. If already runnable, keep running or queue once without stale wants. Never acquire the gate while holding a cell or park lock.

With one bank slot, B is refused while A’s guard flies. The guard lands. Refill before withdrawing A’s evidence issues obsolete work even if A never runs again. Tie each demand to a live park identity. Revoke on take **before** refill, revalidate at mint, rebuild on repark. Remove by identity so stale cleanup cannot erase a successor. Test `withdrawn_evidence_must_pass_the_slot_to_the_peer`.
Keep holds separate from demand. A dormant shared hole can have zero waiters. Dropping its last unsent request must neither issue nor poison it. Allow later demand to restart it. On cut retire parent demand and derive position, class and borrowing from live child users. Keep issued reservations through settlement.

**4. One span can need several flights (69–79, 144, 163).**
A flies [0,4). B binds [2,6) then [4,6) lands first. B needs two answers, and A’s minted read knows nothing about B. `seam/device.rs::Reply` has ticket and span but no destinations. Walking a snapshot taken at issue misses late binds.

Keep disjoint source/revision pieces in `io.rs` and `extents.rs`. Bind to ordered pieces, each with a stable result. Splits must preserve existing subscribers. Under the gate attach late users to in-flight or settled pieces by ticket. Resolve `Reply.ticket` there before signalling outside. Assemble bytes on workers. Keep the ticket’s wanted pieces only. Failure of [0,6) joining [0,2) and [4,6) must skip a separate flight in [2,4).
Retain successful coverage through the last pin **and** leases already binding Slots/More (`lend/finish`, seeds 1089 and 1211). Removing on landing or making bytes private by slot reach rereads successes. Keep one physical Backing charge through all slices, including padding.

Failure needs the opposite rule. Publishing Err outside the gate before unlink lets a new bind inherit it. Under the gate detach failed pieces and invalid required chains by identity before exposing failure. Old holders keep their answer. Apply this to recipe failures too. Old releases and queued offers must never follow a reused index.

**5. Cancellation cannot find the box (61–68, 90–93).**
`Cell → Arc<Park> → Job → Cell` forms a cycle until a signal takes the box. A stalled flight can retain the entire job after cancel. End and Read drop can both try to finish the same flight.
Keep one strong live park per registration under the gate, weak subscriptions with bounded removal. End swaps state, wakes workers and host and detaches parks, wants, directory and output. Drain boxes without another poll or device reply. Reject late arms, makers, lease commits and taken boxes after End.

Preserve `Gate::end`’s unlock before drop. Move boxes, bound inputs, scopes, values, buffers and losing results to a retirement list. Release these and run finisher drops outside **all** locks. `fail_inputs → Asked::release` can drop the last recipe inside the gate and its destructor calls `ended()` (`local.rs`).

Cancel before mint discards demand. After mint even an unsubmitted Read owns the slot. Settle Read/Taken once on completion or drop, even after End. Register refusals before returning capacity, unlock gate and bank, then `Bank::refill` in D78 order. Only `Bank::submit` calls the device. Its pending queue drains inline completions and rejections iteratively, even on unwind.
Race cancel at every handoff above including subscription before arm, signal before ready insertion and refill before submit. After turns exit and reads settle assert drop probes, empty waits, zero isolated bank draw/taken and `released()`. That last check counts gate references only.

## High priority contracts behind the deletion list

**Signals (95–98).** Two landings can take one Option only once. Freeze one list of distinct (slot, dependency) pairs, initialize counts from that list and subscribe exactly that list. Skipping a now-finished cell on a second pass loses a decrement. Including an already finished cell only on pass two can create a false zero.
Under the cell lock either link or observe completion once. Detach listeners before signalling. Under the park lock latch early readiness or take once. Ignore later decrements after a decisive failure.
P wakes on X. Y lands during the turn, before Q arms or afterwards. If still needed, Q observes Y or gets its own signal. P’s stale ticket cannot touch Q. Prune old tickets even when Y never lands.

Model this with real Loom locks, duplicate edges, two slots sharing Y, two child parks on Y, stale P and cancel. Require one take per eligible park, one maker per attempt and progress driving only a peer. Check `schedule.rs::dispatch` with a stopped preferred issuer too. An idle or notified issuer currently suppresses peer issue, so the host must be able to take its seat (`scan/owner.rs`).

**Cuts and reach.** `region.rs::Divisible::split` inherits unreported asks in intersecting scopes. Keep `Facts::cut`’s pending emit and feedback on the prefix and through/quota on the continuation. A flight landing between child registrations serves both. `Shorter` must still make 7 after the left closes or scope 1 is reused for 9.
`drive.rs::attach/export` already keeps cuttable handles local. Export their bound closure before sharing, even through a sealed asker. Preserve source names, transitive widening, equal selections and both alias declarations with equal reach. Keep private sealed blocks inline.

`lease.rs::commit` checks open intersections including unentered siblings. Scopes, unfinished users and declared reach keep results alive. A closes and its weak `Entry.maker` expires while alias B still needs the chain. Then `fail_inputs` skips the dependent and C joins a failed key. Share one owning binding across aliases until terminal or retirement, outside the directory’s reference-count test. Exclude failed locals from duplicate checks on fresh declarations. Port all four sn-local `tests/local.rs` cases to Taken.

**Prices.** `schedule.rs` snapshots link, share and copy-on-write Paid. `prices.rs::held/prepare/cost` unions overlapping paid ranges with local edges since dispatch, including More and resident hits. Keep one marginal price view per lattice comparison, including pending demand, flights and held successes through scope retirement. Unsent offers and padding buy nothing.

**Waves.** Keep `issue.rs::front/offer/issue` for worker and device. Finish the region within the refill window, deduplicate by earliest real user, upgrade shared evidence to required, keep evidence separate, protect the head and fund demand before padding.
Join adjacent private columns and same-class siblings. Bridge only unoccupied, affordable gaps when crowded, within trip, useful-byte and slot caps. Preserve adjacent ahead joins, spare-credit bets, structure limits, risk, waste and exact slice refunds. Check offer failure before following its index. Count wanted versus physical bytes separately.

`lease.rs::rest/park/flush/expose` batches tiny siblings up to 1 ms, flushing before sharing. Keep the ordered prefix leased, return both on Divide and settle spare credit. Preserve D84’s dictionary and codes wave (`together::covered_pack` expects one 7,168-byte read).
`schedule.rs::turns/room/read_marks` needs region counts for unsent, blocked, flying and payload work. Keep `Rates::sample` for parks as well as closes. Keep first-span cost, drain rates, host and ranked limits, sticky roles and wakes per grant. One joined read can serve several positions.

## Three independently measurable commits

1. Repair binding, retry and deferred drops on joined3 with existing waits. Run the four witnesses, Shorter and Stepped comparisons. Measure binding/close holds, retained bytes and recipe counts.
2. Extract gated issue records from parked jobs, retaining current wake logic and interval settlement. Compare wave membership, padding, offers, refill latency and issue holds. Two people can build 1 and 2 concurrently against the existing pin API. Land 1 then 2.
3. Replace job rescans with worker-prepared waits and cell subscriptions. Integrate arm, withdrawal, More and cancellation together. Move binding and byte assembly to workers. Keep shared interval edits gated. Measure park/landing holds, wake-to-run delay, stale subscriptions and allocations.

Pair each with its parent and the final with joined3 in one session on LIKE and hits 1% at 8/32. Check ordered results, reads, bytes, CPU, wall, peak and gate occupancy by site. Require unchanged physical work and zero repeated live demand across 65 queries. Reject >5% wall loss or <25% total hold reduction for stage 1.

Rebaseline lines 111–115. In `sn-homedelay`’s `holds.md` the 97 ms includes outside-gate split work. Park/landing/close are 26.65/9.52/12.99 **µs per region**. Gate alone was about 91.7 ms of 246 on that run.

**Simplicity.** One box is easier to follow. Byte ownership is harder to follow as written. Missing, flying, reusable and failed still differ. Drop the 48→41 claim. Add listeners to the existing shared result, skip cells for hits and remove separate parked/blocked job queues. One park record can own the box and issue cursor. Keep one readiness rule and one interval index.
