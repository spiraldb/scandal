# Verdict — build changed

Keep worker ownership, local binding and striped lookup. Make home a preference. Require one active poller to finish even if another stream never polls again (`tests/scenarios/contracts/pair.rs`).
Hand review against `sn/share`, without builds. Line numbers below refer to `own.md` unless labelled otherwise.

## Blockers — progress

**1. A fourth wait, for permission to borrow (91–95, 105–122).**
1. H owns the ordered prefix. S is refused memory, registers, retries and sleeps. A later closed batch or another scan pins every byte.
2. H closes with `None`. The host advances `head` to S, checks S’s empty stripe and waits. No charge was returned. There is no new tail, answer or ready item.
3. S can now borrow. Nothing in the message table wakes it. The same gap exists if the cursor moves between S’s head test and registration, or the unordered borrower releases its token.
4. Put S instead at the front of an existing tail. Workers saw it but could not admit it. Advancing the cursor makes it eligible with **no known worker**. The first-close cap lifting on an already published tail has the same missing edge.

**Repair.** Post on cursor, token and admission changes. Wake a registered successor or signal claimers for unowned supply. Recheck full eligibility after linking. Let the head claim even with empty allowance and zero flight time. Transfer the token on cut, exclusion and close. See `credit.rs::retry_when_head_moves_or_subscribes_and_charge_shared_emit_once`.

**2. The three pairs (88–95) have different proofs.**
- **Supply.** A and B raise `hungry`, check empty and pause before setting `asleep`. P publishes a tail, sees two hungry, finds nobody asleep and continues a long recipe. Both sleep. Independent release stores/acquire loads on `least` and `hungry` can also both miss.
  Publish sleeper IDs before checking. Use a common lock on registration or a sequentially consistent handshake. A push to a selected ID must stick even before sleep. Wake distinct sleepers up to available turns, pass on a missed opportunity and unlink once. Treat `least` as a hint.
- **Bank.** A1, A2 and B1 register, retry and see zero slots. One landing frees the only slot and posts to A1. Nobody drives scan A. B sleeps forever with a free slot. Two returns could also select A1 twice. For memory, returning 4 wakes a need of 8 alone while a need of 4 fits.
  Link worker and scan before retry. Pop live requests in D78 order, skip cancelled or unfundable ones and continue while capacity remains. Keep direct refill from a prepared request independent of `home` (`ownreview.rs::direct_refill_needs_no_issuer_wake`). Notify all fitting memory waiters on the slow path. A wake owns no resource.
- **Delivery.** Sound with a serialized cursor and the same stripe lock. Insert first and the poller sees it. Check empty first and unlocking the stripe orders the head store before the inserter’s check. Keep serialized take (`scan/owner.rs`), update held output under the stripe and retain a host permit across poll/park.
  H+1 publishes behind H without a wake → the host takes just H → H+1 is already present. Re-arm on every still-deliverable prefix, skip `None`, preserve `Some(empty)` and stop at the first ordered error. This handshake only covers output.

**3. A landed head is invisible to thieves (28–34, 61–69, 82–109).**
1. A parks H and starts decoding X, or its stream stops polling. B finishes and sleeps. H lands. Only A gets `Answer`. Neither `least` nor `Supply` changes.
2. Even an active B cannot steal H. Pause A for one second and the head can lose that second. Stop driving A and the wait is unbounded. A long decode also defeats the millisecond checkpoint. Unsent reads and `Retry` left at A have the same problem.
3. Removing seats permits another race. A exposes a wake before unlocking `home` → B consumes it and loses `try_lock` → A unlocks without further notification.

**Repair.** Any poller drains a persistent queue of runnable worker IDs for its scan (`reviews/scale.md` §1). Release drive ownership before exposing the permit or retain it on contention. Notify the scan. Zero pollers can pause that scan only.

**Let the landing publish.** Park the unique box in a cell with a short lock independent of the driver. Install one-shot subscriptions, observing completion under each source lock. Arm after registration and recheck for inline completion. Store replies in stable work cells before signalling.
The last prerequisite of *any runnable slot* wins one take of the box under the cell lock, disarms that park’s tickets and pushes `Ready` with a thief wake. Other flights fill their cells. Stale signals cannot reach a new park. Count active tickets separately from unresolved asks. Waiting for all replies hides a decisive guard behind an obsolete read (`review.rs::late`, `stall.md` seed 3).

**Cost.** `quota.md` saw 2,408/3,023 moves (80%). Only 18 were forced. Of the other owners, 1,257 were running, 500 notified, 61 asleep and 572 between turns. Only two thieves had local ready work. Uniform 0–1 ms residuals for running owners alone would give 629 ms summed delay, equivalent to 20 ms of 32-worker capacity if one worker idles per delay. Wall impact depends on overlap and the critical path.

**4. Ending once does not retire work (18, 60, 65, 101, 162).**
- A checks live and runs a recipe → B cancels and stops polling → A publishes to a drained stripe or a late reply fills an abandoned inbox. `End` wakes only the host. A future “look” may never drop those charges.
- A claims the last part → exhausted supply hides running work → a peer could announce unordered EOF. Panic in `part` loses the interval. Also, publish a tail at index 0 → a thief claims 0 → the cutter runs 0 directly. Claim the retained part through the cursor before publishing the remainder.

**Repair.** Count outstanding intervals, replacing a parent by its children before exposure. Guard claims through publication and fail on unwind. Finish after last close and drain. Serialize cancel with take and seal each destination under its lock. Wake all, detach idle homes, tails, refusals, output and unsent reads without another poll. Active turns discard on exit. Settle submitted reads once on completion/drop.
Device rejects a wave inline → dropping `Read` refills → direct submission recursively re-enters the device. Drain such submissions iteratively outside locks (`ownreview.rs::a_device_rejecting_a_wave_does_not_reenter_itself`).

## Blockers — identity and results

**5. The shared machine cannot express today’s work (37–40, 71–75, 136).**
- Ask for dictionary bytes, dictionary, codes and result → following one unfinished edge delays independent code bytes → bytes fail → dictionary can never take because it needs `Done`. A late `wait` also lacks a failed return.
  Expose all certain reads together (D84). Walk bound inputs to runnable leaves, subscribe or observe either terminal outcome atomically. Fail required users immediately, supply `None` for failed optional inputs, report `Made` once per asking region and let the lattice discard failed optional evidence (`learn.rs::resume`).
- A takes a recipe → it returns `Step::More` → keeping `Taken` blocks a helper and dropping the token fails the work. Add a consuming transition back to `Open` with appended pinned spans, previous bytes and refreshed waiters. Reject empty `More`. Keep the original recipe, source names and required bits. Release input arcs on terminal publication, which immutable `Shared.inputs` cannot do.
- A lacks credit → H asks for the same work. Line 72 correctly bars A from taking a recipe. But if A reserves the last device slot (103) then waits for byte credit, H stalls. Require **both** funds and slot before taking. Reserve by checked CAS, undo partial and losing reservations immediately, and subscribe to both the key and funding while refused.

**6. A weak index cannot carry reach (35–40, 135–136, 152).**
- A makes a crossing open → closes before B enters a separate scope in reach → B finds a weak entry → A’s last reference drops before upgrade → B reopens. Removing a failure on finish likewise lets a live alias retry. Stale failures must expire before unrelated later `More`.
  Hold one strong binding through declared reach including unclaimed siblings, asking scopes and unfinished users. Upgrade or replace under one stripe and carry the strong handle through take. Retire by identity at last use, including failures. Preserve first selection and alias checks (`review/races.rs::late_crossing_page_survives_until_unentered_sibling_closes`, `review.rs::failed`).
- A asks [0,4) → an unrelated local slot asks [2,6) of the same revision → both issue [2,4). `seam/id.rs::Key` describes work, and equality of spans still misses intersections. Keep disjoint intervals by source/revision, split around existing flights, and share one backing charge. Prove private **byte** reach separately, including `More`, or use the shared path. Route errors to actual demand, never padding. `quota.md` had warm footers and unsplit Parquet groups.

**7. A part is sometimes a continuation (48–52, 66, 187–192).**
- `lattice/tests/trace.rs::cut_while_a_projection_is_outstanding` reserves three of four rows → `Slots::receive` drains the asks → one result triggers a cut at 3. The prefix still has `Facts.pending`. Without inherited asks `resume` says `Wait` with nothing outstanding. Replanning spends the limit again. A made `closed` prefix needs its emit slot. `Scope` holds only layout and recipes.
- `contracts/script.rs`’s `Shorter` has (2,0) depend on (1,0) → a cut separates them → right reuses scope 1. Rebinding reads 9 for 7. In the other variant left closes and right must make the old input. A landing addressed to the vanished parent is lost. Promote bound dependencies transitively, including made results, flight destinations and charges, before exposing children. Preserve shared handles and external waiters. Transfer pending notices once per retaining child with original selections (D80).
- `lattice/tests/aggregate.rs::whole_sum_survives_another_columns_shorter_zones` credits 1+2+3+4 = 10 to the first two rows because another measure cuts at 2 → lose `through=4` → the suffix can add 3+4 again, giving 17. Give the prefix its result and feedback once. Preserve `through`, `best` and remaining quota on the continuation and emit the empty scalar identity once.

**Repair.** Keep consuming `Facts::cut` for committed prefixes including pre-ask `Slots::emitting`. Restrict lazy `part` to unstarted work. Use `Rows::view` at rank and claim (`Lattice::rank` otherwise sees the whole parent). Keep original zone origins/counts, generations, visibility, expression IDs and shared declarations. Trim placements and scopes by intersection. A clipped zone cannot certify a whole-zone sum. Retain `started_in`, seal and segment coverage guards.
A shared `Arc<Tail<Facts>>` needs `Sync` where the seam promises only `Send`. Freeze shareable data or move pre-split facts. Release spent tails and scope holds even if an idle `Home.tail` caches them.

## High — memory, scheduling and limits

**8. Spare credit and debt have different owners (105–127).**
- A returns `Did` with spare and is never driven again → B sets `low` → no one reads it. Sleeping as specified returns spare. An undriven worker can strand ordinary credit. A correctly admitted head can still progress.
- A’s head borrows and leaves a charged batch → B’s head also borrows. That is two debtors per bank. One bank-wide token would let paused A block B. A head drawing a whole allowance can also lend its exemption to the next suffix.
  Specify one borrower **per scan** with a shared soft budget and report total excess. Borrow only exact necessary shortfalls, never allowance chunks, padding or speculation. Return spare on relinquishing drive or make idle balances reclaimable. Settle debt before reuse.
- Estimate 1 KiB → `Step::Ready` reports 1 MiB → publish an alias → returning all `spent` refunds memory the batch still owns. Retain `credit.rs`’s settlement before publication and `Kinds::retained`. Transfer each escaping debit out of private totals once. Record excess before further work. Last drops, including off-worker ones, must trigger refusal service.

**9. `ahead` cannot enforce D94 (112–119).** With output withheld and 100 bytes free, one cheap closed row sets rate 1 → a region two rows away gets 98 → only 2 remain for a 90-byte earlier row. Rate 90 refuses even a 1-byte request behind two tiny rows. Already drawn allowances bypass both tests.
Prioritize earliest unfinished work across homes while withholding, including local spends and earlier live flights. Ignore abandoned flights. Use width estimates only for sizing. Keep home preference otherwise. `stall.md` found 11 withheld batches (692 MB) at k=1 and 5,152/6,059 parked worker-ms on credit. Its P used global dispatch. `quota.md`’s half/quarter rule took 887 vs 591 ms at eight and 602 vs 743 at 32 against D77. Neither measured this formula.

**10. A stopped host and an early close (99–112).**
- Pause `next` → zero-weight outputs keep closing → the byte budget never fills. Moving the borrower on each close also stacks debt. Keep the delivery cursor at handoff. Bound deliverable backlog by host drain and a worker wave even at zero weight. Preserve room for missing prefixes. Taking a batch must reopen admission and wake enough drivers (`contracts/consumers.rs`).
- LIMIT 1 → first part closes empty → two suffixes see one remaining → the later reserves first, displacing the earlier, or both `fetch_sub` and wrap. Vector cuts must preserve today’s prefix-only reservation. Count aggregate **inputs** and filtered UNNEST **elements**. Hosts trim batches (D66). `bound_sensitive` alone cannot detect `First`.
- Top N closes → before host feedback, W workers claim payload → the bound tightens while they wait → claim-only `excluded` decodes losers. Limit payload until feedback, distinguish structure and recheck before issue and resume. Test `roundsreview.rs::ranked_packed_payloads`.

## Binding owner check by line

| owner.md | Result against the draft and minimum correction |
|---|---|
| 7 | Partial. Keep full selection keys and interval identity (§6). |
| 8 | Gap. Preserve declared scope and reach to last holder (§6). |
| 9 | Preserved by pure format descriptions. Keep timing decisions in the engine. |
| 10 | Gap. A full device leaves another worker at zero local flights → it keeps claiming. Bound pending issue, ready and output by drain (§10). |
| 11 | Fails. Fixed priorities (103–109) cannot see remote ready stock. Restore queue cover from worker counters. |
| 12 | Fails. Every worker issues then decodes. Keep `stage.rs`’s sticky Explore/Io/Cpu roles and both measured marks (D61), with private reads offered to issuers. |
| 13 | Conditional. Keep one marginal-price snapshot per choice, including local and shared paid intervals. A concurrent ask between two index reads distorts the comparison (D56/59/74). |
| 14 | Preserve partial progress. Waiting for every reply delays a covered leaf. Retain `release_ready` and original segment boundaries (§3). |
| 15 | Gap. Delete `Class` → A speculates into the last slot while B has a required guard. Keep required/evidence/ahead priority across workers, fund bets only on a drying queue, withdraw unsent bets, never decode early (D71). |
| 16 | Keep `Dict`, one keyed values table where it pays, and codes (§5). |
| 17 | Keep deletion plans and pending visibility before fallible tests across cuts. |
| 18 | Keep separate validity plans and validity-only reads. |
| 19 | Preserve pushed measures, whole-zone proof and partials (§7). |
| 20 | Keep dictionary and list expression splitting, including distinct row domains. |
| 21 | Keep host `Emit` for projection, aggregates and unnest (§10). |
| 22 | Explicit, synchronous. Preserve worker scratch and host-supplied time. |
| 23 | Fails. Non-Clone permits loss. Enforce unique claim, park and settlement by construction (§§3–5). |
| 24 | Reconcile the update counts below and the divergent stall results (§9) before implementation. |
| 25 | Keep common queries first. Defer column help and topology. |
| 26 | Partial. Finding the least victim scans W hints, with 1.64 transfers/group in `quota`. Sample victims before an exhaustive sleep check. Keep `Supply.tails` off routine claims and measure `lattice/prices.rs`’s shared writer. |
| 27 | Fails D91. Lines 48–52 give the frontier scheduling cuts. Plan states legal ends and cost, worker chooses by D83 triggers, frontier reports semantic boundaries. Keep measured handoff cost and D85 after-open hints. |
| 28 | Keep default files. Open the existing segment for cut facts only when otherwise needed. |
| 29 | Overlap remains in readiness and routing below. No new format callbacks needed. |

## Simplicity and the order of trials

**Counting (26–45, 156–173).** Today `engine/` (excluding tests and timeline), `bank.rs` and `stage.rs` declare 49 structs/enums without aliases. The sketch declares 16 plus at least 11 retained (`Config`, `Closed`, `Turned`, `Rates`, `Backing`, `Edge`, `Part`, `Slot`, `Block`, `More`, `Charge`). `End`, `Wakes`, answers, extents and missing protocols remain uncounted. No demonstrated simplification yet.
Six region locations today (fresh, parked for issue, blocked, ready, running, closed) become five on paper, still at least six distinguishing unsent from flying. Both scans have two lifecycle states. Four shared outcomes remain (open, taken, value, failure). Today two scheduler signals (worker and host) become those two plus four payload kinds (Ready, Landed, Finished, Retry), excluding common device traffic.
`Home.due` and `Inbox.Ready` both decide runnability. `Inbox` routes replies and offers work. Line 134 contradicts `Item`. Remove `due` and reply items via §3. Make `Retry` a coalesced permit, otherwise look step 2 never drains it and exit keeps waking itself. Use one refusal record per wait with a weak scan route. Drop unused `changed` unless it validates a cache. The extra LIMIT throttle is redundant where no sibling can be exposed.

**Before 1.** On today’s gate, pause the parked head’s owner, land and drive only a peer. Require head progress before releasing the owner. Then delay visibility of ready resumes until each owner’s next turn, paired with immediate visibility at 8/32 on LIKE and hits 1%. Reject on any stall or >5% wall loss. Record landing→run p50/p99, idle time, migrations and first-row latency. This isolates home delay without building inboxes.

**Fix the denominator.** `quota.md` models 11.55/12.72 updates per natural LIKE group at 8/32. Even dropping transfers and balance leaves 10.12 at 32. Slots alone cost 3.93. D84 groups certain bytes. A guard and its conditional output can still need two waves. Step 0 also counts three atomic writes per timed success in `Link::land`. D93 accepts shared slots. Measure request through release (`holds.md` measured 91.66 ms held, 243.63 busy in 246.29).

| Step | Independent deliverable and rejection test |
|---|---|
| 0 | Yes. Rebaseline by site at equal widths. `stall`’s 12.765 and `holds`’s 8.53 are different runs. Reconcile totals to event counts. Recompute the 9.5→5.4→3.4→1.4 forecast per step as batching and migrations change. |
| 1 | Position and worker cannot feed `issue.rs`, which needs spans, classes and pins. Extract a gate-owned issue descriptor first. Keep direct refill and permits. Test §3 and the 5% bar, with inline replies and fewer drivers than homes. |
| 2 | Keep `Io` behind the descriptor until the gate stops issuing. Migrate binding first. Require zero repeated live wanted bytes. W−1 fails when three adjacent pieces A/B/A fit one read but two workers issue three without bridging gaps. Compare matched waves, gap bytes and joins. |
| 3 | Keep committed splits until §7 works. Port `Stepped` and scripts together. Test LIMIT 10 ≤1 read, cold top 100 ≤2 parts on specified fixtures and ≤10% extra peak/bytes vs paired k=1. Neither read bound follows from one first claim. |
| 4 | Needs head and terminal hooks before 5. Try pressure on the gate first, then wave and credit separately. Slots already exceed three updates in `quota`. At 1 GiB, W full pieces reserve 256 MiB. `quota` drew max(shortfall, 1 MiB). Reject >10% more wall, parked worker-ms or charged peak vs paired D77, or any stopped-peer stall. |
| 5 | Remove gate last. Require zero gate visits and paired LIKE 32 no slower than present (`holds` 239.5 joined vs 198.5 ms present). Six/eight writes need a new forecast. Race cancel with claim, publish, poll and landing. |
| 6 | Promotion is needed by 2 before deleting `Asked`. Only new D85 opportunities can wait. Force every legal cut after each turn on two groups at 32. Reject changed results/order, duplicate opens or lost failures, charges or waiters. |

**Parallel work.** Counts, gated trials, the pure wave joiner, planner views against serial, and cursor/cancel models can proceed together. Agree on the park and issue interfaces first, then build inboxes and shared binding in parallel. Integrate promotion before tails, bank before gate removal. Keep lines 177–180’s paired host and judge checks, and model the pairs together with two sleepers, two scans, cancellation and a stopped driver.
