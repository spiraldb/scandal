# Scale a scan by keeping runs on workers

The owner's new requirement rules out a global lock. Keep D73's single owner and D77's priority order. Replace the gate
with worker queues and one wake protocol. Start after local binding on `ngates/sn-gate`. This is a design. All new costs
are predictions.

## What a shorter gate could buy

On SF30 lineitem LIKE use 2,200 µs CPU per closed group including ancestors ([3.225 s / 1,465](rounds/gate.md)). A
resource serving one group every s µs can feed at most 2,200/s cores. To feed 8, 32, 128 and 512 it has 275, 68.75, 17.19
and **4.30 µs** respectively. Hold time alone misses the handoff.

[Holds](rounds/holds.md) predicted over 70% inside the gate. Only 196 of 386 ms were inside, but requests through unlock
covered 383. The local-only directory bypass saved 105 ms against 110 predicted. At saturation those unions suggest 261 →
189 µs per group, or 8.4 → 11.6 cores. They include scheduling and instrumentation. The bypass assumes away crossing
cuts. Recheck both estimates on the safe implementation. [Idle](rounds/idle.md) found 7.56 reads outstanding with 128
slots on LIKE. Buying more slots cannot cure this. Full hits also needs a memory experiment.

One gate offers a simpler proof. It orders failed landings against last release, free slots against withdrawal, cuts
against borrowing and sleep against all three. It also finds adjacent reads cheaply. Sort privately, publish only
cursors, batch landings and drains, combine return with claim. Give [private.md](private.md) five visits for two waits
and an optimistic 1 µs inside plus 1 µs handoff each. This could win through 128 cores by avoiding distributed selection.
Capacity runs out at **221 cores** or at 49 with 8 µs handoffs. Feeding 512 requires less than 860 ns all in per visit.
Keep the short gate as a control only.

## Who owns the next row group

A worker is one of W logical execution contexts in the scan. A thread borrows it for a turn. Begin with one root. An
explorer cuts the next **run** at known legal boundaries, initially up to eight consecutive groups, fewer at the
projected-byte distance limit of [idle](rounds/idle.md). This is a locality target, never eight admissions. Leave unknown
structure as a suffix. Use Frontier::split on facts, rank children without I/O and publish both on Divide. Only an
unsealed region can split. No eager walk of a million children.

A free worker claims a run descriptor including the inherited plan prefix. It plans, prices, registers, resumes and
closes its regions. Neighbours share the local directory and sorted read cursors. A device worker takes spans and returns
replies. It never takes the plan. For example, A parks group 40, starts 41, then resumes 40 on the first usable reply. A
second wait costs another cursor publication and landing, zero ownership transfers.

| Queue at a worker | Producer → consumer | Operations per region and protection |
| --- | --- | --- |
| Supply | Explorers and returning splits → owner or idle thief, multiple writers | Deque for row order or small sorted vector for rank. One insertion and claim per run, one private peel per region. Short worker mutex for visible ends. |
| Reads to issue | One owner → any issuer including direct refill | Sorted vector of missing spans in the job, index only nonempty cursors. One publish per wait, one advance per issued piece or withdrawal. Worker mutex for claim and recheck. |
| Landed | Many device callbacks, makers and drops → current owner | Append one vector of changed park identities per destination per packet under its mutex. Swap out once. Bytes stay on extents. |
| Ready | Owner draining changes → owner or idle thief | One producer. Merge a sorted vector with landed positions by priority. Insert and remove once per enabled wait. Expose under the worker mutex before a long recipe. |
| Output | One closing owner per leaf → host pollers | Fill a result once at its row interval, consume once. Atomic publication and a consuming cursor suffice. No shared FIFO of payloads. |

Each worker lock covers only queue metadata. Sort, call the frontier, decode, submit, notify and destroy payloads
unlocked. Keep the consuming lease through local work to park, cut, close or the packet budget (~1 ms between calls, one
indivisible call can exceed it). Private recipes make **zero** shared scheduler writes. Charge actual crossing
dependencies separately.

Try own work, then unclaimed supply. Only an empty worker steals, within group, node, then machine. Take half a long run
at a legal edge or one whole region, including parked, never a recipe. Under donor and receiver locks in ID order
transfer the descriptors, cursor and bindings, invalidate the old park and subscribe anew. Shared results stay put. A
running lease cannot move. Expose the remaining jobs independently. A thief can take a parked run half even when every
ready queue is empty. Leave unchanged blocked work in place. Take it on owner departure or to free an overloaded
neighbour.

## Decisions that cross workers

Use groups of up to 16 workers on the same NUMA node. Each worker publishes its first fresh, actionable, unsent and still
open position, including a leased head in the last. Use (rank, first root row), row alone when ordered. A group maintains
the minima in a small immutable array of those worker summaries, replaced by compare-and-swap (CAS) on change. Increment
a non-wrapping revision on each changed minimum. Fold worker counts into the group summary at publication. Use
epoch-protected loads of G group headers. No shared reference increments.

**Exact selection.** Propose the least head. Lock the chosen worker, check its identity and cursor and collect all
relevant group minima twice in the same order (sequentially consistent loads). Require unchanged revisions, including the
winner's, and still least. All observations then hold together between passes. Retry on conflict. Keep the winner locked
through removal and publication. Anyone else choosing it must revalidate. Insert the destination index before removing a
stolen entry, with the same ID and both workers locked. A transient duplicate cannot win twice. A cut replaces its parent
in one update. Staleness costs retries, zero inversions. Try another role on contention.

Grant fresh and ready turns in priority order within each class. Execute the winning logical worker in place or steal
surplus from a busy owner when idle. Rank once at creation, only for ranked scans. Republish both children.

For reads take a prefix up to the next competing position, required first within a position. Lock affected workers then
extent stripes, in ID order within each class. Check demand, source, cursor, class and credit. Collect the head and read
minima as above. Between passes load versioned bank state then check live and the advice generation. Only commit by CAS
from that bank version, else refund and retry. The choice takes effect between passes. Locks preserve demand and the CAS
proves capacity then. New priorities can encounter S earlier committed reads for S slots. Refill uses the same O(G) check
plus the chosen spans. Churn can starve selection.

**Head and delivery.** Keep the root interval as a tree of actual cuts. Leaves stay addressable through steals and
leases. Publish Closed(end, optional result, charge) once. The least open position across groups alone can deliberately
borrow, including its transitive inputs. Validate it as above in the same decision as the draw. At zero credit go
straight to this chain, even when every later result is pinned. Post on head change, last refund and drain. A lone
ordered decoder still waits for the head.

Poll consecutive closed leaves from the ordered prefix. Skip None, deliver Some(empty). Ranked closes publish to their
worker's queue with an atomic sequence number. Merge by sequence, never pass a hole. Host pollers CAS one snapshot of
cursor, batch sequence and end, stopping at the first error. Every close posts progress even without output. Workers
never wait for order. Collapse finished subtrees. Splice out consumed prefixes, passing any remaining holds to the live
suffix. Root closed and output drained gives Done.

Cancel, panic or lost lease installs the first terminal failure immediately. Invalidate publications, visit each worker
separately before returning to fence racing commits and release retained state. An issuer checks live between passes
under its worker lock. A winning issue owes a Read even on unwind. Later results are discarded. A failed emit or
Ask::Fail occupies its place until taken. Preserve the host's sticky failure including cancellation after final handoff.
End posts to all. Zero output past a terminal decision. At most S committed reads remain to settle. An empty root starts
done.

**LIMIT.** Keep the frontier's exact remaining count. Only a covered prefix reserves before exposing its suffix, with no
speculative division across it. Zero later regions admitted on a stale count. A final indivisible span may exceed the
useful rows. D66 applies to every Emit. The host enforces its final limit. The core never slices a close.

**Top 100.** Use the host's monotone 100th key, including its tie and null rules, as generation-tagged advice. Rejudge
retained facts and declined offers at each change. The host checks again. Use one atomic window count for sensitive
scans. Admit at most W regions including queued candidates through handoff. A cut inherits one place and needs a new one
to admit the second child. Never wait for advice. With at most F reads and B physical bytes per region including More and
gaps, one tightening can strand WF reads or WB bytes plus up to S older orphan flights. Two reads each at 32 workers
gives 64 reads within the window. Recheck before new decisions and discard withdrawn wants. The seam cannot revoke
arbitrary live asks. They may finish. F and B are conditional workload bounds. There is no finite total for arbitrary
More chains, delayed feedback or repeated changes.

**Device.** A versioned atomic bank snapshot holds occupied count and immutable FIFO of distinct weak refused scans.
Register on full by CAS against that observation, else retry. Return by CAS, then pop and ask routes directly in FIFO
order until full or exhausted, skipping dead, blocked and withdrawn heads. Neither a wake nor a refusal owns capacity.
The issue CAS takes slots and appends a wave to a separate submission FIFO in the same snapshot. No free slot is
reserved. Only a consuming Read holds one, released once on success, short reply, error or drop even after end. One
submitter drains outside locks, including synchronous refills and rejection. Relinquish by CAS only on empty. Independent
host retrieval loops take over after submission.

**Memory.** Separate atomic byte balance. Reserve by checked CAS before commitment, refund failed attempts. Draw one
grant per step, split locally, settle debt before another recipe or publication. Return spare on every exit. Aggregate
private drops. Keep one debit through aliases, queued output and last backing. A parked job holds no spare. Zero
accounting slack after settlement. Above budget stop new nonhead grants, first drain releasable output, then advance the
head. In one excursion excess ≤ outstanding head debt + W × largest unestimated excess before reconciliation, including
resident hits. Neither term has a finite byte cap. [Full hits](rounds/idle.md) spent 70% of sampled time above 1 GiB.

**Bytes.** Index disjoint extents by revisioned Source and offset, striped by physical address range even within a file.
Split index entries at stripe and demand edges without forcing physical cuts. Pin unions in batches. Under the stripes
collapse overlaps, record earliest user and upgrade evidence to required on any required use. Keep separate classes.
Price the joined read at its earliest user. Join locally and probe one neighbour's boundary spans under both workers'
validation. Preserve the head run. Fund wanted bytes before gaps. Bridge only free gaps under slot pressure, below
round-trip bytes and within the slot share. Charge padding and skip it on landing even after later splits. Joined failure
reaches all wanted pieces. Zero duplicate live wants.

For W contiguous runs with at most C joinable streams per boundary, missing every boundary costs ≤(W−1)C extra requests
per simultaneous wave, zero extra wanted bytes. For arbitrary layouts count broken physical adjacencies instead. Each
added gap costs ≤ the sum of its neighbours' lengths, hence padding ≤ twice wanted bytes per wave. Count actual gaps
against the control.

Replace Io::binding masks with a group sequence incremented on lease entry and a published minimum active sequence. Keep
flights through landing. At last unpin stamp successful backings with each group's sequence, at landing if already
unpinned. Reap once every minimum passes its stamp (empty means infinity). Enqueue then recheck to catch a racing last
exit. Failed bytes die at last holder. While pinned, drain existing leases then admit one at a time, keeping issue live.
Required failures propagate, optional failures give absence.

**Values.** Keep D80 and [private binding](private.md). Local only with exclusive reach including transitive users.
Before splitting a run export crossing keys to hash stripes by (Work, domain rows, original selection), including
expression generation for Eval. An escaping alias interns there on first ask even across nonadjacent runs. Check matching
declared reach and explicit aliases. Reject conflicting selection or an unasked input. Both sides inherit one binding
point even if unasked. Preserve recipe home, source listing, pins and already bound input handles through scope number
reuse. Widen execution reach down unmade inputs before exposure. A slot mutex grants one maker, which runs unlocked. On
More pin bytes before reopening to waiters. Release inputs on final publication. No duplicate recipe per step, no
cut-induced read.

Scopes and unmade users hold the slot. For the third hold attach a reference to each maximal open subtree inside declared
reach. Descend only partial overlaps. Under the node lock either observe closed, follow children or install the hold. A
split passes partial holds to intersecting children before exposure. Last child closes its parent. Drop holds on closure
independently of delivery. Weak lookup survives to last user.

## One wake primitive

A mailbox holds state and listeners under one short mutex. **Listen** observes state or links a one-shot ticket. **Post**
updates state and claims tickets under that mutex, then signals unlocked. CAS each ticket from armed to fired, skipping
stale or already claimed listeners. Notify all dependent parks, one sleeper per newly usable packet, all at end. Unlink
on return. No global mailbox.

Install a fresh park ID before listening on each unmet slot or extent under its lock. Give each its own ticket. Post the
ID to the worker inbox. Ignore old IDs. Under the worker lock recheck edges and resubscribe to unfinished pieces. On
first actionable change invalidate the cursor and publish the landed position. A partial landing can refill directly. A
pending range cannot hide a later failure.

Before Idle link one ticket across group mailboxes, then recheck all eligibility, including end. Post steals, releases,
every output change and all other enabling transitions. For shared counters publish group interest before rechecking, and
after changing a counter post to interested groups (sequential consistency).

**Proof.** On each source the mutex orders registration and publication. A prior post is observed or already consumed. A
later one finds the listener, an existing fire or another driver taking that packet. The host retains the fire even
before sleep. Rechecking across sources covers a move during registration since the destination either shows work or
fires. A signal conveys no ownership. A moved region sees a completed edge on relistening or receives the next post. Old
tickets cannot consume the new park's fire.

Loom model of two sources and one sleeper. Thread parking models only the host. An uncovered wait deadlocks Loom. Moving
registration below the check must fail.

```rust
use loom::{sync::{Arc, Mutex, atomic::{AtomicBool, Ordering::SeqCst}}, thread};
#[test]
fn post_vs_idle() {
    loom::model(|| {
        let fired = Arc::new(AtomicBool::new(false));
        let host = thread::current();
        let boxes = [0, 1].map(|_| Arc::new(Mutex::new((false, false))));
        let writers = boxes.clone().map(|b| {
            let (f, h) = (fired.clone(), host.clone());
            thread::spawn(move || {
                let mut q = b.lock().unwrap();
                q.0 = true;
                let signal = q.1 && !f.swap(true, SeqCst);
                drop(q);
                if signal { h.unpark() }
            })
        });
        for b in &boxes { b.lock().unwrap().1 = true }
        if !boxes.iter().any(|b| b.lock().unwrap().0) {
            while !fired.load(SeqCst) { thread::park() }
        }
        assert!(boxes.iter().any(|b| b.lock().unwrap().0));
        for w in writers { w.join().unwrap() }
    });
}
```

## Steady roles and borrowed threads

Follow AnyBlob §4's short jobs, measured processing and retrieval rates and independent host event loops. Take DuckDB's
local planning, private sink scratch and batch index. Only advance the unclaimed frontier far enough to supply runs. A
CPU owner does its own dependent planning. An I/O worker issues several owners' reads. At packet boundaries measure stock
× drain interval per group for fresh work, reads, CPU and host output. D61 low covers a worker wave plus mean flight for
reads, high adds 500 measured move costs. Stay to high or blocked, then fill the largest eligible low deficit. Allow the
last driver to switch. Stop on ready service covering refill, predicted decode weight including queued and flying work
exhausting credit, or host backpressure. Flights are never ready. A wave of deliverable output stops fresh admission.
Never block a missing head on later results.

Refresh all groups' counts before each start and publish it before work. At a change of marks at most W already decided
starts race (WF reads, WB bytes). Long-run prediction error is unbounded. Fetch ahead only when nearly dry after checking
exactly that no required or evidence read waits. Withdraw on close. Decode only on lattice coverage. Expect zero steals
in balance after initial distribution, one supply claim per eight regions, O(W) last short runs. Measure role switches
and physical thread changes too.

Replace scan/owner.rs seats and DuckDB masks with scan-owned workers, borrowable by any poll or callback. A host returns
the lease before Pending or yield, keeps at most scratch and affinity. Post availability on release. A retained ticket
schedules the **scan** until acknowledged by a driving call. Wake all registered partition listeners if any one can
vanish. No permit reserves work. Host supplies clocks, devices, runtime and rescheduling, core has explicit states only.
With no driver nothing can run. Last consumer cancels. Issued reads retain their refund route. A surviving DataFusion
partition or DuckDB thread can drive any worker, including one parked before it arrived.

## Where scaling stops

Allocate runs, scratch, counters, prices and landing storage on the local node. A group shares its index, mailbox and
rate samples. Fold ledger deltas per group, one contribution per close, rejecting stale generations. The machine shares
immutable plan roots, crossing keys and byte stripes, device/link, balance, output order, bound and end. Use host
topology hints with first touch on the intended node.

Model a long balanced LIKE scan with two waits, two single-read waves, no steals or crossing keys. Count successful
synchronization updates per region, excluding private stores, reference counts, lock internals and retries. Eleven group
publications are one split, three claims, two parks, two issues, two promotions and one close. Add two destination posts
and eight stripe edits (pin, issue, land and release per wave). Machine writes are ten balance updates (three grant pairs
and two physical pairs), four slot changes, four submitter changes (dequeue and release) and one output CAS. Ranked close
adds one. Batch where possible. Count extra refunds, refusals, ticket fires, crossing stripes and failed CAS separately.
No global counter per diagnostic event.

Budget 0.2 µs per machine or stripe update and 0.25 per group publication. Assume the two passes cost t = 0.5 + 0.025G µs
per winner including handoff. With independent pipelines take the maximum of 2 µs on the balance, 2.75/G on the busiest
group, 1.6 on a hot stripe, 3t for claims, 2t for issue and 2 µs for serialized submission (1 µs per call). These are
service budgets to falsify. Measure retries, failed probes and coherence traffic too.

| Workers | Groups G | Group + stripe + machine writes | s µs | CPU ceiling |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 1 | 13 + 8 + 19 | 2.75 | 800 |
| 32 | 2 | 13 + 8 + 19 | 2.00 | 1,100 |
| 128 | 8 | 13 + 8 + 19 | 2.10 | 1,048 |
| 512 | 32 | 13 + 8 + 19 | 3.90 | 564 |

At 512 even 11% extra validation time breaks the budget. If issue and claims serialize on one worker, 5t = 6.5 µs feeds
only 338 cores. Also cap throughput by independent regions, host drain, bandwidth and slots/mean flight. 1,465 groups
cannot show steady state at 512. [Floor](rounds/floor.md) saw 4 µs per individual send and unpark. At that cost two sends
cap us at 275 cores.

## What to ship and when to stop

**Cheapest disproof first.** After safe local binding, count demand, ready positions, calls and CPU on LIKE. Measure
serialized submission alone. If it already takes ≥4.30 µs/group, fix batching first. Replay two passes over recorded
minimum changes at projected load. Stop if retries push 3t past budget or a long input exposes fewer than 32 independent
turns at 32. A trace under a gate can understate races.

At every step compare with Serial/Stepped and the independent scenarios judge (scan, reference, parallel 2/8/32, slow,
abandon, pollers and shared bank). Require unchanged ordered values, legal ranked outcomes, errors, work identity,
progress and balanced final credit. Preserve failing seeds. Pair join-counts and same-width CPU/elapsed controls on LIKE,
hits 1% and full, including reads, wanted and gap bytes, opens, peak draw and stalls. Stop for unexplained changes or >5%
regression. Require independent review before merging. Project the intermediate gate at ~12 µs per remaining visit
(189/16, different instruments). Replace that estimate with measured request-to-release unions.

| Independently releasable change | Predicted serial writes → µs → cores | Additional rejection test |
| --- | --- | --- |
| Mailboxes, borrowable workers and lease generations, old queues | 16 gate visits → 192 → 11 | Loom above and real park, cancel, drop and stale ID races. A lost wake, busy pause or stranded survivor at 65 workers rejects it. |
| Run ownership and local parking, gate still orders | 10 → 120 → 18 | Reverse 105 replies, delay head, retire every original caller. Run Loom on transfer during landing. Reject >0.05 steals per region in balanced steady state. |
| Cut tree, shared slots and direct output | 7 → 84 → 26 | Race More against last close and scope reuse. Reject duplicate makers, retained dead keys or passing an error. |
| Stripe bytes, split bank and use group minima for issue | 3 → 36 → 61 | Run join, credit, ownreview and refill Loom. Reject any duplicate live read, slot reservation or unrelated region visit on refill. |
| Replace last claims with group minima | table above | Rank inversions, excess debt or exceeding the serial budget at target width stop rollout. |

From the [29 concepts](core-owner.md#29-execution-concepts) remove gate, add run, group, published minimum, mailbox, wake
ticket and cut tree → 34. Delete Live.open, global issue walk, dispatch, Exchange, owner/idle/notified/selected masks and
host wake scans. Retain private.md's lease, local binding, borrowed context, slot publication, snapshot prices, step
credit and adaptive marks. All owner rules for declarative formats, keyed work, evidence and pushdown stand. Design only.
The Loom model and benchmarks have not been run for this proposal.
