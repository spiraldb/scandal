# Review of scale.md (a7187a89) and shape.md (1fc642e8)

Read with owner.md, D73 to D85, private.md and holds.md. Nothing was built or measured for this review.
The machine has 32 logical processors on 2 nodes.

**Verdict: build both, changed.** scale.md keeps an exact order that nothing needs and pays for it with
its most delicate protocols. shape.md is sound for a region that is private to one worker, starts
after D83 and D84 have landed, and loses its seventh step.

## 1. The exact order is not needed

Each thing that must be exact has a cheaper owner than D77's one order.

| What must be exact | Why | What holds it |
|---|---|---|
| Delivery of an ordered scan | no result passes a hole or an error | the pollers' cursor over closed leaves |
| Who may borrow at zero credit | one region must always be able to finish | ordered: the leaf at the cursor. Unordered: one token, moved at a close |
| One maker for a key, one flight for an extent | reuse, and the judge's work identity | the insert into a striped map |
| Memory, slots, the end | accounting and one terminal decision | counters, one compare-and-swap |
| LIMIT's count | delivered rows | the host; the core's count only bounds waste |

Being the head is stable: the cursor only advances, and a region's first row never changes, so a region
that reads `cursor == my start` stays the head until it closes. It needs no revalidation "in the same
decision as the draw". The one duty is a post to the new head's worker when the cursor moves.

Top N's bound is advice that the host rechecks: a stale read costs work, never a row. LIMIT likewise.

**The simplest engine in which only those are exact.**

1. *Supply is a cursor.* A file's natural units are known from its footer. Keep them in priority order
   (row order, or rank order computed once) with one atomic index. A claim is `fetch_add(k)`: a region of
   k consecutive units. This is exact at the moment of the claim and costs one write for each region.
   scale.md's "explorer cuts the next run" is this without the queue.
2. *Own region first.* The owner peels the near unit, plans it, parks it at home and goes on. A landing
   posts to the home worker's inbox. A parked region never moves.
3. *Then steal.* An idle thread drives a worker nobody drives, or takes a ready region or an unstarted
   remainder from a busy one: both are plain values with no subscription pointing at them.
4. *Then ask for a split.* Idle threads raise one counter. An owner that sees it between recipes splits
   what it holds at an end the plan states and pushes a part it has not started to its own queue (D83's
   "when workers would run dry"). A thief never cuts a region that somebody runs.
5. *Marks from counters.* Stock and drain for each queue are per-worker counters, summed when a worker
   chooses a role. A stale sum starts at most one wrong turn for each worker.
6. *Reads.* A worker issues its own regions' reads against an atomic count of slots. On a full bank it
   joins D78's list; the head goes to the front of it.

What crosses workers: the claim, the steal, the inbox post with its wake, the publication of a shared
slot or extent, the output cursor, and six counters (balance, slots, limit, advice generation, hungry,
end). Six protocols, of which the claim and the counters are single atomics.

What goes from scale.md: group minima with revisions, the two passes, locking a chosen worker and
revalidating, epochs, the transfer of a parked region under two worker locks, issuing under worker locks
plus stripes in ID order, the bank snapshot with two queues in one word. Of its 34 concepts, group,
published minimum and run go: 31.

**What it costs.**

- *Requests.* Reads that are adjacent across two workers' regions are not joined. scale.md's own bound
  holds: at most (W-1)C more requests for each wave and no more wanted bytes. In Parquet a row group's
  columns lie together, so the joins are inside a region. In Vortex a column's chunks lie together across
  units, so k decides it: reads for a column are about units/k. With D84 the owner asks for a covered
  column of its whole region in one turn.
- *Memory of an ordered scan.* Claims are in order, so what is claimed is always a prefix of the order,
  as with the exact order. The difference is inside the prefix: a worker runs the later units of its own
  region before another worker's earlier ones, so up to k-1 units for each worker finish ahead of their
  turn and wait for the head. The balance holds this, since it stops grants away from the head. k is the
  price; it should follow the memory share of a worker, as D83 says.
- *Rank.* A worker finishes its claim before the cursor's next best, so the bound tightens at most
  W x k units late: the order of the WF reads and WB bytes that scale.md accepts at every change.
- *LIMIT.* At most W claims beyond the one that satisfies it, unless a claim waits while the open regions
  may cover the count: a rule local to the claim.

One case needs a test before anything is built: an ordered scan of two row groups on 32 workers. All
work is then splits inside two regions. Whether the owner gives away the far half or the piece next to
its own decides how much output waits for the head.

## 2. Where the lost wake and the double owner come back

| In scale.md | The family | Instead |
|---|---|---|
| "Insert the destination index before removing a stolen entry ... a transient duplicate cannot win twice" | two owners, told apart by validation | an entry is in one queue; a steal moves it |
| Stealing a parked region: "invalidate the old park and subscribe anew" | a landing between the two is lost or doubled | parked regions stay; their home inbox receives the post, and ready regions move |
| Exact selection: lock, read minima twice, retry | a stale minimum hides a worker: nobody chooses it, which is a lost wake; "churn can starve selection" | no selection across workers |
| "Before Idle link one ticket across group mailboxes, then recheck all eligibility" and "post ... all other enabling transitions" | an open list: each new transition must remember to post | work becomes runnable only by a push into a queue or an inbox, and the push wakes. No other call makes work, so none can forget |
| "For shared counters publish group interest before rechecking" | two stores and two loads that must be sequentially consistent on both sides | the only counter a sleeper depends on is `hungry`, on the same path as the push |
| Head borrow validated with the minima | a second head for a moment | the cursor, section 1 |
| The third hold on "each maximal open subtree inside declared reach", passed down at splits | a leak or an early drop when a split and a close cross | a count for each shared value of the units inside its reach that are not yet closed; a unit closes when its last piece does. Known when the value is made, decremented at a close, no tree to walk |
| Bank: one compare-and-swap over count, refused scans and a submission queue | D78 needs "a return cannot pass a refusal"; this stays a validated protocol | keep D78 as it is, with the count atomic and the list under its own short lock on the full path only. Do not hand slots over as values: D78 exists because handed permits were stranded |

The mailbox with one-shot tickets is fine as the one primitive, and with one kind of source its Loom
model is the size of the code.

Moving a value works where the receiver is known: a landing, a split, a head change, a borrow token.
Validation remains where it is not: a free slot, free credit, a key that a later sibling may ask for.

## 3. Splitting as stealing

Yes, it must go down inside a region, and then the three sizes are one.

- A **region** is a row interval with one owner. It is born as a claim of k units.
- A *run* is a region whose owner has not yet peeled it. It needs no name: the remainder is a region.
- A *packet* is not a size. It is the time (about 1 ms) after which an owner looks at `hungry`, its inbox
  and the end.

A region is in one of five states, and only two of them move:

| State | Who may take it |
|---|---|
| unstarted remainder | any thief: the far part first, at a unit end |
| running | nobody. Its owner splits it on `hungry` |
| parked | nobody |
| ready | any thief, whole |
| closed | the cursor |

A split after leaves are open (D85) is the owner's act between two recipes. Both parts keep the opened
array by reference. A slot that is asked but not made and spans the cut becomes shared at that moment,
with its original key, before the far part is exposed: this is 15a63232's form, where a slot is made
together with its inputs and owns itself. The cut tree is then only what the output needs: a unit's leaf
may have pieces, in order. It no longer carries holds or priorities.

## 4. shape.md

**It holds together with regions that move, on one condition.** A Program is immutable and shared. The
dense array of activated slots is the region's own and travels with it as a value. That is safe exactly
when a region moves only while unstarted or ready, as in section 3. With scale.md's steal of a parked
region, every "subscribe by concrete Id" in the dense array would have to be re-pointed: the two designs
conflict there as written.

**After a split.** Both parts need the array. Made slots are shared by reference. A committed decode that
spans the cut stays one piece of work with its original key (shape.md says so). Relative slots must be
addressed by occurrence minus a base, so that a part holding pages k..n can use the same Program. The
design implies this but should say it, with the test "split at every page end, after every turn".

**Three things to settle between the two documents.**

- One index for crossing keys. shape.md "shards the index by file and path"; scale.md "exports crossing
  keys to hash stripes". It must be one structure with one rule for who inserts.
- shape.md still says "only the gate can bet on scoped bytes". Without a gate the bet needs "no required
  or evidence read waits", which scale.md wants exact. A counter is enough: a wrong bet is bounded by the
  allowance.
- The Program cache: "charge storage, evict idle programs", "A/B/A compiles twice". The kinds of row group
  in one scan are few. Keep Programs for the life of the bound scan and drop eviction and its charge.

**55 concepts is not honest.** Goal and Candidate are renamed (bound ordinal, a step's input edges), not
removed: D74's question is still asked at each step. Added and not counted: typed step, reverse edge,
fragment per path, shape tags in a format's declaration, the four states of an activated slot, the
window over an equal-shape prefix, the cache. I count about 60. That is acceptable if the instructions
fall as predicted, but the document should say 60 and that the format's declaration gains tags (owner
line 3: "Format APIs should be very simple").

**The seven steps.**

- Step 7 (windows) goes. It saves 3 of 408 thousand instructions and adds a concept. With D83 a region
  born as several units already gets the zone table's verdict for all of them, and "close 24 rejected
  groups together" is a cut by proof.
- D84 comes before everything: it changes the 14 turns that the whole table was measured on. Remeasure
  step 0 on its result, or the budgets are for an engine that no longer exists.
- Step 5 (facts, 93 thousand on LIKE, `Rows::split_at` and `ZoneTable::compare`) does not depend on the
  Program. Do it second, after step 1.
- Steps 2 and 3 are one change: a Program cannot be shared while declarations are built for each region.
- Step 6 (combined turns) meets scale's turn structure and private.md's local steps. Do it last, on the
  engine that scale leaves.

## 5. Order of building, and what can disprove each first

The denominator changes first. Both documents budget for each row group: 2,200 us of work and 4.30 us
for a shared resource at 512. With D83 a claim, a park and a close are for each region of k units, so
every figure for a shared write is divided by k. Land D83 and D84, then recompute both tables.

| Step | What | Its first disproof, on 32 processors |
|---|---|---|
| A | D84 and D83 (in progress) | reads and regions for each query against today's counts |
| B | *Policy only, on today's gate:* claim k units from a cursor, own region first, no walk of the order | peak memory, reads, gap bytes and time to first row on ordered LIKE, hits 1% and full, at 8 and 32, k of 1, 4, 8, against the exact order. If inexact order costs more than a few percent of bytes or memory, section 1 is wrong and scale.md's selection is needed. This costs days and no new concurrency |
| C | shape steps 1 and 5 | Callgrind on the four cases: 408 to 353 predicted for step 1. Under half of that means the attribution is off |
| D | shape's two bets in isolation: 520 instructions for a slot binding, 1,830 for a choice | a prototype outside the core. A miss by two stops steps 2 to 4 |
| E | Parked and ready sets on workers, inbox posts, wake by push; the gate still claims and issues | Loom on post against idle and on steal against landing; judge at 2, 8, 32; shared writes for each region counted |
| F | Split by the owner on `hungry`, after open | the two-row-group file at 32 workers: rows, order, one open for each leaf |
| G | Slots and balance as counters, the output cursor, then remove the gate | judge with shared bank; gate entries for each region reach zero |
| H | shape 2+3, 4, 6 | replay against af8668c0 as shape.md says |

B before E is the point: it tests the inexact order with no new protocol, and decides how much of
scale.md is needed at all.

**512 workers.** We cannot run it, so design now only for what can be counted at any width:

- zero shared writes for a private recipe and a private turn;
- a constant number of shared writes for each region, each on a worker's own line or a stripe;
- no walk over all workers on a path that is taken for each region (a steal may walk; it is rare).

Counts of writes do not depend on the machine; their times do, and the budgets in "Where scaling stops"
cannot be tested here. Let these wait for a larger machine: groups of 16 by node, epochs, per-node
allocation, and any structure whose only reason is G > 2.

## Smaller points

- "A thief can take a parked run half even when every ready queue is empty": if the owner waits for a
  read, its remainder is unstarted and can be stolen; nothing parked needs to move.
- holds.md found the handoff, not the hold, to be the cost (383 of 386 ms from request to release, 196
  inside). Report request-to-release at every step, as scale.md asks.
