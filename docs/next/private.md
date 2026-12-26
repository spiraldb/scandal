# Keep a region's work on its worker

On LIKE at 32 workers I count **13.60 scan gate entries, 75.27 bank locks and 16.02 ledger locks**
per region. Keep D73's single order. Let one worker run all private work between ownership changes.
Aim for 2–4 gate entries for a one-round region. Both measured queries usually wait twice.

## Parquet at 855658f7

One region here means one closed row group. Reads, bytes and recipes below are scan totals.
Divide CPU and site counts including ancestors by 1,465 on SF30 lineitem LIKE and 900 on hits 1%.
Hits covers 100 ClickBench files. These are means across groups, including work spent on cuts.
Warm plans, ordered output, two local readers plus idle helpers, 128 slots, 1 GiB.
All eight `lattice` example `join-counts` comparisons passed ordered value equality.
LIKE returned 51,428,430 rows with 2,930 codec calls, hits 1,005,457 with 1,800.

| Workers | LIKE reads | Bytes | Recipes | Planner µs | Hits reads | Bytes | Recipes | Planner µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|1|3030|101234175|33876|195|1800|879092239|7236|95|
|2|3062|101234175|33876|198|1800|879092239|7236|98|
|8|3060|101233811|33870|257|1800|879092239|7236|126|
|32|3070|101236371|33912|332|1800|879092239|7245|177|

Ohm 1.100.0-18, defaults disabled, release, LTO off, 16 units, `join-counts` feature.
Counts first, then median of three `JOIN_WARM=1` `join-profile` pairs in one
`quiet.sh` session (108 s cap, node 1, raised glibc thresholds, no idle observer).
Planner is column 16, summed worker thread CPU in the joined planner, per group. Trial work varies.
Nearly fixed work costs more CPU. The counts alone cannot attribute that increase to sharing.

The [idle trace](rounds/idle.md) measured worker time entering **both** mutexes.
`engine::lock` wraps gate and bank, and `timeline::snapshot` adds a bank visit.
Its 7.56 worker seconds include descheduling. They cannot be booked as gate CPU.

## What writes where

One separate untimed `join-counts` per cell with atomic LLVM source coverage on
scandal-next-core, scandal-next and scandal-next-vortex (`-Cinstrument-coverage`,
`-Cllvm-args=-instrprof-atomic-counter-update-all`, per-package profile flags).
Count the taken arm, including idle attempts, reader and host. In every column the
sites sum exactly before rounding to `Gate::enter` and `engine::lock − Gate::enter`.
Use only the `Ledger<Goal>` instantiations. LLVM 18 read Ohm's v11 raw counters
via text conversion. Local data and extraction are in `/mnt/nvme/sn/bench/private-gate`.
Instrumentation changes scheduling. Counts locate calls, CPU comes from the first build.

| Acquisitions / region | LIKE 1 | 2 | 8 | 32 | Hits 1 | 2 | 8 | 32 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
|**Gate**|18.39|16.69|14.33|13.60|17.62|15.37|13.13|14.39|
|schedule work incl. issue, idle, end|5.31|4.37|3.66|3.59|5.78|4.09|3.44|4.97|
|drive attach, shared or immediate pin|4.07|4.09|4.08|4.09|3.04|3.04|3.04|3.04|
|lease cut|1|1|1|1|1|1|1|1|
|lease commit, park or close|3.08|3.07|3.06|3.05|3|3|3|3|
|prices capture|.10|.12|.22|.23|.04|.04|.04|.06|
|route land|2.08|1.52|.76|.44|2|1.66|.85|1.08|
|route ask on refill|0|0|0|0|.12|.24|.24|.22|
|host take incl. pending|2.76|2.53|1.54|1.20|2.64|2.30|1.52|1.02|
|**Bank**|59.32|66.79|73.62|75.27|29.09|43.35|49.47|55.65|
|charge value|23.12|23.12|23.12|23.14|8.04|8.04|8.04|8.04|
|last charge drop incl. grouped bytes|24.12|24.00|23.46|23.26|9.04|8.86|8.49|8.20|
|turns output credit|.85|4.42|11.03|12.16|.94|5.33|9.87|15.33|
|room future weight|2|3.54|3.61|3.93|1.46|6.02|7.09|5.56|
|room unsent and refill|1.03|2.51|3.15|3.78|1.16|4.39|6.58|6.10|
|exit offer|0|4.34|7|7.68|.19|4.74|6.57|9.01|
|issue wave|2.04|1.12|.47|.23|2.15|1.52|.70|.68|
|land release slots|2.08|1.52|.76|.44|2|1.66|.85|1.08|
|submit take device|2.04|1.12|.47|.23|2|1.27|.51|.46|
|submit drain or restore|2.04|1.12|.46|.23|2|1.27|.51|.45|
|refill pop|0|0|0|0|.12|.24|.24|.23|
|prices worker_bytes|0|0|.09|.21|0|0|.02|.53|
|**Ledger**|15|15.05|15.37|16.02|7.85|7.87|8.01|10.36|
|quote|9.88|9.92|10.16|10.69|5.77|5.79|5.92|8.26|
|filter|2.06|2.07|2.15|2.27|.04|.04|.04|.06|
|filtered|2|2|2|2|2|2|2|2|
|observed|1.06|1.06|1.06|1.07|.04|.04|.04|.04|

Gate totals include one cancel on scan drop per scan. Zero visits via single-block pin,
peer claim/publish, More, next_job, expose, image, ended and queues. No packet-full,
resident, observer or ledger recipe lock. Issue and exit already hold the gate.
LIKE 32 took 19,926 gate and 110,269 bank locks. Removing value trips alone leaves
27.55 bank probes inside scheduling per group. The [atomic balance trial](rounds/idle.md)
left the other traffic in place. Its sub-5% result rules out assuming proportional speedup.

### Other writes per group, LIKE 32 / hits 8

These are source operations per group. Each Arc clone entails an increment and eventual decrement.
The counts identify sharing candidates. They cannot tell which increments transfer a cache line,
or enumerate implicit copies inside derives, dependencies or the allocator.

| Site | LIKE 32 / hits 8, each unless specified |
|---|---|
| Gate dispatch | Idle/notified updates 3.59/3.44. Owner, service and recipe accounting per lease 3.05/3. Watch, unwatch, transfer and ready moves per park 2.05/2. Migrations 1.95/1.73, move cost .65/.54. |
| Order | One split, close and prefix advance each. Split copies 4/2.05 public blocks, inherits the file map twice. No LIMIT debit. |
| Wakes | Pressure stores 9.06/9.52, selected ORs .18/.06, host stores 2.27/2.35, one terminal broadcast per scan. Host swaps **each** wake word 5.23/5.82, sets and clears helper availability .29/.15. |
| Issue | Ticket, bank and Gate Arc per read 2.08/2. Flight counts per wanted piece 4.08/2. Refusal route clone and downgrade 0/2.78, upgrade 0/.24. |
| Land | Route clone, host scan lock and clone, landing wake add and drain sample per packet .44/.85. Link increment and sample store per read. |
| Bank | Bank clone and diagnostic peak max per successful read or nonzero value 25.22/10.04 total. Close clones Value and charge once. Phase, turn and lock counters are thread-local. |
| Pins | Missing spans 4.08/2. Joined backing clones at settle 2/0 and resolve 3.99/0. Whole buffer clones on resolve and use .09/2. |
| Attach | 15.14/5.04 directory inserts, each copies selection into key and slot, installs one handle and sets one result. **Zero peer maker claims.** Per-ask selection copies including private 23.14/8.04. |
| Frontier | 12.18/10.08 planner turns. A live cut clones Slots, path, sources, tables, generations and expression IDs once each. |

A final untimed pass isolated joined code by omitting the reference arm in a temporary benchmark
copy and adding Parquet and Tokio coverage. Same row totals. Many page references stay local.

| Site | LIKE 32 / hits 8 |
|---|---|
| Session | 21.28/16.23 clones across advance 7.09/6.04, Program construction 8.08/6.15, decode 2/2, pack and residual 1/1 each, entry setup and evaluation 1/0 each and facts. One source slice clone per Program. |
| Query | Pack copies names at layout and emit. LIKE clones cached dictionary program twice, ID map once, fills split cache once per scan. Hits clones fixed test once. |
| Proofs | Condition lock and Arc 1.04/.04. Dictionary masks 1.06/0 and run decisions .04/.04 follow the value. |
| Planner | Candidate copies with dependencies 11.97/5.90. Copy-on-write probes on Slots 60.80/42.51, path 13.13/9.26, sources 14.16/4.26, fields 2.06/.04, cells 8.09/2.26, shared 0/1.72, retained 0/.11. Many are unique. |
| File | File clones for fields and zones 2/2. Footer for evidence 1/1, chunks 2/2, dictionary copies 2/0. Schema 1/1. Chunk handles at open 2/2 and decoder 6/6. |
| Plan | Clones in advance 8.08/6.15, column visits 18.21/0, resident children 12/.11, opened descriptions 2/2, program pages 12.02/2. Ancestors and crossing nodes can be common. |
| Frame | Declaration increments 81.08/19.70 including three per new placement and .09/.26 late. Cell erasure clones 62.60/20.15 including setup, ready inputs 25.08/5.08, typed arguments 14.08/2.04, retained results 9.14/4.04. |
| Local device | Buffer shared per read. Receiver locked .38/1.14 plus .35/.12 helper attempts. |

## One lease between exchanges

Keep D73's gate for decisions that require a single order. Move the job itself.
The open interval stays in the order even while leased. Its body is in exactly one
place, a ranked queue **or** a non-cloneable lease. Drop of a live lease ends the scan.
Ownership lasts to a real wait, split, budget yield or close. Never pin work to a sleeping thread.

| Gate owns | Why | Outside the gate |
|---|---|---|
| Open intervals, fresh/ready/waiting positions, rank then first row | One least eligible head, including debt and unordered rank | Lease owns Facts, walks, scopes, selections, dependency edges and private results |
| Region read cursors, disjoint extents, flights and their users | An overlap, withdrawal and issue must agree on one physical read | Owners sort local spans, device transports, lease assembles slices |
| Key → handle and declared reach of escaping asks | A later sibling must find the same identity | Only the slot owns bound inputs, maker, waiters and result |
| Closed intervals, prefix, host queue, terminal result | A gap, error or cancellation cannot be overtaken | Host takes whole batches, payload destruction follows unlock |
| Queue sizes, drain samples, idle and notified masks | Commit eligibility and sleep together | Worker keeps role, scratch and counters, host keeps permits |

One exchange consumes the lease's changes, applies arrivals, settles credit, chooses the next
eligible turn and decides wakes once. Unlock before host calls, drops, sorting private work or
running the frontier. Take a successor only inside the same ~1 ms packet. Start with an empty exchange.

1. **Explorer** claims an interval. Peel a legal prefix privately only if it keeps the parent's
   priority. Otherwise publish both children for ranking first. Respect the byte limit on skipping
   ahead and publish Divide immediately for peers. Walk Enter, Slots, resident work and planner
   turns. Commit the split, prefix claim and first read demand together with the next claim.
   A cold root needs a claim before any reads are known.
2. **I/O** takes the earliest unsent demand in that order. The same issue operation
   serves an exchange with spare capacity, a dedicated issuer and a returning slot.
   Collapse overlaps, upgrade shared evidence to required, keep classes separate,
   fund wanted bytes before gaps and protect the head. Preserve the bounded join
   window, revision and wanted offsets through splits. Submit the owned wave outside.
3. **Landing** settles a packet per origin. Visit only subscribed positions and hand
   each newly runnable job one set of arrived pieces. Merge replies until claim, then retain
   them on their extents. Wake on the first actionable result or required error. Never wait
   for unrelated evidence to make a larger packet.
4. **Decode** takes the ready body, consumes arrivals, runs ready dependencies,
   reports Made once per outstanding ask and calls the same planner locally.
   Blocked work returns one set of unmet edges, even for More. Close publishes
   output, unpins and takes the next job. Resident work needs no I/O round.
5. **Host** supplies clocks, device and limits. Drain the deliverable prefix (closing order if
   ranked) in a packet, refund before admission and stop at its first error. Advance over an absent
   batch, preserve an explicitly empty batch. A later bound never slices one. End once, discard late
   publications and still settle every outstanding Read.

D61 applies at exchanges. Cover is stock × observed drain interval. Low covers a
worker wave plus mean flight for reads, high adds 500 measured move costs.
Stay until high or blocked, then fill the largest eligible low deficit. Prefer the
last issuer, let a lone worker switch. Stop exploring on enough ready service to
cover refill, output backpressure or unfunded queued work. Count likely decode
weight behind flights, never treat flights as ready. Keep room for the ordered head.

For N steady one-round groups, count N first publications, N closes including
successor claims and P completion packets. That's 2 + P/N gate entries per group,
plus separate issue waves, drains, packet starts and empty polls divided by N.
One reply per group and a combined issue gives three, four with single-item take.
Target **2–4 amortized**, with drains and issues batched. Another real wait costs
another publication and its share of landings. Split replies, immediate divisions,
external key discovery and a cold or stalled host can exceed this. Count them too.

## Local until another region can ask

Give the synchronous driver a mutable job, borrowed plan/query, prices, scratch and step credit.
It cannot call Scan, Bank, mutable ledger or gate. Hold immutable file, object listing, session,
compiled tests and proofs once per worker or ancestor. Programs store stable indices into owners
and borrow for a call. Anchor a new description once in its scope. Borrow the slot's made result.
Move vectors on descent and share only the immutable prefix on a cut. D75 scratch stays on the
worker. Fold counters at exchange. No per-recipe writes to the scan session or diagnostic words.

Start from D80 and sn-switch 15a63232. Sealed unique slots use indices. Cuttable work gets a
stable asked slot from birth, with recipe home, selected key and bound inputs. Intern locally
only with exclusive ownership of the full reach, including every transitive user, and no previous
export. Inherited handles win. For escaping keys, prepare in dependency order, intern at the gate
and bind only canonical handles before execution. Require equal reach and declared aliases
for duplicate keys. Fail on conflicting selections for one slot or an input never asked.

A cut consumes an unsealed lease at one legal root coordinate. Split facts, rows,
pending notices and selections there. Keep work coordinates and the original
selection of each inherited ask. Move one-sided scopes. Before exposing either
side, install the **same** crossing handles, with their transitive unmade inputs,
pins and source names, then replace the parent by both ranked intervals atomically.
An unasked crossing declaration shares its first binding point. An indexed
private slot cannot cross. A cut creates no ask, read, charge or second opening.

A shared ask has (1) holding scopes, (2) unmade users bound to it and (3) a strong
directory hold while an open interval intersects declared reach. Propagate wider user reach to
unmade inputs before exposing a dependent. Wide reach governs execution. Only declared reach
controls (3). Keep a weak lookup thereafter. Reap pins by identity at gate exit on last release.
Bind earlier inputs once with the nearest D79 listing. Any waiter can make the chain and request
its bytes after a scope disappears or its number is reused. Release inputs at final publication.
Credit lives in the value through its last alias.

Only shared slots lock. Protect Pending(inputs, bytes) → Running → result or failure. One
maker runs unlocked. On More it keeps the token until the exchange pins the new bytes, then
restores Pending and notifies waiters. Empty More fails. Required failure propagates immediately,
optional failure yields absence. Maker loss ends the scan. Never hold a slot lock with another lock.
The gate cannot change maker state. Lend successes to concurrent binders. Serialize new frontier
admission while failed bytes have holders. A joined failure affects all pieces.

## Synchronization at a boundary

**Prices.** Borrow a generation of rates, proof programs, memory share, link and ready cover.
Publish changed paid ranges by source at exchange. Subtract the union with resident and local
spans from proposed bytes once. At issue recheck demand, extents, bound generation and credit.
Prices confer no authority. On tightening, rejudge retained facts and discard stale feedback.
Each close contributes one keyed delta. Only one child inherits pre-cut work. One explorer
folds deltas outside the gate, publishing on return. Only makers report compute. Preserve D59
priors and trial counts. Keep the trial decision with its goal so lag cannot start a trial per turn.

**Memory.** Take bank under gate once per exchange for returns, draws and one availability sample.
Grant estimated incremental bytes only to a running step. Split this move-only grant locally into
exact debits in values. An alias shares its original debit. Return unused credit and private last
drops together on every exit, including More, failure and unwind. A parked job holds no spare grant.
Escaping backings refund on final release. Drop after unlock and route refunds to waiting scans,
retrying admission also on demand or head change. An opaque recipe can exceed its share. Record
that debt locally and yield to reconcile before running more. Only the head, including its inputs,
can deliberately borrow. The limit stays soft until recipes can promise peak bounds.

**Wakes.** Register and settle byte waits under the gate. For shared inputs give each park a fresh
identity. Under each slot lock observe completion or subscribe a weak reference to that park.
Publication detaches listeners, marks each changed and posts identities in a batch after unlock.
Under the gate, park only if unchanged, else recheck. An earlier post leaves the mark, a later one
finds the park. Consume it once. Old posts cannot address a new park at the same row. Recheck real
dependencies on resume. A notice conveys no result. Visit subscribers only.

D77 gate exit alone records idle after checking eligibility. Select sleepers for spare packets
and one eligible issuer, deducting notifications in transit. Clear a notification on worker reentry.
After unlock send only a nonempty mask to the host, including from Drop. Retain permits across
parking and drive selected workers. A permit owns nothing. Signal each output change, wake all at end.

**Device.** D78 keeps only weak FIFO routes. Check demand again and mint a consuming Read with
its physical bytes and slot in one commit. Register refusal under the bank lock so a return cannot
pass it. Completion, rejection or drop frees capacity even after end. Outside both locks ask in
refusal order until full or exhausted, skipping withdrawn or dead routes. The active submitter
drains concurrent and synchronous refills. No issuer permit owns a slot. Never hold two gates.

## Check against [owner.md](owner.md), in order

| Owner lines | Contract retained by this design |
|---|---|
| 1–3 keys, scopes, declaration | Bytes carry object, revision and range. Decode carries Work, domain rows and immutable selection, Eval also expression and generation. Formats declare keys, scopes, cuts and pure dependencies. Only the engine schedules and releases. |
| 4–6 supply, drain, steady roles | Apply the marks independently to exploration, I/O and CPU. Change roles only at exchanges. Count landed work and stop supply on host pressure. |
| 7 lattice | Intersect evidence from any node. Price joint offers and exact predicates together. Reorder by expected exact work saved per cost. Skip offers below 1. Sum benefit across users, credit bytes once on actual release. Keep an exact path. |
| 8–9 coverage and ahead | Enable a projection segment as soon as all its rows are decided and some pass. Only when reads run short with no required or evidence reads queued may the engine fetch likely output bytes early. Withdraw unsent on close. No early decode. |
| 10–12 plan nodes | Plan::Dict has codes and shared values. Deletes carries a boolean plan resolved before fallible work. Separate validity stays a plan. |
| 13–15 pushdown | Hosts give Emit expressions, aggregates and unnest. Always push aggregates down so exact zones can answer. Split filters and output through codes, values, offsets and elements with explicit domain maps. |
| 16–17 states and errors | Explicit transitions without core futures or syscalls. Consuming lease, maker, debit and Read prevent double completion. No API to rebind an input by number, reserve a free slot or issue from a stale list. |
| 18–19 surprises and common cases | Start on these Parquet scans. [Planstep](rounds/planstep.md) counted 1.364M instructions in nine hits groups with a zero clock. Extrapolating 40–50 µs misses even one worker here. Test sharing, allocation and clocks separately. |

## What disappears and how to test it

Keep the [29 execution concepts](core-owner.md#29-execution-concepts) as the vocabulary.
Count independent decisions on the private path. Four ways to hand off work (dispatch, next_job,
expose, commit) become one exchange. Two result stores become one slot. Delete the directory's
making bit and wait list. A step grant replaces per-value draws, a generation replaces live
price lookups. One new identity distinguishes successive parks at the same position. A row
number cannot reject a late post, and a lease is already gone by the time the post arrives.

Build on D80. The types above enforce single ownership. Reach, progress and accounting still need tests.

| Step | Acceptance test |
|---|---|
|1. Snapshot and fold|Zero ledger locks and gate captures in next. One merge contribution per close, none twice across cuts. Replay fixed prices and tighten mid-flight.|
|2. Borrow worker context and plan|Zero per-turn scan session and source Arc clones. Vary pages 1→105, count constant ancestor holds and unchanged opens.|
|3. Split credit|1 or 105 in-budget results need one draw per step. At exchange audit unused grants + live charges = bank draw, zero after last alias, including panic, late flight and cancel.|
|4. Local binding|Zero directory inserts on private chains. One publication per key across crossing cuts, scope reuse and a late sibling. Force More after losing the original scope.|
|5. Slot publication|Zero gate trips per private result, at most one enqueue per park. Loom two workers in both registration orders, stale posts, failure, cancellation and last drop.|
|6. Exchange|At most 4N steady entries for N one-round groups with one packet each and combined issue. Count extra polls and starts. Reorder both children in rank mode. Zero claims ahead of the eligible head.|
|7. Landing and drain|Reverse 105 replies. Check one enqueue per newly ready job, no uninvolved visits, one terminal transition. Race park against wake and panic against close.|
|8. Bank and issuer|Two scans, one slot. Stop one host, change head on refusal, withdraw evidence and reject synchronously. Zero unused reservations, duplicate flights or stranded peers. Run ownreview, credit, join and Loom refill races.|

Check rows, order, errors and work against Serial and generated parallel cases after each step.
Repeat the two Parquet counts, including bank trips, holds and idle calls, then pair against the
unchanged engine and direct decode at the same width (D70). This is a proposal. Only the baseline ran.

## Predictions and alternatives

| Per group | Gate now → predicted | Planner CPU µs now → predicted |
|---|---:|---:|
| LIKE 32 | 13.60 → 4–6 | 332 → ≈265 |
| Hits 1% at 8 | 13.13 → 5–7 | 126 → ≈110 |

Budget three exchanges for two waits, plus .44/.85 landings, 0/.24 refills, up to .23/.51 separate
issues and about one drain. The range allows for batching, starts and idle calls. Expect zero planner
ledger locks, unchanged ordered rows and codec counts and similar physical bytes. The CPU estimate
recovers half the increase above one worker. It is a hypothesis about sharing. If locks fall and
same-width CPU stays flat, isolate allocation, placement and clock costs before changing the gate again.

* Sharded gates require a second ordering protocol for crossing reads, credit and the head.
* Lock-free queues leave the bank, ledger and refcounts hot and complicate atomic sleep registration.
* Work-stealing deques hide the least eligible rank and move private state away from steady workers.
