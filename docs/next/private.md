# Keep a region's work on its worker

D73's trigger has fired. Keep one order for a scan and one lease per running region.
Count transfers of ownership separately from activity inside the lease.

## Parquet at 855658f7

One region here means one closed row group. Divide scan totals including ancestor work
by 1,465 on SF30 lineitem LIKE and 900 on ClickBench hits 1% (100 files).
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
Planner is column 16, summed worker thread CPU in the joined planner, per group.
Adaptive trials vary. More CPU at nearly fixed work warrants investigation.
Instruction counts from a serial replay cannot tell us cycles at eight workers.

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

Counts below are operations at source sites. One Arc clone means a strong increment
and eventually a decrement. An atomic operation need not transfer a cache line.
These are averages, with no hardware coherence trace or identity for every derived clone.

* Dispatch writes idle/notified on 3.59/3.44 calls. Owners, service and recipes change
  per lease (3.05/3), transfers, watch/unwatch and ready moves per park (2.05/2),
  migrations 1.95/1.73, move cost .65/.54. Open splits once, closes once, advances
  ordered output once. Pressure stores 9.06/9.52, selected ORs .18/.06, host stores
  2.27/2.35 plus one terminal broadcast per scan. The host swaps **each** wake word
  5.23/5.82 times, sets and clears helper availability .29/.15 times each.
* Issue writes flights, ticket, bank and one Gate Arc per read (2.08/2).
  Refusal clones and downgrades the route 0/2.78 times, upgrades 0/.24.
  Per completion packet (.44/.85) one route clone, host scan lock and clone,
  landing wake add and drain sample. Per read one Link increment and sample store.
  Every successful read and nonzero value clones the bank (25.22/10.04 total).
  Diagnostic peak max runs as often. Phase, turn and lock counts are thread-local.
* Bind pins 4.08/2 missing spans in the extent table. Joined backings clone on
  settle 2/0 and resolve 3.99/0 times. Whole buffers clone on resolve and use
  .09/2 each. Close clones the emitted Value and charge once. Attach inserts
  15.14/5.04 keys, cloning the selection into key and slot, installing one shared
  handle and setting one result per insertion. **Zero peer maker claims.**
  Splitting clones 4/2.05 public blocks and inherits the file map twice.
* Planner turns 12.18/10.08. A live cut clones Slots, path, sources, tables,
  generations and expression IDs once each. No LIMIT debit. The per-ask selection
  clone also happens for private work (23.14/8.04 total).

To separate paths common to both engines, a final untimed pass omitted the reference
arm in a temporary benchmark copy and covered Parquet and Tokio too. Same row totals.
These counts include setup where stated. They exclude allocator and dependency internals.

* Scan-wide session clones 21.28/16.23 across advance (7.09/6.04), Program creation
  (8.08/6.15), decode (2/2), pack and residual (1/1 each), entry setup and evaluation
  (1/0 each) and facts. Each Program also clones the source slice.
  Pack copies names at layout and emit. LIKE clones the cached dictionary program
  twice and its ID map once, hits the fixed test once. One dictionary split cache fill per LIKE scan.
* Condition proof lock and Arc 1.04/.04, dictionary masks 1.06/0, run decisions
  .04/.04. The latter two follow the value. Candidate copies 11.97/5.90 carry
  dependency handles. Copy-on-write probes on Slots, path and offers respectively
  60.80/42.51, 13.13/9.26 and 14.16/4.26. Most can touch unique allocations.
* Parquet File clones twice for group fields and zones, footer once for group
  evidence and twice for chunks. Group schema once. Plan clones in advance
  8.08/6.15, column visit 18.21/0, resident children 12/.11, opened descriptions
  2/2 and program pages 12.02/2. Only ancestors and crossing nodes can be common.
  Frame declaration increments 81.08/19.70 including three per new placement,
  only .09/.26 via late declare. Cell erasure clones 62.60/20.15 including setup,
  ready inputs 25.08/5.08, typed arguments 14.08/2.04, retained results 9.14/4.04.
  The local device shares a buffer per read and locks its receiver .38/1.14
  times plus .35/.12 helper attempts. These counts include neither a new gate nor a reason to share private pages.

## One lease between exchanges

Keep D73's gate for decisions that require a single order. Move the job itself.
The open interval stays in the order even while leased. Its body is in exactly one
place, a ranked queue **or** a non-cloneable lease. Drop of a live lease ends the scan.
Ownership lasts to a real wait, split, budget yield or close. Never pin work to a sleeping thread.

| Gate owns | Why | Outside the gate |
|---|---|---|
| Open intervals, fresh/ready/waiting positions, rank then first row | One least eligible head, including debt and unordered rank | Lease owns Facts, walks, scopes, selections, dependency edges and private results |
| Region read cursors, disjoint extents, flights and their users | An overlap, withdrawal and issue must agree on one physical read | Owners sort local spans, device transports, lease assembles slices |
| Key → handle and declared reach of escaping asks | A later sibling must find the same identity | The asked slot alone binds, runs, waits and publishes |
| Closed intervals, prefix, host queue, terminal result | A gap, error or cancellation cannot be overtaken | Host takes whole batches, payload destruction follows unlock |
| Queue sizes, drain samples, idle and notified masks | Commit eligibility and sleep together | Worker keeps role, scratch and counters, host keeps permits |

Replace separate dispatch and lease return with one exchange. Under the gate, consume
the previous lease's changes, apply arrivals, settle credit, choose the next eligible
turn and decide wakes once. Unlock before host calls, drops, sorting private work or
running the frontier. Continue only within the approximately 1 ms packet. Never claim
a successor across return to the host. Use the same exchange with no input to start.

1. **Explorer** takes a ranked interval. Privately peel a legal prefix, walk its plan
   through Enter, Slots, resident work and planner turns up to the first external need.
   Publish prefix and suffix, pin the prefix's first reads and claim the next interval
   together. This is how a claim pays for submission. The first unknown reads cannot
   be computed inside their claim. Publish a Divide immediately if peers need work.
2. **I/O** takes the earliest unsent demand in that order. The same issue operation
   serves an exchange with spare capacity, a dedicated issuer and a returning slot.
   Collapse overlaps, upgrade shared evidence to required, keep classes separate,
   fund wanted bytes before gaps and protect the head. Preserve the bounded join
   window, revision and wanted offsets through splits. Submit the owned wave outside.
3. **Landing** settles a packet per origin. Visit only subscribed positions and hand
   each newly runnable job one set of arrived pieces. Leave further replies with
   their extents until the next exchange. Wake on the first actionable result or
   required error. Never wait for unrelated evidence to make a larger packet.
4. **Decode** takes the ready body, consumes arrivals, runs ready dependencies,
   reports Made once per outstanding ask and calls the same planner locally.
   Blocked work returns one set of unmet edges, even for More. Close publishes
   output, unpins and takes the next job. Resident work needs no I/O round.
5. **Host** supplies clocks, device, limits and a drain. Drain the deliverable prefix
   in a packet, refund before admission and stop at its first error. Advance over an
   absent batch, preserve an explicitly empty batch. A later bound never slices one.
   End once, discard late publications and still settle every outstanding Read.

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

Give the synchronous driver only a mutable job, borrowed plan/query, prices,
scratch and step credit. No Scan, Bank, mutable ledger or gate handle. It yields
an exchange when those would be needed. Hold immutable file, object listing,
session, compiled tests and proofs once per worker or shared ancestor. Programs
store stable indices into owners, borrowing for a call. Anchor a newly discovered
description once in its scope. Borrow the slot's made result instead of cloning
it into a second results map. Move vectors on descent, share only the immutable
prefix on a cut. Keep counters local and fold at exchange. Avoid atomic updates
to the same session, Arc-backed cursor or diagnostic word per recipe.

D80, including the three holders in sn-switch 15a63232, is the starting contract.
A sealed unique slot stays an index. For cuttable work make the asked slot **once**,
with its recipe home, selected key and bound input handles. An unpublished job can
intern locally while it contains the entire reach and no outside user can hold
the key or depend on it. All other keys rendezvous in a batch at the gate before
execution. Check declared aliases and equal reach. Reject incompatible selections
on the same slot. An inherited handle always wins over any local fast path.

A cut consumes an unsealed lease at one legal root coordinate. Split facts, rows,
pending notices and selections there. Keep work coordinates and the original
selection of each inherited ask. Move one-sided scopes. Before exposing either
side, install the **same** crossing handles, with their transitive unmade inputs,
pins and source names, then replace the parent by both ranked intervals atomically.
An unasked crossing declaration shares its first binding point. A sealed local
index cannot cross. A cut creates no ask, read, charge or second opening.

A shared ask lives through (1) holding scopes, (2) unmade users bound to it and
(3) the gate's strong directory hold while an open interval intersects declared
reach. Wider transitive use precludes private execution even outside that reach.
After (3) a weak lookup can still find a live slot. Reap pins on final release
by identity, never by a recycled key alone. Bind only earlier inputs held at
first ask, including the nearest D79 object listing. Another worker can finish
the dependency graph after a scope number is reused. No lookup by that number.
Release input edges on final publication, keeping the credit of all aliases.

A shared slot's own lock protects Pending(inputs, byte needs) → Running → result
or failure. A unique maker consumes Running, executes unlocked and on More returns
to Pending with appended bytes. No gate access to maker state. Required failure
propagates immediately, optional failure yields absence. An unwinding maker ends
the scan. No slot lock nests with another lock. Preserve lending successful extents
through concurrent binds and serial admission while failed bytes have holders.
