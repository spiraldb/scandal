# What to learn in half an hour

A missing input frees the worker. A host pulls a read. The last landing resumes the work.
A decision settles rows. The last intersecting decision releases a projection page. Delivery retires the rows.

## Map

Approximate code lines excluding tests, blanks, attributes and comments. Entries overlap. S = execution/evaluation/scheduler, K = scandal-next-core.

| Concept | Job and consumer | Where | Lines |
|---|---|---|---:|
| Plan, ColumnPlan, Shape, Children | Formats give the planner a typed tree. Only row nodes can delete. Concat ends locate resident or lazy children. | plan | 1,040 |
| Directory, Names | Bind file ordinals to sparse row addresses, align schemas and add path constants. | plan/directory | 240 |
| Object, Files, Pins, Reader | Bind and host readers agree on a revision. A reader alone owns its checked handle. | files, plan/objects | 200 |
| Cell, Need, Requests, Step | Format recipes consume typed arguments in order, return Ready or ask for More. | plan/inputs, plan 40–312 | 460 |
| Leaf, Codec, Cuts, Piece, Run | Describe legal cuts, open once, decode selected lanes of compatible leaves together. | plan 416–665 | 200 |
| Unopened, Packed, refinement | The planner must open a description, can defer a self-describing payload, can decline a finer layout. | plan 995–1007, decode 320–460 | 125 |
| Dict, Validity, Deletes, List | Codes address a second column. Flags stay in parent rows. Offsets and sizes address another row space. | plan submodules | 490 |
| Evidence, ZoneTable, Index | Formats offer bounds, orders, membership and snapshot-specific candidates to the planner. | plan/index, condition/zones | 430 |
| Query, Wanted, BoundQuery, Output | Bind exact filter, selection, All, First, Candidates or TopN to projection, aggregate or unnest. | query, scan/host | 230 |
| Fields, Path, Input | Resolve shared column ordinals and enclosing validity, rebuild the partial structs expressions see. | fields | 400 |
| Guarded expressions | Retry failed vector evaluation in demand order for Boolean and CASE branches. | recipes | 74 |
| Condition, Advice, Proofs | Conjuncts respect error guards. Monotone updates invalidate proof and price generations. | condition | 630 |
| Facts, Runs, Domain, Truth, Conclusion | Meet claims by path, keep NULL and NaN possible, derive accepted and rejected row sets. | condition/domain, truth | 640 |
| Keys, Search, Layer | Restrict IN sets by inherited order and zones. Exact kernels check local order, time walking versus searching. | condition/keys tree | 740 |
| RangeProof | Bind a host falsification expression over integer statistics for advisory exclusion. | condition/extension | 140 |
| Sources, Address, Scope | Resolve names, intern byte and value slots, retain declared inputs and lend tails to descendants. | decode/scope | 490 |
| Recipe, Store | Reuse completed pinned values across executions. Shards rank remake time saved per byte with frequency and aging. | values | 175 |
| Arrived, Shared | Scan, Gather and Load resolve cells, detect cycles and collect missing addresses. Scan and Gather share the decoder. | decode/mod | 675 |
| RowSet, RowRanks, Mask | Kernel sets use ranges or bitmaps. Rank maps physical selections onto compact arrays. A mask indexes the array it accompanies. | evaluation/planning, kernel external | 110 |
| Wanted, Keep, Resolved | Map selected lists to element ranges and back, including overlapping lists. | decode/lists | 375 |
| Membership, Unnest | Stop on a witness or count repeated parent positions for expansion and LIMIT. | evaluation/elements, unnest | 475 |
| Scan, Worker, Progress | Host polls for Output, Continue, Idle or Done. ScanState keeps terminal errors through drain. | scan/host | 375 |
| Cursor, Run, seats | Ready queue, vacant seats, live runs, waiting units and done/cancelled state drive Scan. | K work/mod | 300 |
| Partition, Stretch, Slot | Verify contiguous claims and delivery, settle once, count coverage. Slots also serialize makers and collect waiters. | K work/coverage | 200 |
| Await, Resume | Subscribe a continuation to all its inputs, park one explicitly or leave a passive hint. | K work/reads | 160 |
| Ring, notify, Ask, ReaderQueue | Wake one armed seat or all, latch reader demand separately, count queued host calls until they start. | K work/ask, scan/readers | 105 |
| Memory, Charge, Waiter | Shared bank, ordinary credit, one borrowing owner and refund or promotion wakeups. | K work/memory | 240 |
| Backing, Paid | Retain the physical allocation through slices. Compact survivors and attach credit at export. | decode/backing, prepare | 245 |
| Read, Completion, Bytes | Return tokens to Scan, Gather or Load. Only the scan view of shared parser bytes prolongs the loan. | scan/host, seam | 185 |
| Link, Estimate | Fit transfer and startup, measure drain over busy time, count Scan and Gather flights. | K link | 180 |
| Reads, Driver, Flight | Scan and Gather queue weak needs, choose urgency, join, charge and issue on pull. A dropped token returns demand. | reads | 575 |
| live::Index | Find a whole paid extent through any surviving slice, even in a joined gap. | reads/live | 80 |
| Program, Goal, Scheduler | Run a frontier or CPU turn. Front gates descriptions and strips, retry holds unfunded turns, output holds paid batches. | execution, S/mod | 830 |
| Path, mark, urgent | Identify the delivery head and transitive page dependencies allowed to borrow. | S/memory | 130 |
| Window, cover, refill, stay | Limit speculative distance, estimate worker time per turn and landing, feed reads and avoid needless role changes. | S/mod, io | 390 |
| Group, Catalog, Tables | Visit file roots, test resident claims and track how far each generation has judged them. | S/catalog, plan | 605 |
| Column, PageData, Layout | Install page grids, share decoded arrays and evaluations, start stretches on the coarsest tested grid. | evaluation/pages, mod | 805 |
| File, Strip, Decision | File owns inputs, pages and tables. Each strip tracks live rows, remaining tests, versions, pending error and settlement. | S/file | 880 |
| Table, Trial, Inputs | Subscribe to a map or entries, install a proof once, refine a payload after selection. | S/evidence | 425 |
| Ledger, History, Purchase | Test, proof and host samples. Reserve buyers, count pending misses and fund probes from missed opportunities. | ledger | 155 |
| Price, Trip, Offer, companions | Estimate work plus exposed delay, buy a winner, let other inputs use remaining slack. | S/price, io | 900 |
| Finish, Term, Bill, Proof | Compare continuations, discounting CPU by surviving rows and shared inputs by first use. | S/finish | 150 |
| Rank and output gates | Join prefix decisions, cut later reads, settle page users, recheck late advice and separately order handoff. | S/decide, advice | 560 |
| Visit, Order, Cut, Best, Ranking | Visit promising ranges first. Local winners tighten advice. Final merge determines payload rows and ties. | S/order, winners, execution/topn, rank | 800 |
| Spans, pieces, Seat | Split survivors at batch and page ends, price handoffs, assemble or reduce, retire after the last piece. | S/reduce | 285 |
| Partials, extrema | Answer measures from exact statistics or accumulate per seat. Attained bounds can eliminate later work. | aggregate, evaluation/pages | 400 |
| Gather, Ready, Recent | Admit announced batches in order, queue blocks and publications, park for credit, retain through the last interested batch. | gather/mod | 700 |
| Hit, Block, Delivery | Route physical lanes through files and deletes. Scatter by original ordinal, preserving repeats and reporting holes. | gather/block, output | 815 |
| Load, Bind, Landed | One root recipe. Track wanted, flying, completed and assembled fragments across parser restarts. | seam/load | 360 |
| Traffic, Records, Event, Stats | Read bills, seat-local totals and optional operator counters for the host and cost feedback. | scan/profile, S/records | 210 |

## What can be one

- **Time, high.** One quote from Estimate in scan ns. Sum wire and worker shares, take the maximum remaining wait of independent inputs.
  Pass age and post-wave queue depth to the same quote. Price::wave currently passes time zero, losing flight age. Never sum waits within a wave or erase request CPU.
  Mean issue-to-land time still sizes refill. A gap is bytes worth bridging. The speculative window is delivery distance. Equating those loses overlap or cancellation.
- **Companions, medium.** Give each winner one remaining byte and slot allowance. Hints spend it without taking ownership of the decision.
  Replace separately recomputed slack in pick and ride with the same calculation on fresh counters. Keep the locked admission recheck or two turns can spend it twice.
  A tentative Top-N payload also needs withdrawal when its winner disappears. Keep that lifetime even if it uses the same allowance.
- **Rates, high.** Already one Ledger algorithm. Index histories by question, generation and physical input when relevant. Build the Test keys once after binding instead of revisiting them in drive.
  Keep distinct observations. An empty page differs from a rejected row, host ns per returned input differs from time away per batch, and a codec walk times comparisons.
- **Reuse, high.** One lookup of a completed recipe into its execution slot for Scope::available and Arrived::resolve would replace two implementations of Store promotion.
  Pin a hit used in planning and recheck after prerequisites. A Store miss must never become a wait on another execution.
  A derived OnceLock is part of the parsed footer. A scope owns declarations and joins exact makers. Store evicts completed values by cost.
- **Bytes, medium.** Use one source-aware interval operation for containment, clipping and subtraction in Scope::short/extend, live::Index and Load.
  Remove repeated endpoint arithmetic. Keep ownership local. A retained suffix can supply part, a weak live allocation lends the whole range, Load assembles disjoint parts.
  Gather's paid input queue keeps leases for future announcements. Its recent map retains sparse arrays by field, interval and lanes. Store knows neither user nor next use.
  A universal cache would pin dead reads, conflate revisions or charge a speculative array to the wrong batch.
- **Proofs, high for the result, medium for buying.** Carry accept and reject in one Conclusion per conjunct and coordinate range, including index coverage.
  Remove separate shifting and union logic in Candidates::apply and Tables judgment. Inexact hits remain unknown. A directory constant is already a zone.
  Membership can disprove, order restricts a key window, an extension falsifies, and dictionary entries constrain values subject to nulls. Keep those witnesses.
  Flattening them to bitmaps would lose future judgments when advice changes. Preserve masks for exact code tests and exactness flags for aggregates.
- **Field paths, high.** Share the struct name-to-ordinal walk in Fields::named and Plan::scalar_partial. Drop the second schema traversal implementation.
  Projection can stop at a list. Metadata needs the entire path and root evidence. Child counts cannot account for a nullable parent.
- **Rows, high.** Keep one set for unique physical rows with cheap range and bitmap forms. Derive local masks and reusable ranks at the array boundary.
  Share coverage walks where the grid is known. Predicted page width in price and actual codec ends in Gather are different information.
  Gather ordinals and UNNEST occurrences are sequences. A set would silently delete repeated requests, reorder them and miscount a prefix.
- **Drivers, high.** Share recipes, reads, bank and completion contracts. Scan settles a partition, Gather scatters a sequence, Load resolves one root across restarts.
  A single cursor would invent scans for holes and ordering for footers. Share the pull discipline instead. Keep CPU, reader and credit wakes separate.
  A subscriber waits for a value, a seat for any turn, a reader for demand and a borrower for a refund. One bell would wake unrelated tasks or strand the head.

## What has no production consumer in this checkout

- Condition::truth gets watch=None at every entry. All callers discard depends. Conditions::compile ignores session. Leaf::fixed_rows ignores stride and returns one.
- Only the audit and tests read Conclusion::values via permits_value. The scan still constructs it and calls judge twice in prove_values.
- Only tests meet Runs::values with zones. Production builds fresh Facts from entries alone (condition.rs 420–427). Dictionary::between returns before sorting.
  The selected argument to Dictionary::mask is always None outside tests. The string conversion in that temporary dictionary cannot warm the original used by select.
- Goal::Visible carries only zero. Goal::Advice ignores its id. Scheduler.advice needs presence per column. PageData.advice actually caches a stable required unary test.
- Records.work slots 0, 1 and 5 have no reader or writer. Kinds::Bytes has no generic user. Cursor uses only K::Error. Arc byte buffers implement Buffer for Toy.
- No in-tree callers of Directory::from_first or ColumnPlan::deferred_array. Read::span_in has a Gather test. Real hosts use pins. Check external users before removal.
- Config.resident is supplied by the simulator. Gather installs its own live loan below Config. Index has tests and a doc example, no shipping format producer here.
  Gather announcements are a public workload even without a SQL caller. Keep them. Sorted consumes only the leading key. Later keys do not independently order rows.

## Numbers that choose work

- Definitions include 0/1 for absence, singleton work and guards, state bits 1/2/4, eight bits per byte, 1e9 ns/s, decimal base 10 and integer maxima.
  Directory reserves 2^40 rows/file. Span length, Gather ordinals and optional input bits use u32 (32 flags). Visit keys use eight bytes for text or flip bit 63 for signed integers.
  List membership supports one predicate on the item or one child (path length ≤2). Dictionary::between counts two probes per sort comparison.
- Storage choices only include SmallVec inline sizes 1/2/4/8/16, 64/128-byte alignment, 64 diagnostic lanes and counter array widths. They impose no work limits.
- Host limits are workers, reads, memory, batch size and requested rows. Config defaults to one worker, 1 GiB, unlimited batch and **8 reads** (tuned default).
  Both SQL hosts override reads. Eight is an arbitrary default cap for other callers. The zero clock disables timing samples.
- Priors replaced by observations include local 100 μs at 3 GB/s, object 30 ms at 1 GB/s, one row per fine page, equal comparison costs and the index author's ns.
  Required tests start with one half-hit observation. Unknown proof survival starts at ½. A free probe uses the midpoint. Store waits for a second sighting of a large byproduct.
- Fixed policy assumptions include quadratic probe spacing, halving sample weight, doubling/halving speculative width and risking one extra read before a bound.
  The 1:1 copy comparisons approximate work by bytes or rows. The coefficients are unverified. A static review cannot show sensitivity.
- **Tuned by the owner's criterion** means fixed with no host or measurement behind it. RUN_BYTES 16 KiB groups Lance leaves, TRAILER_BYTES 64 KiB sets the suffix.
  Neither adapts. Span::first may buy the whole file. That does not change the fallback size. The factor 2 in Cursor splitting is dormant for Scan.

## Where the implementation departs from owner.md

- Pull-time joining stops at binding. Load::step joins missing spans into wanted. run_async pulls and charges a wave into FuturesUnordered before polling it.
  A lazy reader can have several formed requests waiting to start. No thread is spawned. K itself has no futures. The async loop lives in the engine's host seam.
- Optional evidence has several purchase rules. elements::evaluate tries every outstanding element zone in ready-first order until done.
  Gather Block::decode tries a refinement before comparing whole records. S/file compares a scalar map's wave to data without learning whether it answers.
  These can spend a trip even when a cheap exact read remains. Required descriptions are different. They cannot be declined.
- Entries and zones can meet in tests, but the production dictionary proof discards that opportunity. The exact code filter can evaluate entries again.
- The fixed sizes above lack the required justification. Memory::shared also takes a process-wide POOLS mutex at registration only. No global worker lock found.
  CPU and frontier preferences live on seats. A reader keeps its role through host pulls. The owner explicitly allows separate probe drivers and soft credit.

## Five independent changes, in order

1. **Compute only the requested proof.** Remove watch and depends. Give Scan one nullable judgment on the existing entries. Ask separately for valid-only truth in the audit.
   Remove the boxed second answer from the hot path. Keep masks local to the query and generation. A stored dictionary must never reuse a different scan's condition id.
   Count judgments and entry evaluations through Scan with nullable parents, null codes, repeated pages and changed advice. Keep the zone × dictionary oracle.
2. **Carry the purchase on the continuation.** Send Map(index) or Entries(purchase, column). Drop Strip.trial, its mutex and unwrap, and the dummy goal after a proof.
   Keep Table.buyer for cross-strip arbitration and distinguish frontier from CPU. Make Visible and Advice unit variants. Check operation size before widening every queue entry.
   Race two buyers, drop a read, change generation and cancel a prefix. Assert one observation, balanced withdrawals and no delayed payload after retirement.
3. **Queue the units Scan actually gives out.** Only Reduce publishes several, at most workers. Floor is one, so remaining/(2 × seats) never changes a take.
   Requeue the owned tail before executing. Count live units through continuations. Remove Run's Arc, atomic indices, floor and last callback (only tests use it).
   Preserve Strip.left across parking. Run the two-taker, last-landing, cancel and sleep Loom models plus grouped credit retries and the 128-worker piece count.
4. **Give optional inputs one offer.** Use the existing Price and ledger for a cold element map, optional layout or scalar map versus the remaining exact work.
   Drop unconditional probes and the separate cheapest-map loop. Retain resident-first judgment, mandatory opens and fallback after optional failure.
   Compare tiny versus large payloads with a never-useful then useful map. Count trips, skipped units and evaluations. Protect list witnesses, sparse Lance and checked sums.
5. **Make binding pull at first poll.** Keep logical missing inputs until next_read. Subtract current landed and flying coverage and join there. Keep parser restart order.
   Let the host poll calls that pull as they start. Remove the queue of charged but unpolled requests. Preserve parallelism for a slow first read.
   Test zero pulls before first poll, a drop between adjacent requests, one charge per join, suffix reuse, revision errors and two competing borrowers.

Read c9ff993fc and checked joined34 through 8b7e0e15c, including companion sharing after first landing and nested partials. No builds or tests.
