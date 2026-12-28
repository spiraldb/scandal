# What to learn in half an hour

Start with one filtered projection. A host gives a worker a turn. A description names inputs.
A missing input suspends the work, freeing the worker. The host pulls a read. Its last landing
makes the continuation runnable. A proof or a test settles rows. The last intersecting decision
releases a projection page. Delivery retires the rows. Now add order, other outputs and reuse.

## Map

Approximate source lines per implementation, ignoring blanks, comments, attributes and tests.
Overlapping entries share code. S means execution/evaluation/scheduler, K means scandal-next-core.

| Concept | Job and consumer | Where | Lines |
|---|---|---|---:|
| Plan, ColumnPlan, Shape, Children | Formats give the planner a typed tree. Only row nodes can delete. Concat ends locate resident or lazy children. | plan | 1,040 |
| Directory, Names | Bind file ordinals to sparse row addresses, align schemas and add path constants. | plan/directory | 240 |
| Object, Files, Pins, Reader | Bind and host readers agree on a revision. A reader alone owns its checked handle. | files, plan/objects | 200 |
| Cell, Need, Requests, Step | Format recipes consume typed arguments in order, return Ready or ask for More. | plan/inputs, plan 40–312 | 460 |
| Leaf, Codec, Cuts, Piece, Run | Describe legal cuts, open once, decode selected lanes of compatible leaves together. | plan 416–665 | 200 |
| Unopened, Packed, refinement | The planner must open a description, can defer a self-describing payload, can decline a finer layout. | plan, decode | shared |
| Dict, Validity, Deletes, List | Codes address a second column. Flags stay in parent rows. Offsets and sizes address another row space. | plan submodules | 490 |
| Evidence, ZoneTable, Index | Formats offer bounds, orders, membership and snapshot-specific candidates to the planner. | plan/index, condition/zones | 430 |
| Query, Wanted, BoundQuery, Output | Bind exact filter, selection, All, First, Candidates or TopN to projection, aggregate or unnest. | query, scan/host | 230 |
| Fields, Path, Input | Resolve shared column ordinals and enclosing validity, rebuild the partial structs expressions see. | fields | 400 |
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
| Link, Estimate | Fit transfer and startup, measure drain over busy time and count flights for all pulls. | K link | 180 |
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
| Visit, Order, Cut, Best, Ranking | Visit promising ranges first. Seat winners tighten advice. Final merge determines payload rows and ties. | S/order, winners, execution/topn, rank | 800 |
| Spans, pieces, Seat | Split survivors at batch and page ends, price handoffs, assemble or reduce, retire after the last piece. | S/reduce | 285 |
| Partials, extrema | Answer measures from exact statistics or accumulate per seat. Attained bounds can eliminate later work. | aggregate, evaluation/pages | 400 |
| Gather, Ready, Recent | Admit announced batches in order, queue blocks and publications, park for credit, retain through the last interested batch. | gather/mod | 700 |
| Hit, Block, Delivery | Route physical lanes through files and deletes. Scatter by original ordinal, preserving repeats and reporting holes. | gather/block, output | 815 |
| Load, Bind, Landed | One root recipe. Track wanted, flying, completed and assembled fragments across parser restarts. | seam/load | 360 |
| Traffic, Records, Event, Stats | Read bills, seat-local totals and optional operator counters for the host and cost feedback. | scan/profile, S/records | 210 |
