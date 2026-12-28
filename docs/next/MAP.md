# What to learn in half an hour

A missing input frees the worker. A host pulls a read. The last landing resumes the work.
A decision settles rows. The last intersecting decision releases a projection page. Delivery retires the rows.

## Map

Approximate code lines excluding tests, blanks and comments. Entries overlap. S = execution/evaluation/scheduler, K = scandal-next-core.

| Concept | Job and consumer | Where | Lines |
|---|---|---|---:|
| [Format, FileField](FORMATS.md) | Link file readers once and bind physical columns for tables. | format, plan/file, scandal-next-formats | 230 |
| Plan, ColumnPlan, Shape, Children | Formats give the planner a typed tree. Only row nodes can delete. Concat ends locate resident or lazy children. | plan | 1,040 |
| Directory, Names | Bind file ordinals to sparse row addresses, align schemas and add path constants. | plan/directory | 290 |
| Object, Files, Pins, Reader | Bind and host readers agree on a revision. A reader alone owns its checked handle. | files, plan/objects | 200 |
| Cell, Need, Requests, Step | Format recipes consume typed arguments in order, return Ready or ask for More. | plan/inputs, plan | 460 |
| Leaf, Codec, Cuts, Piece, Run | Describe legal cuts, open once, decode selected lanes of compatible leaves together. | plan | 200 |
| Unopened, Packed, refinement | The planner must open a description, can defer a self-describing payload, can decline a finer layout. | plan, decode/mod | 125 |
| Dict, Validity, Deletes, List | Codes address a second column. Flags stay in parent rows. Offsets and sizes address another row space. | plan submodules | 490 |
| Evidence, ZoneTable, Index | Formats offer bounds, orders, membership and snapshot-specific candidates to the planner. | plan/index, condition/zones | 430 |
| Query, Wanted, BoundQuery, Output | Bind exact filter, selection, All, First, Candidates or TopN to projection, aggregate or unnest. | query, scan/host | 230 |
| Fields, Path, Input | Resolve shared column ordinals and enclosing validity, rebuild the partial structs expressions see. | fields | 400 |
| Guarded expressions | Retry failed vector evaluation in demand order for Boolean and CASE branches. | recipes | 74 |
| Condition, Advice, Proofs | Conjuncts respect error guards. Monotone updates invalidate proof and price generations. | condition | 630 |
| Facts, Runs, Domain, Truth, Conclusion | Meet claims by path, account for NULL and NaN and judge each proof for the requested domain. | condition/domain, truth | 640 |
| Keys, Search, Layer | Restrict IN sets by inherited order and zones. Exact kernels check local order, time walking versus searching. | condition/keys tree | 740 |
| RangeProof | Bind a host falsification expression over integer statistics for advisory exclusion. | condition/extension | 140 |
| Sources, Address, Scope | Resolve names, intern byte and value slots, retain declared inputs and lend tails to descendants. | decode/scope | 490 |
| Recipe, Store | Reuse completed pinned values across executions. Shards rank remake time saved per byte with frequency and aging. | values | 185 |
| Arrived, Shared | Scan, Gather and Load resolve cells, detect cycles and collect missing addresses. Scan and Gather share the decoder. | decode/mod | 705 |
| RowSet, RowRanks, Mask | Kernel sets use ranges or bitmaps. Rank maps physical selections onto compact arrays. A mask indexes the array it accompanies. | evaluation/planning, kernel external | 110 |
| Wanted, Keep, Resolved | Map selected lists to element ranges and back, including overlapping lists. | decode/lists | 375 |
| Membership, Unnest | Stop on a witness or count repeated parent positions for expansion and LIMIT. | evaluation/elements, unnest | 525 |
| Scan, Worker, Progress | Host polls for Output, Continue, Idle or Done. ScanState keeps terminal errors through drain. | scan/host | 375 |
| Cursor, Run, seats | A seat takes one unit and republishes the tail. Live units include suspended work. Completion and cancellation wake seats. | K work/mod | 290 |
| Partition, Stretch, Slot | Verify contiguous claims and delivery, settle once, count coverage. Slots also serialize makers and collect waiters. | K work/coverage | 200 |
| Await, Resume | Subscribe a continuation to all its inputs, park one explicitly or leave a passive hint. | K work/reads | 160 |
| Ring, notify, Ask, ReaderQueue | Wake one armed seat or all, latch reader demand separately, count queued host calls until they start. | K work/ask, scan/readers | 105 |
| Memory, Charge, Waiter | Each client may borrow for its own head and dependencies. Other work waits for a refund or local promotion. | K work/memory | 230 |
| Backing, Paid | Retain the physical allocation through slices. Compact survivors and attach credit at export. | decode/backing, prepare | 245 |
| Read, Completion, Bytes | Return tokens to Scan, Gather or Load. Only the scan view of shared parser bytes prolongs the loan. | scan/host, seam | 185 |
| Link, Estimate | Fit transfer and startup, measure drain over busy time, count Scan and Gather flights. | K link | 195 |
| Reads, Driver, Flight | Scan and Gather queue weak needs, choose urgency, join, charge and issue on pull. A dropped token returns demand. | reads | 575 |
| live::Index | Find a whole paid extent through any surviving slice, even in a joined gap. | reads/live | 80 |
| Program, Goal, Scheduler | Run a frontier or CPU turn. Front gates descriptions and strips, retry holds unfunded turns, output holds paid batches. | execution, S/mod | 830 |
| Path, mark, urgent | Identify the delivery head and transitive page dependencies allowed to borrow. | S/memory | 130 |
| Window, cover, refill, stay | Limit speculative distance, estimate worker time per turn and landing, feed reads and avoid needless role changes. | S/mod, io | 390 |
| Group, Catalog, Tables | Visit file roots, test resident claims and track how far each generation has judged them. | S/catalog, plan | 605 |
| Column, PageData, Layout | Install page grids, share decoded arrays and evaluations, start stretches on the coarsest tested grid. | evaluation/pages, mod | 805 |
| File, Strip, Decision | File owns inputs, pages and tables. Each strip tracks live rows, remaining tests, versions, pending error and settlement. | S/file | 905 |
| Table, Inputs | The map turn names its table. An entries turn carries its purchase. Install each proof once and refine a payload after selection. | S/evidence | 455 |
| Question, Ledger, History, Purchase | Keep the first guess and samples by generation. A pending probe counts as a miss for competitors. Its last owner settles or returns the reservation. | execution, ledger | 165 |
| Price, Trip, Offer, companions | Charge transfer, shared CPU and remaining wait. A companion can spend the exposed part of a trip. | S/price, io | 805 |
| Test, Order, rest | Price an ordered strip through delivery. Pay each input at first use. Compare advice, proofs and refinements with that continuation. | S/finish | 175 |
| Rank and output gates | Join prefix decisions, cut later reads, settle page users, recheck late advice and separately order handoff. | S/decide, advice | 560 |
| Visit, Order, Cut, Best, Ranking | Visit promising ranges first. Local winners tighten advice. Final merge determines payload rows and ties. | S/order, winners, execution/topn, rank | 800 |
| Spans, pieces, Seat | Split survivors at batch and page ends, price handoffs, assemble or reduce, retire after the last piece. | S/reduce | 285 |
| Partials, extrema | Answer measures from exact statistics or accumulate per seat. Attained bounds can eliminate later work. | aggregate, evaluation/pages | 400 |
| Gather, Ready, Recent | Admit announced batches in order, queue blocks and publications, retain through the last interested batch and retire on delivery or cancellation. | gather/mod | 725 |
| Hit, Block, Delivery | Route physical lanes through files and deletes. Scatter by original ordinal, preserving repeats and reporting holes. | gather/block, output | 1,030 |
| Take, TakeBatch | Announce and cancel between calls to next_batch. The caller polls reads. Return Arrow rows and missing ordinals. | scandal-next-datafusion/src/take | 180 |
| NextExec, PositionJoin, PositionGather | A scan can emit a named position. A bare inner address equality can feed Gather from one input. | scandal-next-datafusion/src/exec/position | 220 |
| Load, Bind, Landed | A parser names missing inputs. Each host pull subtracts delivered and flying bytes, joins one range and takes credit. Only started calls can wait. | seam/load | 340 |
| Traffic, Records, Event, Stats | Read bills, seat-local totals and optional operator counters for the host and cost feedback. | scan/profile, S/records | 225 |

## Where a choice remains

* `File::offer` defers a speculative page spanning several strips if its bytes cost more than the trip it might hide. The last strip may still justify refinement.
* `Inputs::entries` offers dictionary entries alone only if the gap to the codes would split the read. Otherwise buying them first adds a trip.
* `File::pick` budgets the winner’s remaining wait and spare read slots for companions. Unopened files share the payload allowance. Charge a refinable page its entire transfer as possible waste, since even a survivor may need only a fraction. `Scheduler::ride` checks bytes and slots again because concurrent turns can spend the same slack.
* Gather’s `Work::cover` expands only to codec blocks wanted by announced users, within available credit. For freely selectable rows it takes the whole leaf only on full coverage. This limits retained decoded memory.

## Five concepts to leave for a second reading

These estimates describe the extra work we would expect if each feature were removed.

| Concept | Cost of doing without it |
|---|---|
| Keys, Search, Layer | Losing ordered search can turn a logarithmic lookup into a walk over all keys. |
| RangeProof | A rejected range needs exact tests and their column reads. No change where the host supplies no proof. |
| Recipe, Store | Reopening a file pays again for parsing and fetching shared metadata. A cold scan gains nothing from reuse. |
| live::Index | An overlapping request under another address can repeat a transfer even while its bytes are live. |
| Recent in Gather | A block shared by N scattered batches can cost N decodes. Single visits cost the same. |
