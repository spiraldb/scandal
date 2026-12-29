# What to learn in half an hour

> A missing input frees the worker. A host pulls a read. The last landing resumes the work.
> A decision settles rows. The last intersecting decision releases a projection page. Delivery retires the rows.

Approximate code lines excluding tests, blanks, and comments. Entries overlap.
Paths are relative to `crates/scandal-next/src/` unless prefixed with `K` (`crates/scandal-next-core/src/`) or a crate name. `S` = `execution/evaluation/scheduler`.

## Plans, formats, and files

| Concept | Job and consumer | Where | Lines |
| --- | --- | --- | ---: |
| [Format, Formats](FORMATS.md) | Select file readers once and bind physical columns for tables. | `format.rs`, `plan/file.rs`, `scandal-next-formats` | 320 |
| Plan, ColumnPlan, Shape, Children | Formats give the planner a typed tree. Only row nodes can delete. Concat ends locate resident or lazy children. | `plan.rs` | 1,040 |
| Directory, Names | Bind file ordinals to sparse row addresses, align schemas, and add path constants. | `plan/directory.rs` | 290 |
| Object, Files, Pins, Reader | Bind and host readers agree on a revision. A reader alone owns its checked handle. | `files.rs`, `plan/objects.rs` | 200 |
| Cell, Need, Requests, Step | Format recipes consume typed arguments in order, return Ready or ask for More. | `plan/inputs.rs`, `plan.rs` | 460 |
| Leaf, Codec, Cuts, Piece, Run | Describe legal cuts, open once, decode selected lanes of compatible leaves together. | `plan.rs` | 200 |
| Unopened, Packed, refinement | The planner must open a description, can defer a self-describing payload, can decline a finer layout. | `plan.rs`, `decode/mod.rs` | 125 |
| Dict, Validity, Deletes, List | Codes address a second column. Flags stay in parent rows. Offsets and sizes address another row space. | `plan/{dict,validity,deletes,list}.rs` | 490 |
| Evidence, ZoneTable, Index | Formats offer bounds, orders, membership, and snapshot-specific candidates to the planner. | `plan/index.rs`, `condition/zones.rs` | 430 |

## Queries, expressions, and the evidence lattice

| Concept | Job and consumer | Where | Lines |
| --- | --- | --- | ---: |
| Query, Wanted, BoundQuery, Output | Bind a row selection and exact filter to a projection, aggregate or UNNEST. | `query.rs`, `scan/host.rs` | 560 |
| Fields, Path, Input | Resolve struct paths once, assign column slots and rebuild partial structs with enclosing validity. | `fields.rs` | 410 |
| FieldMask, FieldOrdinal | Trace expression demand through nested fields and list elements. Resolve direct fields against the schema that owns their statistics. | `fields/mask.rs`, `plan/fields.rs` | 530 |
| Guarded expressions | Retry failed vector evaluation in demand order for Boolean and CASE branches. | `recipes.rs` | 74 |
| Conditions, Advice, Proofs | Bind exact conjuncts and hints separately. Respect error guards and refresh the proof state when a hint tightens. | `condition.rs`, `condition/dynamic.rs` | 725 |
| Intervals, MembershipClause | Combine compatible bounds and prepare literal sets for tests and membership evidence. | `condition/intervals.rs`, `condition/membership/` | 850 |
| Facts, Runs, Domain, Truth, Conclusion | Meet claims by path. The same predicate walk reports possible SQL outcomes and restrictions on surviving keys. | `condition/{domain,truth,prefix}.rs` | 910 |
| Dictionary | Evaluate an eligible condition once per entry table. Code pages share its mask and funded projection results. | `condition/domain.rs`, `decode/backing.rs`, `kernel/dict_projection.rs` | 900 |
| Keys, Search, Layer | Restrict IN sets by inherited order and zones. Exact kernels check local order, time walking versus searching. | `condition/keys.rs`, `condition/keys/` | 740 |
| ColumnFacts, Selection, ScanEstimate | Combine overlapping restrictions to estimate rows and distinct keys. Samples inform estimates only. | `condition/estimate.rs`, `kernel/cardinality/` | 860 |

## Decoding, lists, and metadata caching

| Concept | Job and consumer | Where | Lines |
| --- | --- | --- | ---: |
| Sources, Address, Scope | Resolve names, intern byte and value slots, retain declared inputs, and lend tails to descendants. | `decode/scope.rs` | 490 |
| Recipe, Store | Reuse completed pinned values across executions. Shards rank remake time saved per byte with frequency and aging. | `values.rs` | 185 |
| Arrived, Shared | Scan, Gather, and Load resolve cells, detect cycles, and collect missing addresses. Scan and Gather share the decoder. | `decode/mod.rs` | 705 |
| [Typed output](FORMATS.md#writing-selected-values) | Ordinary arrays work by default. A codec can stream indices to a destination that selects, looks up and widens as it writes. | `gather/destination/{mod,packed}.rs`, `kernel/arrow.rs` | 730 |
| RowSet, RowRanks, Mask | Kernel sets use ranges, runs, bitmaps, Roaring, or indices. Rank maps physical selections onto compact arrays. A mask indexes the array it accompanies. | `execution/evaluation/planning.rs`, `K/row_set/` | 110 |
| Wanted, Keep, Resolved | Apply element evidence and predicates in element coordinates. Map the selected positions back to lists, including overlaps. | `decode/lists.rs` | 360 |
| Membership, Unnest | Stop on a membership witness or bind the parent test that counts surviving occurrences for LIMIT. | `execution/evaluation/{elements,unnest}.rs` | 450 |
| Expansion | Share the live predicate snapshot between counting and projection. Repeat parent fields on the surviving elements. | `kernel/unnest/` | 805 |

## Core concurrency, memory, and pull-reads

| Concept | Job and consumer | Where | Lines |
| --- | --- | --- | ---: |
| Batch | Track physical positions through filtering, repeated list elements and host slices. | `scan/batch.rs` | 80 |
| Scan, Worker, Progress | Host polls for Output, Continue, Idle, or Done. ScanState keeps terminal errors through drain. | `scan/host.rs` | 375 |
| Cursor, Run, seats | A seat takes one unit and republishes the tail. Live units include suspended work. Completion and cancellation wake seats. | `K/work/mod.rs` | 290 |
| Partition, Stretch, Slot | Verify contiguous claims and delivery, settle once, count coverage. Slots also serialize makers and collect waiters. | `K/work/coverage.rs` | 200 |
| Await, Resume | Subscribe a continuation to all its inputs, park one explicitly, or leave a passive hint. | `K/work/reads.rs` | 160 |
| Ring, notify, Ask, ReaderQueue | Wake one armed seat or all, latch reader demand separately, count queued host calls until they start. | `K/work/ask.rs`, `scan/readers.rs` | 105 |
| Memory, Charge, Waiter | Each client may borrow for its own head and dependencies. Other work waits for a refund or local promotion. | `K/work/memory.rs` | 230 |
| Backing, Paid | Retain the physical allocation through slices. Compact survivors and attach credit at export. | `decode/{backing,prepare}.rs` | 245 |
| Read, Completion, Bytes | Return tokens to Scan, Gather, or Load. Only the scan view of shared parser bytes prolongs the loan. | `scan/host.rs`, `seam/mod.rs` | 185 |
| Link, Estimate | Fit transfer and startup, measure drain over busy time, count Scan and Gather flights. | `K/link.rs` | 195 |
| Reads, Driver, Flight | Scan and Gather queue weak needs, choose urgency, join, charge, and issue on pull. A dropped token returns demand. | `reads.rs` | 575 |
| live::Index | Find a whole paid extent through any surviving slice, even in a joined gap. | `reads/live.rs` | 80 |

## Scheduler, cost model, ranking, and aggregates

| Concept | Job and consumer | Where | Lines |
| --- | --- | --- | ---: |
| Program, Goal, Scheduler | Run a frontier or CPU turn. Front gates descriptions and strips, retry holds unfunded turns, output holds paid batches. | `execution.rs`, `S/mod.rs` | 830 |
| Path, mark, urgent | Identify the delivery head and transitive page dependencies allowed to borrow. | `S/memory.rs` | 130 |
| Window, cover, refill, stay | Limit speculative distance, estimate worker time per turn and landing, feed reads, and avoid needless role changes. | `S/mod.rs`, `S/io.rs` | 390 |
| Group, Catalog, Tables | Visit file roots, test resident claims, and track how far each generation has judged them. | `S/catalog.rs`, `S/plan.rs` | 605 |
| Column, PageData, Layout | Install page grids, share decoded arrays and evaluations, start stretches on the coarsest tested grid. | `execution/evaluation/{pages,mod}.rs` | 805 |
| File, Strip, Decision | File owns inputs, pages, and tables. Each strip tracks live rows, remaining tests, versions, pending error, and settlement. | `S/file.rs` | 905 |
| Maps, Bounds, Inputs | Index evidence by the strips that can use it and retire tables after the last user. | `S/file.rs`, `S/plan.rs`, `S/evidence.rs` | 605 |
| Question, Ledger, History, Purchase | Keep the first guess and samples by generation. A pending probe counts as a miss for competitors. Its last owner settles or returns the reservation. | `execution.rs`, `ledger.rs` | 165 |
| Price, Trip, Offer, companions | Charge transfer, shared CPU, and remaining wait. A companion can spend the exposed part of a trip. | `S/price.rs`, `S/io.rs` | 805 |
| Test, Order, rest | Price an ordered strip through delivery. Pay each input at first use. Compare advice, proofs, and refinements with that continuation. | `S/finish.rs` | 175 |
| Rank and output gates | Join prefix decisions, cut later reads, settle page users, recheck late advice, and separately order handoff. | `S/{decide,advice}.rs` | 560 |
| Visit, Order, Cut, Best, Ranking | Visit promising ranges first. Local winners tighten advice. Final merge determines payload rows and ties. | `S/{order,winners}.rs`, `execution/{topn,rank}.rs` | 800 |
| Spans, pieces, Seat | Split survivors at batch and page ends, price handoffs, assemble or reduce, retire after the last piece. | `S/reduce.rs` | 285 |
| AggRequest, Reduction | Identify specialized reductions and check which partials can be combined or reordered. | `plan/aggregate.rs` | 255 |
| ZoneFold, extrema | Check coverage and enclosing validity before merging exact statistics in row order. Attained bounds can eliminate later work. | `aggregate.rs`, `execution/evaluation/pages.rs` | 860 |
| AccumulatorSet, groups | Evaluate shared expressions and accumulate scalar and grouped partials per seat. | `kernel/agg.rs`, `kernel/group_by.rs` | 850 |
| Traffic, Records, Event, Stats | Read bills, seat-local totals, and optional operator counters for the host and cost feedback. | `scan/profile.rs`, `S/records.rs` | 225 |

## Gather, bind-time loading, and host adapters

| Concept | Job and consumer | Where | Lines |
| --- | --- | --- | ---: |
| Gather, Ready, Recent | Admit announced batches in order, queue blocks and publications, retain through the last interested batch, and retire on delivery or cancellation. | `gather/mod.rs` | 725 |
| Hit, Block, Delivery | Route physical lanes through files and deletes. Scatter by original ordinal, preserving repeats and reporting holes. | `gather/{block,output}.rs` | 1,030 |
| Load, Bind, Landed | A parser names missing inputs. Each host pull subtracts delivered and flying bytes, joins one range, and takes credit. Only started calls can wait. | `seam/load.rs` | 340 |
| Take, TakeBatch | Announce and cancel between calls to `next_batch`. The caller polls reads. Return Arrow rows and missing ordinals. | `scandal-next-datafusion/src/take.rs` | 180 |
| NextExec, PositionJoin, PositionGather | A scan can emit a named position. A bare inner address equality can feed Gather from one input. | `scandal-next-datafusion/src/exec/position.rs` | 220 |

## Workspace boundaries and lints

- **Separate DuckDB workspace:** the main Cargo workspace (Rust 2024, `rust-version = 1.95`) excludes `crates/scandal-duckdb`, which keeps its own `Cargo.lock` because it builds and links DuckDB.
- **Inward dependency boundary:** `.github/scripts/format-dependencies.sh` enforces that `scandal-next`, `scandal-next-core`, host adapters (`scandal-next-datafusion`, `scandal-duckdb-adapter`, `scandal-next-polars`), and table formats (`scandal-next-iceberg`, `scandal-next-delta`, `scandal-next-lance-table`) do not take normal dependencies on concrete file format readers.
- **Workspace lints:** `Cargo.toml` and `clippy.toml` deny `unwrap_used`, `expect_used`, `panic`, `clone_on_ref_ptr`, `redundant_clone`, `cast_possible_truncation`, `tests_outside_test_module`, `std::collections::{HashMap, HashSet}`, `std::sync::{Mutex, RwLock}`, `Result::and`, and `std::thread::available_parallelism`.
- **Slot, seat, and read-queue ownership:** in `K/work/coverage.rs` and `S/file.rs`, registering the first waiter on a `Slot` queues its maker under the slot lock (no orphan pending slots), `Worker::drop` disarms its seat and hands off consumed wakes before reuse, and read queues hold weak references so `LIMIT` revokes waits per page, proof, or directory without fake landings.

## Where a choice remains

- `File::offer` defers a speculative page spanning several strips if its bytes cost more than the trip it might hide. The last strip may still justify refinement.
- `Inputs::entries` offers dictionary entries alone only if the gap to the codes would split the read. Otherwise buying them first adds a trip.
- `File::pick` budgets the winner’s remaining wait and spare read slots for companions. Unopened files share the payload allowance. Charge a refinable page its entire transfer as possible waste, since even a survivor may need only a fraction. `Scheduler::ride` checks bytes and slots again because concurrent turns can spend the same slack.
- Gather’s `Work::cover` expands only to codec blocks wanted by announced users, within available credit. For freely selectable rows it takes the whole leaf only on full coverage. This limits retained decoded memory.

## Five concepts to leave for a second reading

These estimates describe the extra work we would expect if each feature were removed.

| Concept | Cost of doing without it |
| --- | --- |
| Keys, Search, Layer | Losing ordered search can turn a logarithmic lookup into a walk over all keys. |
| Advice with an integer lookup | A gap in the build keys can cost a read and an exact probe for every row in the zone. |
| Recipe, Store | Reopening a file pays again for parsing and fetching shared metadata. A cold scan gains nothing from reuse. |
| live::Index | An overlapping request under another address can repeat a transfer even while its bytes are live. |
| Recent in Gather | A block shared by N scattered batches can cost N decodes. Single visits cost the same. |
