# Lookups, shuffled reads and late materialization

| Use | Verdict after the large regressions | Why |
|---|---|---|
| Index returns keys | **Now.** Add ordered lookup to the scan. | Even when the set reads fewer bytes, a million keys can cost seconds just to test bounds. |
| Index returns positions | **Now.** Take root offsets first. Let a format supply its own address. | On Parquet 32 clustered positions take one read after open. |
| Shuffled training | **Now.** Gather several announced batches together. | On Vortex, grouping 64 batches cut 32,729 column decodes to 640. |
| Wide Top-N | Keep DuckDB's optimizer and price the DataFusion rewrite. | Q23 reads 434 → 224 MB. At k=1,024 it costs 120 MB extra. |
| Payload after joins | Later, for costly values with locality. | The star join keeps 0.16% but needs all 636 pages. |
| SQL semi and anti | Keep live semi filters. Add exact exclusion later. | Semi reads 4.48 vs 4.53 MB for SortedProbe. Literal exclusion already saves 8 MB on anti. |
| SQL index nested loop | Wait for a provider and a repeated outer input. | The cost of finding the addresses is missing from these lookups. |

## What the index caller pays

[Run details and shuffle results](rounds/lookup.md). Cells give **decimal MB / reads / CPU ms / wall ms** after open. Each row gives medians from three alternating rounds in one session. P is Parquet, V is Vortex. Remote adds 30 ms per read.
Both files have 10,485,760 rows ordered by even Int64 key. Fetch an Int32 payload. Cursor builds an IN list or takes positions for just the hits. SortedProbe knows the order. Full reads key and payload through Cursor and merges on the host.

| Keys | Cursor set | Positions | SortedProbe | Full |
|---|---:|---:|---:|---:|
| P local 32 clustered | 0.10/3/2/2 | 0.08/1/0.7/0.7 | 1.44/54/22/22 | 59.61/10/416/416 |
| P remote 1,024 uniform, half missing | 59.02/41/458/682 | 46.40/33/79/159 | 58.09/76/297/357 | 59.61/10/383/411 |
| P local 32,768 clustered | 0.22/3/222/222 | 0.16/1/1.5/1.5 | 1.68/56/27/27 | 59.61/10/404/404 |
| P remote 1M clustered | 6.34/7/9918/10040 | 4.56/3/32/119 | 8.48/10/221/341 | 59.61/10/398/433 |
| V local 1M uniform | 41.96/100/9022/9024 | 41.95/40/196/196 | 41.96/120/180/180 | 41.96/79/119/119 |

With 1,024 uniform string keys, half missing, local Parquet took 108 MB and 1,051 CPU ms with the set, 106 MB and 599 ms with SortedProbe. For a million uniform integer keys, half missing, one run took 33.70 vs 0.52 CPU seconds.

**Fix the repeated proof first.** [The zone test](../../crates/scandal-next/src/condition/truth.rs) folds every literal for each interval. [The scan](../../crates/scandal-next/src/lattice/device/plan.rs) can ask again as evidence arrives.
The first three controls below use uniform keys with half missing. Figures are median CPU ms at 32, 1,024, 32,768 and 1M keys. They isolate costs and do not sum to scan time.
- Making and compiling the expression took 0.19 / 0.52 / 10.6 / 373. Preparing its lookup took 0.06 / 0.10 / 1.5 / 63. These integers use sorted search when sparse and a bitmap when dense. There is no hash table to build here.
- Proving against ten zones took 0.07 / 1.03 / 31.6 / 1,413. Ten lower bounds on sorted keys took under 0.04 ms even at 1M. They answer just the overlap question.
- Testing all 10.49M plain values took 62 / 127 / 208 / 28. Counting by galloping took 0.13 / 1.8 / 16 / 26 and by linear merge 17 / 18 / 18 / 33. A prepared dense set is competitive once values are in hand.
- With 32 keys the local Parquet set sent 20,480 key rows to decode when clustered and 3,596,288 when uniform. Reading and exporting the whole key alone cost 12.34 MB and 278 CPU ms. Searching after decode cannot save that work.
- Vortex sent all 10.49M even clustered, yet the whole sequence key cost just 8,636 bytes and 9 ms to export. At high coverage compare against a plain scan. Even gathering known positions can lose.

## Design

### What goes in and what comes back

Bind once to a table identity and immutable snapshot (manifest version or snapshot ID, schema, deletes and object revisions). Standalone files need a pinned revision and the same root layout.
One request carries a batch number, input ordinals, typed columns, projection and residual. Its tag selects the address owner or names the key fields and equality.
- **Where is this row?** An address identifies at most one row. A root u64 offset is the default address and needs no declaration. It is physical, before filtering and deletes, and may fall in a directory hole.
- **Which rows equal this key?** A typed predicate may find zero, one or many visible rows. A primary key survives a rewrite but can be deleted or reused. Rebind it in the target snapshot. Its value alone certifies neither row identity nor index coverage.
- **Key with a hint.** For unique keys only, try the address if its revision still belongs to the target snapshot. Check bounds, visibility and key equality. If stale, deleted or unequal, fall back to key search in the target snapshot. Propagate required I/O errors.
  Try hints only when saved searches exceed validation and the extra round on failure. **Leave hints out first.** A current exact index already supplies addresses, and a rewritten file rules out all its hints together.

**Format contract.** Declare named, non-null address fields and types on the node that owns them. Supply two pure batch recipes. Emit from local rows. Resolve to a child and local rows, optionally supplying the spans and decoding inputs for a shortcut.
Both use ordinary typed cells for missing directories or indexes. Return `Step::More` as for any refinement. No I/O or policy. An address must resolve to the same row for every projection. The default needs neither recipe.
- A table prefixes its file fields, routes to the child, then passes the suffix unchanged. Each level validates its own version, bounds and membership. Different child schemas need a tag and framed suffix. The child never interprets the prefix.
- Compare and hash canonical tuples within a binding. Collapse aliases again by resolved row. Group by actual block per column, then order reads by object revision and span. Opaque addresses need no total order.
- A persistent index records owner, snapshot, object revisions, schema ID and version, encoding and size bounds. Reject unknown versions, stale physical requests and invalid ranges. Only trust extents authenticated by the owner or checked against its plan.
- Store fixed widths or lengths. Three u32 fields instead of one u64 cost 4 MB more per million addresses before compression, also carried through a sort. A sorted index must name its comparator. Process-local file numbers expire.

| Owner | What the address can buy |
|---|---|
| Parquet | Row group, page and offset need page boundaries. Pages differ by column. To bypass a cold footer and page index, carry the row base, byte extent and decode context for each needed column, including any dictionary reference. |
| Vortex | Chunk and offset still need the layout and segment locations. A chunk may also belong to just one column. Keep the layout. |
| DuckDB file | Row group, vector and lane still need segment, validity and overflow maps. Keep the group directory. |
| Lance | Fragment and offset name a physical row through the manifest. [Stable IDs](https://lance.org/guide/row_ids/) survive compaction where enabled. A validated blob file, offset and length can bypass the descriptor column. This locates a value only. Check visibility on its row. |
| Iceberg | File path and position already match position deletes. Resolve through the snapshot. [v3 lineage](https://iceberg.apache.org/spec/#row-lineage) supplies logical `_row_id` where assigned. Inherited ranges or stored IDs need translation or search after rewrites. |

With equivalent directories retained, group, chunk, fragment and file coordinates save **0 bytes and 0 trips** over root offsets. In one Parquet trace the 730-byte payload offset index was inside the 65,536-byte open. The 32 clustered hits needed one 81,955-byte read.
Cold, count only metadata actually skipped and one round per exposed level. A blob extent saves up to one descriptor block and one round. File paths can skip a file directory lookup. Stable IDs act like unique keys, paying for the current map or a search.

Emit these fields as ordinary projected columns. DuckDB's [adapter](../../crates/scandal-duckdb/adapter/cpp/table_scan.cpp) advertises a UBIGINT row number. Its [multi-file function](../../crates/scandal-duckdb/cpp/table_function.cpp) names file index and row number.
Expose every field and type through `get_virtual_columns` and list their IDs in `get_row_id_columns`. The optimizer carries them through the narrow sort and semi joins to the same bound function. Only push complete tuples as exact. Independent IN lists need the join recheck.
DataFusion's [Top-K](../../crates/scandal-next-datafusion/src/exec/topk.rs) carries one UInt64. Keep it while the binding suffices. Generalize the projected fields and `fetch_rows` input together. Gather in winner order and fail on a lost winner.

### Ordered keys belong in the scan

Give the scan a complete immutable key vector and ordinals for duplicates. Validate order once or sort. Keep typed buffers. Return matching ordinals alongside the row mask or project keys to recover them.
For an ascending key list find the first key at least the zone minimum. Reject the zone if no such key exists or it exceeds the inclusive maximum. Pass the overlapping slice to children. Use independent bounds for unordered or overlapping zones.
On monotone pages gallop past maxima below the next key, or past keys below the next minimum. Double the step then binary search the bracket. Keep ties across pages. Row ends locate rows. Value bounds exclude keys.
Declare trusted order once at the plan node for each sorted run. Name leading fields, direction, null placement and comparator. Keep zones and page ends on their existing nodes. Bounds work even without order and cannot certify order within a block.
For compatible order, gallop through sparse decoded keys or merge dense streams. Take every equal row across runs. Check all components after pruning on a prefix. Use ordinary membership if unordered. Disable unsafe proofs on incompatible collation, floats or null semantics.
Later a codec could declare a pure search from sorted keys and one compressed block to equal row ranges. Declare its inputs and estimated work. An unknown result leaves ordinary tests available. The codec cannot see the query or initiate I/O.
In the same evidence lattice each Stretch weighs finer bounds, index reads, encoded search and row tests by remaining reads and CPU saved against trips and measured work. Keep ordinary sets for tiny lists with good pruning or cheap dense membership.

A separate sorted driver needs a run iterator and two advancing positions, over blocks and keys. Within one run it can seek across gaps logarithmically, merge in at most K plus visited rows and append one position per hit. Feed completed blocks straight to gather.
It must handle equal runs, visibility, residuals and payload dependencies. Estimate 800–1,300 lines plus gather. The scan adds an order declaration and one test, 400–700 lines. It can use the same comparisons, paying a mask per stretch and a fresh lower bound when work splits.
Choose the scan. Fixing the expensive proof also helps unordered scans. Reconsider if a driver that seeks directly to the next matching block still saves substantial traversal CPU against the corrected scan on sparse multi-file runs.

### An index inside a scan

Today [SecondaryIndex](../../crates/scandal/src/plan/evidence.rs) on [Plan::Indexed](../../crates/scandal/src/plan/mod.rs) can return child-local positions. Declare indexed fields, supported comparisons, coverage, version, dependencies, answer type and cost at that node. Allow keys too.
The core matches a conjunct and prices lookup plus address resolution or key search against scanning current candidates. An external lookup supplies demand. An internal lookup competes with other tests and never creates output multiplicity.
Resolve either through the same lookup, then intersect root candidates. A complete superset rules out rows outside it. Recheck hits. Exact also proves the conjunct on hits if translation preserves precisely those rows. A nonunique key can lose that guarantee.
Partial coverage cannot reject elsewhere. Stale or failed optional evidence means unknown. A stale external index must refresh or fail. External supersets must supply a recheck. Always apply deletes and remaining filters in safe error order before returning rows.

### Should random access have a driver?

**Separate driver.** For positions known to be visible it needs only a batch with output slots, a block with waiting (batch, ordinal, lane) triples and a queue of ready blocks. It has no frontier, selectivity model or evidence to weigh.
Resolve and bucket by column block. Subscribe once, pull missing bytes, decode the union of lanes, scatter and release. Deliver the head when complete. Expect one insertion and one copy per requested value plus ordering distinct ranges.
Direct byte extents need no scan once visibility is settled. For general plans share traversal of refinements, validity and dictionaries. Hand unresolved visibility and residuals to a scan. Estimate 600–1,000 lines plus shared code.

**Scan.** Sort R admitted positions once with ordinals, pass the distinct union to `Query.rows`. Scatter by `Batch.rows`. O(R log R) comparisons, one map entry per request, a mask per visited span, a lookup per hit and a copy per delivered value.
This adds an ordinal map and a batch queue, about 300–500 lines. Cursor already walks the plan. A scan per batch could share Slots for bytes but repeats planning. Disjoint masks cannot reuse each other’s partial decodes.
**Choose bounded unions first.** The Vortex scan already decodes each touched block once. Direct buckets could avoid sorting rows and deliver the first batch sooner. The strongest case is sparse fixed-width vectors.
For 64 batches native Lance take won locally. At 30 ms the scan won with 5,519 reads against 47,467. [Lance](../../crates/scandal-next-lance/src/full_zip.rs) already knows the stride. Declare row boundaries once. At read time weigh extra bytes against saved requests.

### How much to read ahead

Keep the **request stream** open on one pinned plan. Admit only compatible projections, predicates and bindings into the same scan. Announced batches lend addresses under credit and count as demand. Return credit on release. End input explicitly.
Seal a union before applying evidence. Later requests can need rows already rejected. An open scan could append independent batches, but needs fresh facts, page coverage and completion for each arrival. That amounts to several scans behind one frontier.
Start with the oldest batch. Use known block overlaps to weigh saved reads and decoding against extra storage, scatter and delay. Also look ahead when ready queues would empty before refill. Use measured arrival and drain rates. Never wait to fill a window.
- Copy future lanes into compact outputs when cheaper than retaining whole blocks. Across scans let one Slot serve identical reads, opens or decodes. Keep the format-declared scope alive through its last announced user. Never read to fill a cache.
- A full block serves subsets. A masked result serves only covered lanes. New lanes after a take need a new result. Never widen claimed work. Drop a block at its last user. Evict reproducible, unpinned work under pressure and reissue later.
- Deliver by batch then input ordinal. Send every hit in root order to each duplicate ordinal. Empty ranges and a miss bit distinguish absent, deleted or filtered rows from null values. SQL semi deduplicates by row. Anti needs a complete build and null rules.
- Charge announced inputs, maps, masks, scratch, backing buffers and queued or exported results to the host bank. Reserve dependencies and output for the oldest batch before admitting more. Split batches, stream fanout in order or reject an indivisible item over the cap.
- Cancel by detaching a batch and skipping its place in delivery order. Drop wants with no users. Finish or return in-flight reads. Keep charges through the last alias. Tag completions by generation so late results cannot reach a reused batch number.

### Shared implementation and host contract

**Shared library.** All drivers use one description of the file. Share Plan, typed cells, refinements, ends, address mapping, decode recipes, selection, gather, the memory bank, link estimate, keyed Slots and the read service including wakes, errors and cancellation.
`scandal-next-core` already has Memory, Charge, Slot, Ask and Link. [Scope](../../crates/scandal-next/src/lattice/device/scope.rs) and [Wants and Flight](../../crates/scandal-next/src/lattice/device/io.rs) still name scan operations and Device.
A second engine would extract input resolution and decode from [pages](../../crates/scandal-next/src/lattice/cursor/pages.rs), joining, credit and landing from Device. Replace rank cutoffs and `Resume<Op>` there with subscriber liveness, priority and wake. Estimate 500–900 lines moved or changed.
Formats declare idempotency keys and scopes. Within a binding, key bytes by named object revision and range. Key values by recipe and version, inputs, type, coordinates, selection and applied visibility. Without stable identity share only in the declaring plan.
Lend resident bytes through a nonblocking host lookup like `Config.resident`. Hold their backing charge. Today's scan-local cell identity alone cannot connect independent opens.

**Conventions only.** Each driver decides when work is ready and how to queue it and deliver results. Hosts poll for work and supply storage, clock, memory limits and workers. Scandal spawns nothing. Keep roles steady and adjust from queue lengths and drain rates.
`more_reads` gives Scandal's count within host limits. A host calls `next_read` when ready to start. Only then drop unwanted spans, join neighbours and charge the whole read including gaps. No outbox. Fetch ahead if needed. Decode projections only when the segment is decided.
Arm wakes before checking for work. Wake on completion, release and cancellation. Retry returned reads still needed. Required errors end dependent work and wake its waiters. Share only successes. No global lock.

### Build order and test

1. Add the bounded queue, unions and gather for root offsets and existing equality. Then add sorted bounds and merge within a block. Estimate 700–1,200 production lines for both callers, excluding tests. Measure exposing exact fixed-width cuts next.
2. Add typed address fields and resolution with a real second owner (250–450 lines plus host bindings). Add priced internal indexes with the first useful provider (300–500). Share Slots across unions only if repeats remain expensive.
3. Leave out persistent caches, hints, vector search, SQL nested loops, streaming anti, merging sorted inputs and new encodings. Keep gallop kernels pure. Require a measured saving before adding encoded search.

Use one generator for files, permutations, requests, updates and poll schedules. Compare every result with a visible full scan joined to the original ordinals. Vary duplicate boundaries, missing and null keys, composite order, deletes, residuals, compaction and lying hints.
Include overlapping pages, stale and partial indexes, out-of-order completions, cancellation during shared reads, errors and tight credit. Assert progress, exact charge release and one maker per live key. Model the last subscriber racing a landing in Loom.

**The strongest objection is latency.** A union scan may plan a whole file and hold many results before one sparse batch can leave. Race it against direct buckets on a full epoch with identical row cuts, recipes, host and memory limits. Delay announcements and stall delivery.
Measure first batch, tail stalls, rows/s, bytes, reads, decode calls, CPU and peak credit. Switch if direct buckets consistently feed the consumer faster or meet a latency or memory bound the scan misses at equal physical work.

## Earlier SQL and library evidence

Earlier fixtures and results in `/mnt/nvme/sn/bench/probes`. Ohm release, LTO off, 16 codegen units. The 30 ms simulator ran at 100 MiB/s. One exposed round cost 3.15 MB.
DataFusion (DF) at 74649608d used Cursor with eight workers unless marked. Local reads and CPU through collection are medians of three after warm-up. Remote includes open, one sample after warm-up.
DuckDB used the joined14 Ohm Cursor binary and adapter counters. The SQL oracle used DuckDB CLI 1.5.2.

### Top-N

[ClickBench Q23](rounds/rowfetch.md), zero-based, filters URL and sorts by EventTime then WatchID. DF on 10M hits, 105 columns, Parquet, ten winners, same answers with the rewrite disabled and enabled.
The wide query falls from 434.19 to 223.61 MB and 3.40 to 1.72 CPU s. Deferring just RegionID saves 1.25 of 150.42 MB, less than a remote round.
At k=1,024 all 646 matches return. Reads rise 864.59 → 984.71 MB and CPU 6.43 → 7.12 s. At 8,192 the default skips the rewrite. Forcing it costs the same extra 120 MB.
There is no offset index here. Excluding URL and the two sort keys leaves 665 MB. Ten winners need 64 MB in 8 groups and 646 need 629 MB in 77. DF retains two keys and fetches 103 columns, including URL again.
At 30 ms, Q23 falls from 410 GETs / 455 MB to 217 / 225. Narrow saves only 1.42 MB. Four shards (`multiscan`) fall from 313 / 631 to 143 / 255, including 16.4 MB of overlapping ranges.
DF's shared `TopKRule<NextExec>` rewrites eligible sorts with a positive fetch through 1,024 and at least four deferred columns. DuckDB v2 owns the row-ID semi join, default `late_materialization_max_rows=50`.
DuckDB (`duckpair`, threshold 0 vs 50, same connection, three alternating pairs) Q23 falls 414 → 218 MB and 3.37 → 1.85 CPU s. Deferring just RegionID increases reads from 130 to 152 MB and CPU from 1.10 to 1.23 s. DuckDB checks across settings covered row counts only.

Both gates are fixed. The lattice prices optional work inside a scan. DF should compare measured widths, expected distinct winning blocks, early pruning, decode and sort work against planning, gather and exposed reads.
DF starts again on the same table, pinned objects and first footer. DuckDB keeps the snapshot, root and statistics. Both plan again and can reread other footers. Neither inherits byte and decode slots.

### What remains after live join filters

TPC-H SF1 Parquet. Compare payload decode rows (`join.csv`) with distinct final survivors (`oracle.sql`), estimated touched pages plus dictionaries and unindexed chunks (`pages.out`) and one-worker position reads after open (`position.csv`).
T5 needed only 7,243 of 910,519 price and discount rows yet touched all 34.23 MB. T7 and T8 also needed all those bytes. T18's 57 orders still cost 9.24 of 11.21 MB.
T17 needed 587 of 6,088 prices. We estimated 30.10 of 31.59 MB and read 31.55 MB. T19 estimated 22.55 of 34.23 MB and read 30.95 MB.
The star join already selects exactly the right fact rows. The 9,760 survivors need all 636 comment and price pages, 86.47 MB before gaps.
The same count at the file start takes five reads, 0.77 MB and 5 CPU ms. Scattered it costs 86–108 MB and one measured pass took 480 CPU ms.
Removing the whole star payload saves at most 592 CPU ms (`pair.csv`) before transport and gather. DF would need identity through repartition, null extension and fanout. DuckDB’s extension cannot rewrite the join tree.

### Semi and anti

`sorted.sql` uses the optimizer bench keys as VALUES and a price tie-breaker. 16 of 32 keys exist in SF1, 73 lines across eight of 49 groups. Both old plans declare ascending order. The only old rule switched is `SortedProbeJoinRule`. Cursor gets the same file without the declaration.
The same SQL returned matching results in each arm. Each cell gives **local MB / CPU ms** followed by **remote GETs / MB**. Cursor also pays a HEAD. Old plans know the size.

| Join | Old hash | Old sorted probe | Cursor |
|---|---:|---:|---:|
| Semi Parquet | 4.48 / 58 · 21 / 5.35 | 4.53 / 44 · 23 / 5.40 | 4.48 / 48 · 31 / 5.23 |
| Semi Vortex | 4.77 / 30 · 17 / 4.96 | 4.77 / 29 · 17 / 4.96 | 5.07 / 24 · 54 / 13.58 |
| Anti Parquet | 41.72 / 322 · 99 / 41.72 | 32.56 / 198 · 62 / 32.63 | 41.29 / 367 · 100 / 41.29 |
| Anti Vortex | 28.44 / 179 · 41 / 28.64 | 19.64 / 78 · 18 / 19.83 | 28.44 / 180 · 22 / 28.44 |

Disabling DF's live join filter raises Cursor Parquet semi to 41.29 MB and 372 CPU ms. Zone bounds help even without a sort declaration.
**Investigate Vortex scan pruning first.** Cursor decoded 46 key blocks remotely vs nine locally. Even a static list (`vlist`) reads all 46. Both old plans read the same number of bytes, so the sorted operator cannot explain the gap.

Anti projects COUNT and SUM(price). NOT EXISTS agrees with NOT IN here. Positive advice would drop the rows anti must keep. Exact exclusion can pass disjoint groups without decoding unprojected keys (8.02 of 9.60 MB), then test overlaps. All 31.59 MB of price remains.
Literal `NOT IN` gets Cursor to 33.27 MB locally and remotely. The old DF rule needs one equijoin on an ordered scan with no residual. TPC-H often needs other keys or filters.

### Small repeated requests

`waves.rs` used 6M sorted unique keys. One worker projected key, ship date and discount. `same.sql` gave Cursor the identical one or 32 keys.
Cursor including open took 6 / 138 local reads, 0.36 / 2.80 MB and 9 / 66 CPU ms. At 30 ms it took 6 / 99 GETs and 0.36 / 5.76 MB.
After a 0.52 MB open RandomProbe by sorted primary key read 17.55 / 17.62 MB, about the entire key column, for either batch size.
Ten Zipf waves of 32 on Parquet fell from 117.0 to 64.6 MB with a 6 + 2 MiB cache. CPU stayed near 1.8 s. With identical repeats and 24 + 2 MiB, seven warm waves took zero GETs but 1.15 local CPU s.
One or 32 positions via Cursor took 6 / 114 reads, 0.13 / 2.73 MB and 2 / 33 CPU ms after open. Repeats read the same bytes.
`wavepos` asked for 1,000 positions per wave from 56 hot blocks with bursts in waves four and eight. At 30 ms cache cut seven warm waves from 400 to 14 GETs on Parquet and 319 to two on Vortex.
The [19× headline](../BENCHMARKS.md) compares six bursts plus misses with a full scan. Its 727/733 skipped counts key blocks. [Refreshed semi counts](../benchmarks-data.js) show 5.5/5.5 MiB Parquet and 5.2/5.2 Vortex.
