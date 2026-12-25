# Scan engine design: formats describe, Scandal decides

A format converts its metadata into a `Plan`: what is in the file and what could be read. The scan decides what to read, when, and in what order. Everything a format supplies is a synchronous function. If a format needs I/O, a future, a cache, a schedule or the query phase, this design is missing something.

Crate: `crates/scandal-next`. It may call `scandal::kernel` and `scandal::compile`. It never uses `scandal::plan::Plan`, `scandal::scan`, `probe`, `merge` or `split`, and there are no adapters between the two engines.

## 1. Plan and cells

The types are in [plan.rs](../../crates/scandal-next/src/plan.rs). In outline:

```rust
pub struct Plan { rows, dtype, shape: Option<Shape>, evidence: Vec<Evidence>, refine: Option<Cell<Arc<Plan>>>, held: Vec<cell> }
pub enum Shape { Concat { row_ends, children }, Struct { fields, deletes: Option<Cell<RowSet>> }, Leaf(Leaf) }
pub struct Leaf { part, inputs, likely, codec }
pub trait Codec { fn open(part, inputs) -> Step<Opened>; fn decode(run: &[Piece]) -> ArrayRef; }
pub enum Step<T> { Ready(T, weight), More(Vec<Need>) }
pub enum Need { Bytes(Span), Value(cell) }
```

A format builds plans with `Plan::leaf`, `concat`, `structure` and `unopened`, and adds `with_evidence`, `with_refine` and `holding`. A row group with stored deletes uses `Plan::structure_with_deletes`. `Plan` and `Evidence` are `#[non_exhaustive]`, so a field or a kind of evidence can be added without breaking a format.

- **One calling convention.** Every format function declares its needs, runs when they are resident, and may answer `More`. It then runs again with all inputs so far.
- **A leaf is the smallest unit worth reading on its own.** Pages are children of a `Concat`, built on demand and never all at once.
- **`open` and `decode` are separate.** Opening (decompression) happens once per leaf. The scan holds the result, with its weight, for every batch that needs it. Decoding covers a run of leaves that share a codec in one call.
- **`refine` gives a deferred description a coarse alternative.** A Parquet column chunk is readable from the footer alone, and `refine` turns it into pages. The engine may read it as it is, refine first, or start both. A node with no shape can only be refined.
- **Evidence sits on the node it is about and covers its children**, so a rejected child is never built. Statistics of a column belong to the plan of the column. The struct above asks for those of all fields together, so a condition on two columns can use both. Evidence on columns with different page cuts composes by intersecting row sets.
- **The engine visits a child once.** `Children` may build a new plan on every call, so a format needs no table of what it has built. One visit serves the evidence of a field and the reading of it, all columns that go through a chunk of a struct, and both sides when a task splits. If the cut goes through a leaf, both sides get its slot before either is published. If it goes through a child that is not a plain leaf and that nobody has visited, the task isn't split there.
- **A cell is a recipe for one value, and its allocation is its identity.** Two cells are the same if `Arc::ptr_eq` says so. A format states bytes, never a name for what it makes of them: the same bytes can mean different things below different nodes. Two cells made for the same bytes are two values, parsed twice.
- **The node whose children share a value declares its cell** with `Plan::holding`: a column chunk its dictionary, a file the metadata of all its row groups. The value lives as long as somebody works below that node. Children then only name the cell. A node also holds the cells of its own evidence, refinement and deletes. The declaration says how long a value is kept and never causes a read.
- **Any other value** goes when its last user does, except that the scan keeps those it may be asked for again while there is room in `Config.memory`, and lets go of the least recently used first. Nothing is kept between scans.
- **The scan loads, waits and handles failure.** A failure goes to those who asked. Whoever asks next tries again, so an optional read that failed does not spoil a needed one.
- **A value may not need itself.** The scan fails such a value and lets go of it. A format that keeps answering `More`, or makes new cells without end, is not caught.
- **A value counts as long as anything keeps its bytes.** A value made of another one without a copy must hold the `Arc` it was given. The scan sees that the input is still referred to and counts it until it is not, once. So a weight leaves out what the value was given.
- **`likely`** names what will probably be asked for next, such as a dictionary page. It never obliges the engine, which reads it early only when that is cheaper than a possible extra round trip.
- Exclusively owned data pages are not cells.
- **Bytes are stated once.** A leaf that needs a shared value lists the cell and leaves the cell's bytes out of its own spans. Adjacent spans are read as one. `Stats.bytes_overlapping` counts bytes that two needs of one read name in different spans. It cannot see a second read of bytes that have already arrived.
- **A leaf is as large as its bytes and those of the values it takes.** Its weight holds only its own, because leaves share values. Wherever leaves are compared with a byte goal or with what is pending, the unread values count too, each once.
- **A leaf has one value per row of its node.** A field shorter than its parent is an error, not a panic.

- **Rows are addresses.** They are ordered, and dense only in a node whose count is known. A node above the struct level with no shape states an upper bound, and its refinement says how many rows it has. The addresses in between hold none. Below a struct every count is exact, because columns share rows. A refinement has the type of the node it refines.
- **A directory is a `Concat` of unopened files, each 2^40 addresses long.** `Directory::plan` builds it from the footer cells and the type of the table, and `Directory::locate` turns an address, such as `Batch.start`, into a file and a row. Statistics that a catalog keeps of files are a zone table on the directory whose row ends are `Directory::row_ends`. The scan reads a footer when it explores the file: at once for the head, and ahead of it as far as the lookahead reaches. Counts of unopened rows are estimates that only policy uses.

Nested lists and struct validity are added in M4. Parquet nested columns lower to a leaf in parent rows, because rows in the element domain of a page are not known until its levels are read.

## 2. Evidence lattice

For each region of rows a scan holds:

```rust
pub struct Knowledge {
    candidates: RowSet,                   // only shrinks
    proven: SmallVec<[(Fact, RowSet)]>,   // rows where a fact is known; only grows
}
```

A fact is that a condition holds, or that a field is not null. A condition is a filter conjunct, a dynamic filter, a TopK bound or stored-delete visibility. A row is output when it is a candidate and every required condition holds.

Dynamic filters and TopK bounds are **advisory**: the host checks them again. They can only remove candidates, are applied at whatever tightness is current, and never delay output.

Rules that make any order of work give the same answer:

1. A source returns rows proven false and rows proven true. Everything else is unknown. Both are permanent.
2. An advisory condition only tightens (the host guarantees it), so an excluded row stays excluded. It never proves true.
3. A candidates-only source (Bloom filter, truncated bounds) can prove false, never true.
4. SQL null counts as not true. A zone is proven true only if its inputs have no nulls.
5. A proof about a field inside a nullable struct drops its proven-true rows, and keeps its proven-false rows only if the condition rejects nulls. `s.a IS NULL` is true where `s` is null whatever the statistics of `a` say.
6. A condition that can fail on some values runs only on rows where every earlier written condition is proven true or has been evaluated true. It is never applied to a set of values.
7. Deletes must be resolved for every surviving row before output. Only a row-group struct carries deletes, in its own row coordinates. Formats translate file-wide sets to each group's rows and lift visibility stored with a column to the group. Encountering deletes below a struct field is an error. A scan applies resident deletes before choosing columns, even for an empty projection or a filter already proven by the parent.
8. A list's elements are a separate domain. Proofs cross it only by an explicit lift.
9. Every exclusion, whatever its source, is moved to root rows and clipped to its node in one place.

Evidence sources in a plan:

```rust
pub enum Evidence {
    Zones(Fn(&FieldPath) -> Option<Cell<ZoneTable>>),
    Values(Fn(&FieldPath) -> Option<Cell<ArrayRef>>),
}
```

Evidence is data about values. Formats never see a condition, and the core owns what a condition makes of the data. A path starts at the dtype of the node that holds the evidence: `[f]` for a field of a struct, empty for a column itself. Queries name only root fields until M4.

`ZoneTable` is columnar: bounds plus min, max, null count and exactness arrays. One pass over it decides all children of a node.

`Values` says that every value of the field in the node's rows, apart from null, is in the array. The array may hold more, such as a dictionary with entries that no row uses. `Condition::prove_values` applies it to conditions that read exactly this field and cannot fail:

- It filters the array. If the field may be null there, or a struct above it may be, it also evaluates the condition on one null.
- Nothing passes: false for all rows of the node. Everything passes: true for all of them, unless the condition is dynamic.
- A field has no null if its type says so, or if a zone table on the way down counted none. A missing count tells nothing.
- Entries that do not occur can hide a proof, never make one wrong.
- An array with more entries than there are candidate rows is not evaluated, because filtering the rows costs no more.

It is evaluated when the node is visited, not again when a dynamic condition tightens. Evidence that fails to load or to evaluate decides nothing.

## 3. The loop

```text
frontier --explore--> registered reads --issue--> in flight --arrive--> ready work --> output
```

All state belongs to the scan. A worker is a thread that calls `step`; it owns nothing between calls, so there is no stealing, handoff or lease.

```rust
pub struct Scan;                                              // Send + Sync, shared by workers
impl Scan {
    pub fn open(plan: Arc<Plan>, query: Query, config: Config) -> VortexResult<Scan>;
    pub fn step(&self, ctx: &mut ExecutionCtx) -> VortexResult<Progress>;  // Batch | Continue | Idle | Done
    pub fn take_reads(&self, max: usize) -> Vec<Read>;
    pub fn complete(&self, id: ReadId, result: VortexResult<ByteBuffer>);
    pub fn set_wake(&self, wake: Arc<dyn Fn(Wake) + Send + Sync>);         // Step | Reads
    pub fn set_resident(&self, lend: Arc<dyn Fn(Span) -> Option<ByteBuffer> + Send + Sync>);
    pub fn cancel(&self);
}
```

Advisory conditions are updated through the host's own dynamic expression; the scan notices a new generation. They may only tighten: each later predicate implies the one before. One without a value yet, or below anything but AND and OR, decides nothing.

`Idle` means that only a completed read or another worker can make progress. The host supplies a clock and a wake, which says why it was called:

- `Wake::Step`: one worker that saw `Idle` should step again. It is called once for each such worker.
- `Wake::Reads`: reads are queued. It is called when reads are registered, and again when `take_reads` leaves some behind, so a thread that takes fewer than there are cannot strand the rest.

A thread that finds nothing to do may always sleep until the next wake. Threads that both step and read may treat the two alike. A host with dedicated I/O threads sends each reason to its own kind.

A host that has some bytes in memory, such as a page cache or a mapped file, may lend them through `set_resident`. The function must neither block nor read. Lent bytes are never registered, are not runway and do not bound a batch. They still count against the memory limit. A host that instead answers `take_reads` from memory is correct too, but every read then takes the registry lock.

If a codec or parser panics, the scan closes, the other workers are woken, and their next step returns an error.

### Tasks

```rust
struct Task { at: u64, plan: Arc<Plan>, rows: Range<u64>, known: Knowledge, stage: Stage, waiting_on: u32 }
enum Stage { Explore, Filter, Project }
```

- **Explore** applies evidence and resident deletes, then peels one region off the front of the node and leaves one remainder task. It never expands all children. When it is claimed, a task over opened children keeps the first ones that fill a batch and leaves the others to the next worker, so workers explore side by side. Under a limit they do not, because that would read too much. A region becomes a set of `Filter` tasks when its demanded columns are readable. Those batches are cut together, so shared leaves are known in advance.
- When workers divide a struct, both tasks and their knowledge split at the same physical row. A gap in candidates does not move that boundary. If the cut cannot safely share a leaf, exploration continues on the whole remainder.
- Small regions are joined into one batch until it is full, by rows, by bytes to read, and by what opening it is expected to weigh against half of a worker's share of the memory. Nothing is joined before the first leaves have shown how much opening adds.
- **Filter** decodes the inputs of one condition for the surviving rows, narrows, and repeats with the best remaining condition.
- **Project** decodes the output columns for the survivors.
- Filter and project first wait until all of their bytes are here, and then open and decode one column at a time, while what was opened is still in cache.
- Before a batch waits, it compacts retained decoded columns to the surviving rows.
- Each stage works out its needs, registers those not resident, and runs again when they arrive.
- Only columns that are projected, or that an unproven condition needs, are opened.
- Batches are bounded by candidate rows and by their share of the leaves' bytes. They are cut on leaf boundaries where columns agree. Where they do not, an opened leaf is held until the last batch that needs it finishes.
- A leaf much larger than a batch is divided between several, on candidate rows. It is still read and opened once. Parts below 64K rows do not pay, because decoding has to skip what comes before them.
- **Cutting decode work does not cut reads.** All batches of a region register their reads together, so neighbouring pages coalesce whichever batch wants them. An exploring task past its byte goal still takes batches that add no bytes.

**A claimed task stays with its `step` call through every stage that needs no I/O.** Resident needs are satisfied in place. A task takes the scan lock at most twice per I/O wave, never per leaf. The lock section that ends a task also claims the next one, unless there is output to return or a read to issue. A worker whose exploring made a batch ready runs that batch next when output is unordered. It still owns nothing between calls.

### Slots and the registry

A slot is a cell or a leaf on its way to a value. It is its own monitor with four phases: idle, wanted, running, done. One lock section either claims it or subscribes to it, and the section that publishes a change wakes the waiters. A subscription is a guard, and dropping it is its event, so a slot that fails, or that nobody needs any more, cannot leave anybody waiting for it. Bytes that arrive are handed to the slots that asked, which hold them until they are opened. A walk over slots locks one at a time and hands everything it found to the registry and the shared sums at the end.

The registry holds only bytes that still have to travel, as runs of neighbours. The needs of a region are sorted and joined before the lock is taken. A run is as urgent as its most urgent member, and a later, more urgent use raises it.

- **Cancellation.** A run points at its slots weakly. Dropping a slot withdraws its bytes without the registry lock, and `take_reads` trims runs that have lost members. A read in flight holds its slots, so its bytes stay runway until it completes: they occupy the link whether anybody still wants them or not.
- **Idle check.** Queued runs and flights are counted by atomics. A run that is trimmed or issued is counted throughout, or a worker could take a scan that still waits for a read to be stuck.
- **Lock order.** Scan, registry, slot, table of cells. Usually at most one is held.

`Slot` and the registry have Loom models in `src/tests/models.rs`:

```text
CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg loom" cargo test --release -p scandal-next --features loom --lib loom_ -- --nocapture
```

Each prints how many interleavings it explored and fails if that is one. CI runs them, and checks in the log that they ran.

A task's position is the address of its first row. The scan keeps an ordered set of live positions. Ordered output delivers a batch when it is the smallest live position, so pruned regions need no tombstones.

### What a worker does next

1. **Runway is short:** explore the best frontier task.
2. **CPU work is ready:** run it, nearest to output first.
3. **Memory is available and speculation pays:** explore further.
4. Otherwise `Idle`. Idle with nothing registered or in flight is an error.

Runway is the bytes that some batch cannot do without and that are registered, in flight, or arrived but not decoded. Evidence and speculative reads are not runway, since they do not feed a worker. An exploring task counts its estimated yield from the moment it is claimed, so workers do not stampede.

```text
target = gain x min(CPU consumption rate, delivered bandwidth) x base latency
```

It is one number, clamped by memory. Base latency is the mean over reads issued with the least on the way, without their transfer time, so our own queueing does not inflate it. Delivered bandwidth is the most that any read has seen in its lifetime. `Config.link` is the host's estimate of both, which measurements replace. It is required, because no rule can know a slow link before the first read returns. `LinkEstimate::LOCAL_DISK` and `LinkEstimate::OBJECT_STORE` are presets for a host that has not measured its own. Consumption starts at 0.3 bytes per nanosecond and worker, until something has been consumed. The target is at least one region per worker, of at least 256 KB each. Reading further ahead than this only lengthens the queue and adds waste. Speculative reads use spare capacity: they are issued only when required reads leave the pipe short of the target.

The earliest live task may always proceed, so ordered output cannot deadlock. The budget is therefore soft by one task. It covers pending and opened bytes and the values of cells. Cells nobody is using give way when the next task needs the room.

### Issuing reads

Registering is not issuing. `take_reads` chooses at the last moment, in this order: required reads by position, optional evidence that was admitted, speculative reads. It coalesces with registered neighbours. A gap between them is read along if it is no larger than 64 KB and than what a round trip is worth, and if gaps stay within half of the read. Withdrawing an unissued read is free. A read belongs to the needs waiting on it and has the highest priority among them; its failure reaches only a consumer that requires it. When a dynamic condition tightens, unissued work is rechecked against resident evidence before it is issued.

### Frontier order

Ordered output explores by position. TopK explores by best possible bound. Otherwise by position, with regions already resident first.

## 4. Policy

The policy is staged and explicit. Costs are compared only within a stage.

| Stage | Decision | Rule |
|---|---|---|
| 1 | Resident evidence | Apply, unless the ledger shows it is not worth its CPU |
| 2 | Evidence that needs a read | Admit if expected bytes saved exceed the bytes it adds, and the round trip is hidden by runway or repaid. Bytes that the guarded leaves need anyway, directly or through a cell, add nothing, so a dictionary costs its round trip. All admitted reads go in one wave |
| 3 | Refine a coarse leaf | Same test as stage 2, using the fraction of the leaf still wanted |
| 4 | Deletes | Register as soon as a region reaches `Filter`; required before output |
| 5 | Exact filters | Order by work per rejected row |
| 6 | Output columns | Register with the filter reads as speculative when the share expected to be needed x the bytes one round trip is worth is at least the share expected not to be x the bytes at risk; otherwise wait. The same rule covers what a format calls likely |

A round trip is worth the latency times the lower of bandwidth and consumption, from the host's estimate at first and then as measured. So a fast local link rarely speculates and reads small gaps only, and a slow one does both. Before a filter has run, the share expected to be needed is one half, reduced by the share of rows that evidence has already excluded.

The **ledger** records, per evidence source kind, field and condition: rows tested, rows rejected, CPU time and bytes. It starts from a conservative prior, retries a source it has given up on at a decaying rate, and resets a dynamic condition when it tightens. Feedback from an earlier generation cannot consume the new generation’s retries. Zero-duration samples count for selectivity only. Sparse filters start with surviving rows until there are usable cost measurements. A shared table is charged once and credited for every condition it serves.

## 5. What a format writes

1. `open`: a `Cell<Arc<Plan>>` for the file.
2. Parsers for metadata found on the way.
3. A `Codec` per leaf kind.

A host writes: a loop calling `step`, a pump calling `take_reads` and `complete`, and a wake that reaches both.

## 6. Hard cases

**Parquet page index and dictionary.** The footer gives each column chunk as a leaf over its whole byte range, with row-group evidence on the parent `Concat`. `refine` needs the offset index and yields a `Concat` of page leaves. Page evidence is its own cell, needing the column index bytes and the offset index cell, so both are visible from the footer and travel in one wave when both are wanted. On object storage a small chunk is read whole. The whole-chunk leaf takes the dictionary as a value and the bytes after it, which are adjacent and travel in one read. If the footer does not locate the dictionary, the leaf's span covers it and there is no cell. A chunk whose pages are all dictionary-coded offers the dictionary as `Values` of the chunk. Dictionary codes are returned as such only for strings. Values of fixed width are expanded page by page. A page lists the dictionary cell in `likely`, or in `inputs` when the footer's encoding statistics are conclusive, so it travels with the first page.

**Zoned Vortex layout.** The layout tree maps directly: struct, chunked and flat become the matching shapes with on-demand children. A zoned layout becomes evidence on its child, whose `Cell<ZoneTable>` reads the stats table. Shared dictionary values are a cell the codec needs. Plugin layouts lower to these shapes or to a leaf with their own codec.

**Lance page.** Column metadata lists page buffers. A page is a leaf over its value buffer whose `refine` reads the chunk index and yields one leaf per run of chunks. The codec unpacks repetition and definition levels and calls Lance's public decompressors. A page dictionary is a cell.

**TopK that tightens mid-scan.** Registered and frontier tasks recheck resident zone evidence before they issue or explore. Reads in flight finish and count as waste.

**Ordered LIMIT.** The window starts small. The scan tracks rows certain to be output ahead of each position and stops exploring once they cover the limit.

## 7. Earned complexity checklist

Each item needs a test in the new engine before the old one is removed.

| Item | Milestone |
|---|---|
| Morsels cut on demanded pages; no page read or decoded twice | M1 |
| Lookahead under LIMIT and cancellation | M1 |
| Ordered delivery past pruned and empty regions | M1 |
| Head of line proceeds under any memory budget | M1 |
| Dynamic filter tightening during reads and between stages | M1 |
| Predicates that skip bad values: `a != 0 AND 1/a > 2` must not fail on reorder | M1 |
| Truncated bounds, host float order, NaN, signed zero, nullable ancestors | M1 |
| A node with a million children costs O(visited) | M1 |
| Credit follows buffers aliased by exported arrays | M2 |
| Retained values do not pin larger read buffers | M2 |
| Metadata reads coalesce; `take_reads` stays cheap with thousands of objects | M2 |
| Coalesced reads isolate a failed member; object revision checks; suffix reads | M2 |
| Unknown row counts and row addresses | M3 |
| Output batch size caps | M4 |
| Probe, merge and split replacements for whatever still has a host | M5 |
| Nested lists, deletes, aggregates answered from statistics | M4 |

## 8. Milestones and gates

| | Build | Gate |
|---|---|---|
| M0 | This document | Independent review finds no hard case the types cannot express |
| M1 | Plan, cells, lattice, loop, simulator with a toy paged format | Correct against an oracle over random cases. Adaptive lookahead within 15% of the best fixed window on every latency profile, without choosing it by hand, with bounded waste, including a saturated transport under a tightening filter. Resident scan at 1, 8 and 32 workers close to a direct decode |
| M2 | Parquet: flat columns, footer, page index, dictionary, filter and projection | Same rows as the current engine. Reads, bytes and instructions no worse on TPC-H Q1, Q6 and selective ClickBench scans. Unexplained failure stops the project |
| M3 | Vortex and DuckDB files | No change to core types beyond small additions |
| M4 | DataFusion behind a flag; nested data, deletes, aggregates, TopK | TPC-H and ClickBench no worse |
| M5 | Switch and delete the old engine | |

Simulator metrics: elapsed virtual time, worker time stalled on I/O, bytes fetched and never used, reads, peak memory.
