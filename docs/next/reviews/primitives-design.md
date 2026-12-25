# Keyed, scoped items and three frontiers, worked out

Read: `primitives.md`, `design.md`, `simplicity.md`, `DESIGN.md`, BOARD T4, T10, T12, T13, the eight core files, the Parquet reader, Vortex's `vortex-io/src/segments/{file,slot}.rs` and `read/driver.rs`, then the Lance round (`rounds/lance.md`) and `primitives-critique.md`. Nothing was built or run. Marks: **(M)** measured on the board, **(R)** read in code, **(G)** reasoned only.

## Verdict

**It holds in part. Build the half that moves decisions later; replace scope as a row range by handles.**

- **Right, and the real content:** today exploring decides everything: what is refined, what is reserved, and, because `take_reads` issues whatever is queued (R, `reads.rs:208`), what is read. The proposal's value is deciding at dispatch, with survivors known. T4's first wave of 4.6 MB on a link that holds 0.3 MB (M), T9's refinement excess, and Lance reading 2.9 MB for one string (M) are one fault.
- **Already true (R):** the three frontiers are `State.frontier`, `Inner.queue`, `State.ready`. Cells and leaves are one engine type, `Slot`. A lazy plan node is a cell (`refine`). Leaves are in no table.
- **Wrong:** scope as a row range; "a span of bytes is its own key"; scope as the cure for T10; one price for bridging and speculating; deleting `likely`, `MAX_GAP` and the retention list outright.
- **Not a saving in lines:** about 250 out, 330 in. Six concepts leave, five arrive.

## 1. Primitives

| Primitive | What it is |
|---|---|
| `Plan` | Rows, structure, evidence, and the items a node holds for its rows |
| `Item<T>` | A value made once from inputs: footer, index, zone table, dictionary, checked block, opened page, refined plan node, deletes |
| `Codec::decode` | Outside. Its result depends on the survivors and has one user. It may now ask for bytes (below) |
| Interest | A handle on an item, held by an exploring task or a batch, sure or not |
| Read, Task | Unchanged |

```rust
/// `object` is one revision of one object. The host makes every read conditional on it.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Key { pub object: u32, pub kind: u16, pub at: u64 }

pub struct Item<T> { inner: Arc<ItemInner>, value: PhantomData<fn() -> T> }
struct ItemInner {
    key: Option<Key>,                 // None: private to the node that names it, never looked up
    value: TypeId,
    shared: bool,                     // wanted outside any node that could hold it; the format cannot say by whom
    reuse: bool,                      // offer the value to the host's Store when it dies
    inputs: SmallVec<[Need; 2]>,
    maybe: SmallVec<[Need; 1]>,       // was `likely`
    parse: Arc<dyn Parse>,
    part: u32,
}
pub trait Parse: Send + Sync {
    fn parse(&self, part: u32, inputs: &Inputs, resume: Resume) -> VortexResult<Step<Value>>;
}
pub enum Need { Bytes(Span), Item(Arc<dyn AnyItem>) }
pub enum Step<T> { Ready(T, usize), More(More) }                    // More { needs, maybe, state }, design.md section 2
impl Plan { pub fn holding<T>(self, item: &Item<T>) -> Self; }      // scope: this node
pub struct Leaf { pub opened: Item<Opened>, pub codec: Arc<dyn Codec> }
pub trait Codec: Send + Sync {
    fn decode(&self, run: &[Piece], inputs: &Inputs, resume: Resume, ctx: &mut ExecutionCtx) -> VortexResult<Step<ArrayRef>>;
}
impl Inputs<'_> { pub fn value<T: Send + Sync + 'static>(&self, i: usize) -> VortexResult<Arc<T>>; }  // no panic
```

- **Metadata values, dictionaries, opened pages: one type.** `Codec::open` becomes the item's parser, as `(Arc<dyn Parse>, part)` and not a closure, so a page allocates nothing new and the slot still points at its plan node (R, `resolve.rs:23`). `Leaf` stays as the pair of an item and a decoder. The gain in the format API is small; this step is optional.
- **Bytes: not items.** A span is an input with no parser and no owner. Tabling every span is the registry T10 removed. A format makes a span an item only where it is shared and has work to do once (a DuckDB block and its checksum).
- **A lazy plan node: yes**, `refine: Option<Item<Arc<Plan>>>`. `Children` stays a plain function.
- **Decode: not an item, but it gets `Step`.** Lance blobs need reads that depend on decoded values of surviving rows. `open` does not see survivors and `decode` may not ask. An item cannot cover this: the read has one user, depends on the mask, and has no key worth sharing, which are the reasons decode is outside. So `decode` answers `More` and runs again, with its progress in `More.state` (D6: one convention). The batch holds what arrives. The same serves list elements after offsets (T8 decision 6 reads all of them) and DuckDB overflow strings (T12: 5,448 nodes explored before a filter ran). Three formats pay for it.
  - **Limit:** `decode` may name only bytes whose place is computed from values of the selected rows. Where there is a choice (whole page or index and run), the format declares both and the engine chooses (AGENTS rule 7).

### State of one item

Vortex's four (`registered`, `requested`, `in-flight`, `resolved`; `file.rs:76-89`) plus a death.

```text
           handle, not sure      a sure holder       take_reads        complete        claim          Ready
 Absent ------------------> Noted ------------> Wanted ----------> Flying -------> Here --------> Running --------> Live
                              | holders drop       | drop                            ^   More(needs)  |              |
                              v                    v                                 +----------------+              |
                            Absent               Noted or Absent        Failed: never stored, next asker starts over |
 Live --(last handle dropped)--> Dead --(reuse)--> host Store            Dead --(asked again)--> Absent, reload      |
 Live, `shared`, unheld ---(memory pressure, least recently used)--> Dead <------------------------------------------+
```

A read in `Flying` keeps its items and their bytes count until they land (T10 (M): otherwise a tightening top k reads 10% more). `Running` has one caller, so `More.state` needs no lock.

## 2. Keys

- **Who:** the host makes `object`; the format makes `kind` and `at` and owns the kinds of its objects. Derived values (deleted rows of one data file from one delete file) get their own kind and place.
- **Where unique:** within the object, so global through the host's id. Looked up only along the handles on the path from the root to the cursor, then the scan's table of `shared` items, then the host's `Store`. Private items have no key.
- **Types:** tables are keyed by `(Key, TypeId)`; the typed constructor is the only way to make a parser; a wrong type is an error. Same key and type is the same item; debug builds check the inputs agree.
- **Version (changed by the critique).** I had left the revision to the host's id, as design.md does. That is not enough once the engine reloads on purpose: "a reload is the same value" is true only if every read is conditional on the revision and a mismatch fails the scan. No field in `Key`, but a stated duty of `Read`, with the M2 item "object revision checks" as its test. Only finished values are shared between scans, never reads in flight (T0 B2).

## 3. Scope: a node and handles, not a row range

**The critique changed my mind here.** My first draft gave `Scope::Rows { before, rows }` and a heap of scope ends against the head position. Handles are exact, need no arithmetic, and need no rule for nested domains.

- **Scope is the node that declares the item** (`Plan::holding`): the chunk holds its dictionary and page index, the zoned layout its table, the file its footer. An item that no node declares belongs to the node that names it.
- **Lifetime is handles.** An exploring task holds the items of every node on its path, and its remainders clone them. A batch holds what it may use, sure or not. A batch drops a column's handles right after decoding it, as `Batch::column` does now. Dead is a count reaching zero.
- **"Every row in scope is done", with batches out of order:** no test. That is the point of counting.
- **Rows were the wrong measure (critique, accepted):** too long for a filter page whose rows live on, and for ordered output; no answer for deletes used by 50 scattered files; a map between domains for lists.
- **What handles miss:** a user who arrives after the explorer has left. Late refinement (section 4) is one, so a batch holds a handle on the index it may refine with.
- **Nested and list domains:** nothing to state. Elements fetched by `decode` are the batch's own.
- **DuckDB shared blocks:** `shared: true`, key the block id, in the scan's table, least recently used out first. That is today's `kept` list, shrunk to these. Exploring further ahead makes a second user likelier to arrive in time.
- **Memory pressure:** unheld `shared` items; then items only an explorer holds, farthest first; then arrived bytes of noted items, farthest first. **Never what a batch holds**: evicting it frees nothing and a reload makes a second copy (critique scenario 5). The limit is the larger of the configured one and what the first batch needs.
- **Wrong scope:** declared too low, a second read of the same value. Too high, a higher peak. Never a wrong row. `Stats.items_reloaded` and the simulator's "nothing parsed twice when there is room" catch the first.

## 4. The three frontiers

| | Holds | Stops when | Who runs it |
|---|---|---|---|
| Interest | Explore tasks; batches with handles | Noted bytes ahead reach about twice the target, or the frontier's own state its limit; it needs an item that is not here; a limit expects enough rows | Any worker in `step` |
| Dispatch | Queued runs with position and what their chance depends on; flights; the memory sum | In flight plus arrived-unopened reaches the target; memory is full (first batch exempt) | Whoever calls `take_reads`. A step never issues |
| Work | Ready, parked and finished tasks | Nothing is ready | Any worker in `step`, nearest output first |

- **Interest is per column and batch, never per page** (critique, accepted; 320,000 entries would cost more than the reads (G)). One entry per coarse leaf or run of leaves. Leaves are listed when dispatch picks the run. **Lent bytes are never noted.**
- **Exploring loses `Grant.allowed`, keeps `goal`**, or all workers explore at once. Memory is charged at dispatch. To avoid batches that each hold a filter column and wait for output memory: later stages first, earliest batch first, the first batch may exceed.
- **New wake:** `Wake::Reads` when memory frees while dispatch is held back. It needs a Loom model.
- **Frontier 1 waits on 2:** an explorer parks on an item with a sure handle at its own position. It lies behind every cut batch, so order by position gives "required before evidence" without a class.
- **Chance is computed at dispatch, about the rows that are left** (critique, accepted). The interest stores position and open conditions, not a number. `Ledger::useful` today multiplies its prior by the share that evidence kept, which is backwards (R).
- **Evidence withdraws** by dropping the batch and its handles; `take` trims runs with gone members and `check_unissued` rechecks queued work. Both exist and get teeth once dispatch is throttled.

**One rule, two prices** (critique, accepted: I had one). `wait` is a round trip in bytes, latency times the lower of bandwidth and consumption. `request` is what a request costs, a number from the host's link estimate; 64 KB today.

```text
seed:    the sure run nearest to output. While the link is short of its target, also the unsure run
         with the largest  chance x wait - (1 - chance) x len,  if positive and its chance has been observed.
extend:  over neighbour n behind a gap g  iff  chance_n x price_n >= (1 - chance_n) x len_n + g
         price_n = request if n is sure (it would go out in parallel), wait if not. Within MAX_READ and memory.
```

Classes, `speculate`, `has_spare` and the rule for `likely` fold into this. `MAX_GAP` does not vanish: it becomes `request`.

**Dependent reads.** A round trip per place that nothing yet names cannot be removed.

- *Footer, then index:* only the format's prior (`maybe`) or the host's `Store` helps. So `likely` survives, and `More` carries it.
- *Index, then page:* a coarse leaf and its refinement are **alternatives, chosen once per leaf** and recorded on the coarse slot, so batches that share a page never read both (critique, accepted). I drop "start both" as a default.
- *DuckDB chain:* the free list names every block, so they are noted at once and travel in one wave.

**Lance, and T9's refinement excess: does this fix it? The first cause yes, the second only in part.**

- *Cause 1, refining before the filter has run.* Output columns behind an open condition stay coarse and noted. The batch decides when its survivors are known, with the stage 3 test on real numbers: refine iff the bytes of runs not touched exceed the index plus a `wait` that nothing hides. Expected (G): one long string on the 100 us link about 0.1 MB, not 2.9; on the 30 ms link the whole page, 2.9 MB, which is right.
- *What it needs:* `Column::descend` stops refining columns that no open condition reads; a batch can walk a refined node for its rows (the shared `Visit::advance` of simplicity finding 5); the once-per-leaf choice above; the batch's handle on the index. It also stops reading offset indexes for batches that die.
- *Cause 2, speculation by column.* Per-run chance from rows left helps once a filter has reported. Before that the prior of one half reads everything. Fix: an unsure run cannot be a seed until the ledger has one observation for its conditions. Cost: one more round trip for the first batch of a filtered scan on a slow link. On a 30 ms link the rule will still read whole pages when their chance is real, because it prices bytes only as link time. If a host pays for bytes, that is a third price, and I would not add it unasked.
- Neither needs `Noted` as a state: the critique's "later stages ask when wanted" gives cause 1 too. `Noted` adds riding, per-run speculation and a home for bridged bytes.

## 5. Cost

**The bar (M, T10, after).** 1K groups and pages: 264 ms on one thread with reads, 252 lending; 62 and 32 ms on 32 threads; 1.4 to 2.7 us a leaf over direct decode. Per batch with reads: six registry sections and four to five scan sections. Lending: none in the registry. "14 to 45 times" is the number before T10.

- **Per page, one thread:** a page is private: no key, no table, no entry of its own. Expect no change (G). `scaling.rs` has no filter and no dictionary; add both.
- **Locks per batch, 32 threads:** registry and scan unchanged in count. One table section per `shared` key per exploring task.
- **Does scope tell who needs no shared table? Not as stated.** T10's cost was the byte registry, and leaves are private already. What handles do fix: `reads.cell()` takes the one `cells` lock for every leaf with a value input, so for every dictionary-coded page (R, `resolve.rs:151, 376, 509`). A handle on the path makes that one lookup per column and region. Unmeasured; the critique found it independently.

## 6. Deleted and added

Against 4,548 lines of core. Estimates.

| Out | Lines | In | Lines |
|---|---|---|---|
| `Cell` memo, weak pointer, identity by address | -40 | `Key`, `Item`, `Parse`, `Plan::holding` | +55 |
| `Source::{Cell, Leaf}`, `Codec::open`, `Leaf.{part, inputs, likely}` | -30 | Handles on `Visit`, lookup along the path | +40 |
| `Class`, `Urgency.class` | -20 | Sure count; chance at dispatch | +45 |
| `speculate` call sites, `has_spare`, the half-gap test | -20 | Rule and throttle in `take`, memory wake and order | +75 |
| `kept` for all cells, `touched`, `EVICT_LOOKS` | -30 | Late refinement in the batch, choice per leaf | +70 |
| `Grant.allowed`, `need`, `TooBig`, eviction in `admits`, reserve at cut | -50 | `decode` returning `Step` | +45 |
| Refining output columns in `descend`; `bytes_overlapping` | -30 | | |
| Readers' memo tables | -90 readers | `Store`, `Load` (design.md) | +150 |

**Not deleted, whatever the proposal says:** `likely`; `MAX_GAP` (now `request`); the LRU, for `shared` items; `Grant.goal`; a "sure" mark, since failures, runway and the first batch depend on it.

## 7. Migration, and the experiment

Each step passes the oracle (simulator and threads), the differential tests and the Loom models. The struct split (T13 problem 2) is outside this and should go first.

0. **The experiment below.** If it fails, do steps 1, 2, 5 and 6 only.
1. **Keys on `Cell`**; the revision duty on `Read`. Check: instructions on `hits_full.p` and `q1` within 1%.
2. **Handles.** `Plan::holding`; visits hold; `kept` only for `shared`. Check: `one` peak back near 33 MB (T9); `long` peak down with bytes still 713.6 MB; `scaling.rs` with a dictionary column.
3. **Chance for class**, registration gated as now. Check: reads and bytes equal on the 21 cases.
4. **Dispatch throttle; reserve at dispatch.** Check: `one_byte_of_memory_still_finishes`, the study, a Loom model for the wake.
5. **Late refinement.** Check: Lance `compare`, `hits_like.p`, `hits_phrase.p`, `hits_adv.p`.
6. **`decode` returns `Step`.** Check: blob pages; `long`, one row (25 ms and 133 M instructions now).
7. **Always note, per run; the rule moves into `take`.** Check: study; bridged bytes apart (D10).
8. Optional: a leaf is an item; bridged bytes kept until the explorer has passed them, found by containment (T12's 17%); `Store`.

**Cheapest experiment that could prove it wrong.** About 30 lines in the existing simulator: in `Reads::take`, stop issuing when bytes in flight plus arrived-unopened required bytes reach the target; in `admits`, explore while required bytes are under three times the target; ample memory, since cuts still reserve. Run the held-out study with a correct estimate, and the oracle.

- **Wrong if** the top k cells do not improve (NVMe 1.24, slow 1.08, object 0.97 (M, T4)) or a full-scan cell loses more than 0.05. Then the gap between noting and dispatching buys nothing, and steps 3, 4 and 7 put a control loop that took four rounds to tune at risk for no gain.
- **For late refinement, cheaper still:** in `Column::descend`, never refine a column that no open condition reads, and let the batch read it whole. Lance "one row, long string" on the 100 us link must not get worse than 2.9 MB, and the three Parquet cases must lose their 46 to 103 KB. That tests the half of step 5 that can only help; the batch-side walk is the rest.

## Answers to the critique

| Objection | Answer |
|---|---|
| Lifetimes by handles, not rows | **Accepted.** Section 3 is rewritten. It removes `Scope`, the heap and the domain question |
| Interest per page costs more than the reads | **Accepted.** I had one registry entry per run but a member per leaf. Coarse interest and late refinement make it per column and batch |
| Keys need the file's version | **Half.** No field: the object id is the revision. But the conditional read is a duty I had not stated, and reloading makes it matter |
| Bridging and speculating differ | **Accepted.** Two prices |
| Likelihood about what is left, at dispatch | **Accepted** |
| Coarse and refined are alternatives | **Accepted.** "Start both" is dropped |
| No new frontier; five changes | **Not accepted as the end state.** Changes 1 to 5 are my steps 1, 2, 4, 5 and part of 8. `Noted` stays behind the experiment: it is what lets dispatch widen a read on purpose and hold work while a bound tightens. If the experiment fails, the critique's version is the one to build |
| One type in the format API: no | **Mostly accepted.** Kept as an optional last step |

## Not done

No build, no test, no measurement. Line counts are guesses. I did not read `evidence.rs`, `known.rs`, `condition.rs`, the simulator's sources or the Lance reader's code, so what the study and `compare` can show rests on the board's and the round's descriptions.
