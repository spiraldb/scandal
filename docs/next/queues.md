# Queues, keyed work and declared formats: an architect's answer

**Build it as below.** One mechanism carries every read and every piece of decode work, a format writes only a
description, and exploring, I/O and decoding are stages with a queue each. "Est." means not measured yet.

| The owner's requirement (`owner.md`) | Where the design does it | What it costs |
| --- | --- | --- |
| Everything fetched or decoded has a key | One `Slot` for each read and each piece of work. Bytes and values have no other path | 3 to 9 slots a batch, 0.1 µs each (est.): 0.5% of a batch, 9% of a ten-row file |
| Formats work out keys and scopes, the engine drops by scope | A plan node is a scope. A cell or leaf names itself within its node. A scope goes when the output has passed its rows | A value may go early and be made again: time, never rows |
| Formats are fully declarative | `Plan` is data and five pure functions. No loop, ask, split, park, bound, stock or worker is visible | Two hidden lazy values become declared cells. One choice has no description yet (below) |
| Explore just enough to feed I/O, I/O just enough to feed work | Each stage supplies the next queue up to what its drain takes in its lead time | The rule is a placeholder |
| Workers choose by queue lengths and drain speeds | One formula for every stage, from counters that each worker writes once a packet | A choice is a packet stale, a wrong one costs a packet |
| Roles are steady, and I/O is one of them | Workers in proportion to each stage's cost times the throughput. Only the boundary worker changes | The referee decides. Handing over a ten-row file costs 38% (est.), so tiny work must stay with its worker |
| One lattice of evidence prunes rows, with costs | Evidence is data on a node. Judging it is keyed work, so its cost and yield are measured where it is asked | The lattice and its weights are not designed here: `evidence.rs` of scandal-next stays |
| Explicit states, no futures in the core | A slot is wanted, made or failed. A work is in one queue, one worker's turn or one slot's waiters | none |
| Mistakes are impossible to write | One token for each work, the engine runs the recipe, declared data is compared on every hit | One comparison for each first ask |
| Surprising results mean a wrong model | The single owner cost more for wider batches because one table served all. Here only its users touch a slot | To be shown by the floor |
| Common formats and queries first | The steady path is a batch of landed runs: its lines are counted under Contention | Retry, refusal and failure take locks and allocate |

## Concepts (12)
Plan, Cell, Leaf and Codec (the description; exist), Region (open rows; exists), Scope, Key, Slot (a piece of work,
its value, its waiters), Token (the right to run it), Stage, Worker, EventCount, Bank (exists). Gone: format
machines and steps, claims, read jobs, urgency, local queues.

## Types
```rust
// A format writes a description: today's `Plan` (crates/scandal-next/src/plan.rs) with keys. A node is a scope.
pub struct Plan { rows: u64, dtype: DType, shape: Shape, evidence: Vec<Evidence>, held: Vec<AnyCell> }
pub enum Shape { Concat(RowEnds, Children), Struct { fields: Children, validity, deletes }, Leaf(Leaf),
                 Unopened(Cell<Arc<Plan>>) }                             // legal cuts: row ends of children and leaves
pub struct Cell<T> { ordinal: u32, with: P, inputs: I, parse: fn(&P, Bound<I>) -> Step<T> }   // P: Eq. I: spans and cells
pub struct Leaf { codec: Arc<dyn Codec>, part: u32, inputs: I }
pub trait Codec: Eq { fn open(&self, part: u32, inputs: Bound<I>) -> Step<Opened>;
                      fn decode(&self, run: Run<Opened>) -> ArrayRef; }  // run: opened value, rows and mask of each leaf
pub enum Step<T> { Ready(T, Weight), More(I) }                           // more inputs, named from the bytes it saw
pub enum Evidence { Zones(Cell<ZoneTable>), Values(Cell<ArrayRef>) }
struct Key { kind: Kind, ordinal: u64, rows: Range<u64>, under: Option<SlotId> }  // the engine's from here on
enum Kind { Read, Parse, Open, Decode, Judge, Filter, Explore, Batch }
struct Scope { rows: Range<u64>, slots: Mutex<Slots>, inner: Mutex<Vec<Arc<Scope>>> }  // holds no reference upwards
struct Slot { key: Key, said: Said, attempt: u32, made: OnceLock<Result<Value, Error>>, wait: Mutex<Wait> }
// `Said`: what the description declared for the key (function, `with`, inputs). A file's scope also holds its reads.
struct Wait { recipe: Option<Recipe>, inputs: Vec<Arc<Slot>>, parked: Vec<Token> }    // all three emptied when made
enum Recipe { Read(Span), Parse(AnyCell), Open(Leaves), Decode(Leaves, Range<u64>), Judge(AnyCell, Range<u64>),
              Filter(Region), Explore(Region), Batch(Region) }
#[must_use] struct Token(Arc<Slot>);  // one for each slot, not Clone: its holder runs the work. Drop completes `Gone`
impl Scope { fn ask(&self, key: Key, said: Said, recipe: impl FnOnce() -> Recipe) -> (Arc<Slot>, Option<Token>); }
impl Slot  { fn park(&self, token: Token) -> Option<Token>;                      // back at once if this is made
             fn complete(&self, result: Result<Value, Error>) -> Vec<Token>; }   // a second time changes nothing
pub struct Stage { ring: Ring<Packet>, pushed: PerWorker<u64>, popped: PerWorker<u64>, busy_ns: PerWorker<u64> }
pub struct Scan { plan: Arc<Plan>, root: Arc<Scope>, explore: Stage, io: Stage, cpu: Stage, refused: Mutex<Vec<Token>>,
    landed: Ring<(Flight, Result<Bytes, Error>)>, output: Mutex<Output>, bank: Bank, sleep: EventCount,
    bounds: AtomicU64, end: OnceLock<Result<(), Error>> }
pub struct Worker { id: usize, role: Role, meter: Meter }   // holds no work between turns
// Scan::turn(&self, &mut Worker, now_ns, &mut dyn Device) -> Did | Idle(SleepKey) | Done never blocks.
```

## The worker's loop
```text
turn(w, now):                                     # Done once end is set
  stage = choose(w)                               # the rule of choice
  if none: key = sleep.prepare()                  # registered before the last look
           if end is set, a ring has a packet, something landed or the bank gave back: sleep.cancel(); retry
           return Idle(key)
  packet = ring(stage).pop()                      # a guard: what the turn leaves of it goes back to its ring
  for token in packet, until a packet of time is used:
    Explore: region = token's rows; if it was judged under older bounds: region.recheck()
             descend one node of the plan: children at legal cuts, evidence before data, filter before output
             each piece wanted now: (slot, new) = scope.ask(key, said, recipe); new tokens go to out[Io] or out[Cpu]
             then run(token)
    Io:      each landing: tokens = read.complete(bytes) -> out[Cpu]
             each Read by place: join the file's reads that cover its span; what none covers is a new flight
             bank.draw(len), on debt if the read's rows hold the watermark; refused -> `refused`, and go on
             device.submit(span, flight)          # the flight holds the read's token until it lands
    Cpu:     run(token)
  flush out[] to the rings; sleep.notify() if anybody sleeps; write the counters; return Did

run(token):                                       # the only way a work moves
  for input in its inputs, last first: if input is not made: if input.park(token) parked it: return
  if an input failed: finish(token, that error)
  else the engine calls the recipe on the inputs' values:              # a format's pure function is inside
         More(inputs) -> ask them, add them, run(token) again;  Ready(value) -> finish(token, value)
finish(token, result): slot.complete(result) -> out[Cpu]; a Batch, or a failure that rows need, to output.finish
  a Judge or Filter that leaves no row closes the region in the output, and its scope goes with it
```
A steady step reads its inputs' `made` (lines nobody writes any more), writes its own slot and its scope's lock,
and a ring once a packet. It allocates the item's scope with its slots in one piece, and the batch.

## The rule of choice (placeholder)
Three stages supply three queues and the host drains the fourth. **Stock** is what is in a queue and what is on
its way into it, each work counted once: reads known and not issued; reads in the air or landed and not run;
output the host can take and work in hand. **Drain** is the least capacity downstream, from busy time for a
packet: the workers over all that a packet costs them, the host over its time for one, the device once it
refuses. **Lead** is the time a supplier's packet takes to arrive. **Workers wanted by a stage = its cost of a
packet × (drain + (drain × (lead + packet time) − stock) / (lead + packet time))**, and only the worker on the
boundary of two stages changes role. Counters are each worker's own, written once a packet.
The referee (`/mnt/nvme/sn/referee`) judges this with three roles, stale counters, blocking and warm reads and
changing load. A first model (`examples/choice`: two roles, free reads, current counters) came within 2% of the
best fixed roles in 73 of 76 scans, weak evidence (`reviews/codex-choice.md`). Expected, not established: start,
supply twice the drain until a lead is known; end, workers move downstream; stalled device, nothing more is
issued; resident, one packet of cover; selective filter, more explorers; top k, the waste is at most the stocks.

## Does parking at one key remove the lost wake?
Yes for work, by three facts the types carry. (1) `park` and `complete` are one critical section of the slot: a
token is parked only if the slot is not made, and making it takes the parked. (2) Every unmade slot has exactly
one token, which is in a ring, in a turn, on a flight or parked at one unmade input. It cannot be cloned, a
turn's guard returns what it did not run, and its `Drop` completes the slot as `Gone`, so the parked ask again.
(3) Inputs form no cycle: a cell is built from its input cells. So an unmade slot leads through unmade inputs to
a token that a worker or the device will move. Parking at the last unmade input costs about log n wakes for n
inputs, and asking again is a load each. Nothing waits for a bundle: a dictionary is made when its own bytes
land. A proof or a failure acts on rows when it arrives, so nobody is woken to see it. Two waits have their own
rule: a thread with nothing to do (one `EventCount`, the one thing to model in Loom) and work the bank refused.

## What a format writes
```rust
// Parquet. Row groups are children of the file, chunks are fields of a group, pages are leaves of a chunk.
let file   = Plan::unopened(rows_at_most, dtype, Cell::read(0, Tail { object }, tail, Footer::plan));  // More if short
let page   = Cell::read(0, DictPage { codec }, span(meta.dictionary), Dictionary::decompress);
let dict   = Cell::read(1, Values { physical, dtype }, page.clone(), Dictionary::values);    // the lookup form is cell 2
let index  = Cell::read(3, Column { leaf }, (span(offsets), span(columns)), PageIndex::parse);
let chunk  = Plan::concat(dtype, page_ends, Children::new(|p| Plan::leaf(rows(p), pages.leaf(p, (span(page(p)), lookup)))))
    .holding(&page).with_evidence(Evidence::zones(index.zones())).with_evidence(Evidence::values(dict));
let zones = Cell::read(0, Zoned { zone_len, stats }, segment(layout.zones), ZoneTable::parse);
let zoned = Plan::concat(dtype, ends, Children::new(child)).holding(&zones).with_evidence(Evidence::zones(zones)); // Vortex
// Lance. A page is a node whose leaves, the mini-block chunks, are known from its metadata buffer.
let page = Plan::unopened(rows, dtype, Cell::read(0, Mini { encoding }, span(meta_buffer), MiniBlocks::plan));
```
- **Callbacks, and what each may see.** `Children` (what its node captured when parsed; returns a plan),
  `Cell::parse` (`with` and its bound inputs), `Codec::open` (the same), `Codec::decode` (opened values, rows,
  masks), `Evidence` by field path (returns a cell). None sees the query, bounds, stocks, workers or time.
- **Hidden work becomes declared.** `chunk.rs:64`: a chunk without page index is `unopened`; its refinement walks
  the page headers into page leaves over the bytes it holds, and decompressing a page is that leaf's `open`.
  `dictionary.rs:24-25`: the page, its values and its lookup form are three cells, and a leaf names the one it needs.
- **Not expressible yet.** A leaf that can give codes with a dictionary or plain values offers two alternatives,
  and the choice is the engine's. Today's `Plan` has no alternative but `refine`. It needs a shape, not a callback.
- **A wrong key.** A scope is a node found by its path, so nobody names it. On every hit the slot's `Said` must
  equal the asker's, or the scan ends with both printed. `parse` is a plain function of `with` and its bound
  inputs, so equal `Said` makes equal values. `rounds/audit.md` compares rows with slots, without, and dropped.
- **Under a selection.** The engine's key for a decode is the leaves, the rows and `under`: the slot that made
  the mask. The mask is that slot's value and the decode's input, so one key cannot meet two masks. Another mask
  over the same rows is another key. What is shared across masks is the opened run, which has none.
- **Unit.** The engine cuts a column into runs of leaves of about a batch, at legal cuts, the same for every
  asker. A run inside one region lives in that region's scope, by index: one read, one decode. A piece that
  crosses a cut lives in the node above, where both sides find it. A million 1K pages are 60,000 runs, held only
  while in the stocks. A first ask is a lock and a slot in the scope's allocation, 0.1 µs (est.); later, a load.
- **Bytes.** A read's key is object revision and range, in the file's scope, written by the I/O stage alone. A
  span that reads in the air or held cover is joined, and only the rest is read. Its slot holds bytes weakly.
- **Scope and `Region`.** `output.finish` consumes a region, the only way rows close. The watermark is the
  smallest undelivered row, and the output drops the scopes it has passed. An ask outside a scope's rows is
  refused. Under pressure a made slot is replaced by its next attempt; so is a failed one that is asked again.

## Contention
Lines written for a batch in steady state with separate I/O workers. "All": ring ends and the output's lock, once
a packet. "Handed": slots, the region's scope, the file's reads, written by one worker and then the next. "Scope":
a lock that one node's batches share. Prices by `lines` at 32 threads: 160, 80, 215 ns. At 64 only "all" rises.
```text
shape   private µs | slots  all  handed  scope | µs (est.)  % of private | single owner at 32, measured
Large      133     |   6    1.0    23      0   |    2.6         2.0      | 10 to 18 µs held
Small      185     |   3    1.0    11      0   |    1.3         0.7      | 10 to 17
Dict       133     |   7    1.0    23      4   |    3.6         2.7      | 18 to 33
More       135     |   9    1.6    40      0   |    4.4         3.2      | not measured
Files      5.5     |   5   0.03     0      0   |    0.5          9       | a worker keeps its files and reads them itself
Files      5.5     |   5    0.1    20      0   |    2.1         38       | handed to I/O workers
```

## Ordered output, limits, memory, failure, the end
- **Order.** `finish` puts a packet's ranges into a map by first row. `next` hands out the range at the watermark
  and removes empty ones at once. Unordered scans hand out any range and keep the map for the watermark.
- **Limit and end.** The scan ends when the limit is delivered; exploring stops when the rows before it cover the
  limit. `end` is set once, the `EventCount` wakes all, and dropping the scan drops rings, scopes and tokens.
- **Memory.** The bank is drawn when a read is issued and when a value is made; the charge lives in the value.
  A work whose rows hold the watermark draws on debt, so the head's whole chain is admitted whoever asked first.
- **Failure.** Retrying is asking again: a new attempt replaces the slot. A failure that rows need is finished at
  those rows, so it is delivered in its turn and never if a limit ends the scan before it.

## The defect families and the rulings
- **A.** 1 to 5: nothing is published outside a slot's section and no event is counted. 6 to 11: one
  `EventCount`. 12 can still be written by a host whose woken thread does not run. 13 remains as one empty wake.
- **C.** 36 to 40, 46, 47: no urgency or optional state is stored. 33, 41, 43, 44: proofs and failures act on rows
  on arrival. 37, 48: an attempt is a new slot, read alone. 42 and 45 are the engine's descent and remain.
- **D.** 49, 50, 69, 70: no urgency. 51 to 53: bounds are rechecked by each work. 59 to 62: nothing is registered
  that could stay behind. 64 to 68: a second asker finds the slot. 54, 55: time, bounded by the stocks.
- **K.** 239 to 243, 248 to 250: no watchers, counts or inboxes. 244 to 247: no epoch of eligibility. 251: debt
  goes by the rows of the work, and refused work stands aside.
- **L.** 252, 253: one lock at a time, and a slot's section calls nothing. 254 to 257: the waiter is a token.
  258: attempts. 259: one charge for one value. 260: holding is `Arc`. 261, 262: each work is judged when it runs.
- **Rulings.** 1: a worker holds no work between turns. 2: `refused`, and debt by rows. 3: a work waits for its
  own inputs only. 4: register, then look. 5: the engine calls the recipe, and no API takes a value. 6: a split is
  `Region::split`, and both halves ask the same keys. 7: smallest undelivered row. 8: no reference to a parent.

## What stays, and who sees what
Of `scandal-next-core`: the bank's memory, debt and charges; the scripts, every-order driver and random scans, run
against `Scan::turn`; and the owner as oracle, which must agree on rows and failures. A format author writes a
`Plan`. A host makes the scan with a bank and a device, calls `turn`, parks on `Idle`, feeds `landed`, pulls `next`.

## The experiment that could refute it, and the order
`examples/floor`: scopes, slots and tokens for every read and piece of work, rings of packets, the file's reads
and the output map, behind the shapes and raw control of `examples/lock` in `quiet.sh` sessions, roles fixed by
hand. **Refuted if at 32 workers with a device thread it keeps under 95% on Large, Small, Dict or More, or under
90% on resident Files.** Then: (1) that floor; (2) the referee's rule in it; (3) `Scope`, `Slot`, `Token` and
`turn` as the sans-IO core under the scripts and the oracle; (4) the descent over `Plan`; (5) Parquet; (6) hosts.
