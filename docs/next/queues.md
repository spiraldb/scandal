# Queues, keyed work and declared formats: the core to build

**Build it as below.** Every read and every piece of decode work is a keyed entry in the block of its scope, and
there is no other path for bytes or values. A format writes a description. Exploring, I/O, landing and decoding
are stages with a queue each. Numbers are from `examples/floor` (`rounds/floor.md`), quiet machine, time on cores.

## Against `owner.md`, line by line
| The owner's requirement | Where the design does it | What it costs |
| --- | --- | --- |
| Everything fetched or decoded has a key | An entry for each read and each piece of work, in the `Block` of its scope | 3.2 µs of a 140 µs batch at 16 workers, 8.1 at 32. **The 95% bar is missed at 32 workers with a device: 91.6% (Large) to 76.9% (105 columns)**, see Measured |
| Formats work out keys and scopes, the engine drops by scope | A plan node is a scope and a declaration in it is a key. A block goes when the output has passed its rows and nobody holds it | A value may go early and be made again: time, never rows |
| Formats are fully declarative | `Plan` is data and pure recipes. No loop, ask, split, park, bound, stock, worker or choice is visible to one | `ngates/sn-forms` removes what today's readers still decide or hide |
| Explore just enough to feed I/O, I/O just enough to feed work | A stage supplies the queue it feeds between a low and a high mark, both in time that queue still covers (D61) | D61's two weak spots are judged on this core, step 4 |
| Workers choose by queue lengths and drain speeds | Cover = stock over drain, from counters each worker writes once a packet | A choice is a packet stale |
| Roles are steady, and I/O is one of them | A worker keeps its role until the queue it feeds is at its high mark, then takes the queue furthest below its low mark. I/O and landing are roles | Without keys the stages already lose 6% (Large) to 10% (More) at 32 workers with a device, none when resident |
| One lattice of evidence, weighted by return on cost | `Lattice::next` says *what* to ask for a region (D56, D59). Each ask is keyed work, so price and yield are measured where it runs. The marks say *how much* | The lattice is trunk's `region/`, not designed here |
| A projection segment starts when the lattice covers it | The frontier asks for an output segment only for rows the lattice has decided | With a filter that keeps nearly all rows on slow storage, output waits for the filter's round trip (D57.3) |
| A dictionary column is a plan node | `Shape::Dict { codes, values }`. Values are a plan with a block of their own, shared by every `Dict` that names them | none |
| Expressions are split along the plan | Each part is keyed work in the block of the node it runs on (D58). A table over a dictionary is built in keyed ranges of entries (D62) | Designed in `reviews/codex-push.md` |
| Hosts hand over output expressions, aggregates and unnest | `Query::emit` is the shipped `Emit` (D60), split like a filter | Hosts keep their rules, `Query::projection` goes |
| Explicit states, no futures in the core | An entry is unmade (it counts its unmade inputs), running, made or failed. A token is in one ring, in one turn or seated | none |
| Mistakes are impossible to write | Key and recipe come from one declaration. Only a token runs and publishes. Selections are immutable keyed values. Rows close by consuming a `Region` | One comparison of keys for each ask |
| Surprising results mean a wrong model | The floor's first timings were void, an inlined loop moved results 2 to 5%, and my pipeline's device hand-over cost 4 µs a read | All three found before a number was believed |
| Common formats and queries first | The steady path of a batch: 1 allocation, 13 locks, 1 wake (318 entries: 221 locks, 2 wakes) | Retry, refusal and failure take locks and allocate |

**Taken where the owner's words leave it open** (the simpler choice each time): a scope is a plan node, and formats
never write a key's value; memory is freed by scope and, under pressure, from entries nobody holds, with no other
cache policy; a chain cheaper than a packet (1 ms) that nobody else could do a part of is one piece of work; a row is
named by its position in the root plan of the pinned revision; values are not shared between scans; a dictionary
table is per batch or whole, never of the used entries only (D62); no two locks are held together; two scans share
only the bank.

## Types, and who owns each
```rust
// crates/scandal-next/src/plan.rs. Written by a format, immutable, shared by Arc. A node is a scope.
pub struct Plan { node: NodeId, rows: u64, dtype: DType, shape: Shape, evidence: Vec<Evidence> }
pub enum Shape { Concat(RowEnds, Children), Struct { fields: Children, validity: Option<Arc<Plan>>, deletes: Option<Arc<Plan>> },
                 Leaf(Leaf), Dict { codes: Arc<Plan>, values: Arc<Plan> }, List { offsets: Arc<Plan>, elements: Arc<Plan> },
                 Unopened(Cell<Arc<Plan>>) }                  // legal cuts: row ends of children and leaves
pub struct Decl { node: NodeId, index: u32 }                  // private fields. Made only by `node.cell` and `node.leaf`
pub struct Cell<T> { decl: Decl, inputs: Inputs, parse: Recipe<T> }          // Recipe: pure, sees its bound inputs only
pub struct Leaf { open: Cell<Opened>, decode: Decode }       // decode(&Opened, rows, &Selection) -> ArrayRef
pub enum Step<T> { Ready(T, Weight), More(Vec<Span>) }        // more bytes only, named from the bytes it saw
pub struct Evidence { covers: RowRuns, cost: Cost, facts: Cell<Facts> }      // any node, none or several
// crates/scandal-next/src/query.rs. Written by a host.
pub struct Query { filter: Option<BoundExpression>, emit: Emit, ordered: bool, wanted: Wanted, rows: Option<RowRuns> }
pub struct Batch { rows: RowRuns, values: ArrayRef }          // rows: positions in the root plan of what it holds
// crates/scandal-next-core/src/block.rs. A block is owned by its scope: an Arc, freed with its last holder.
struct Key { decl: Decl, rows: Range<u64>, under: SelectionId }             // a read: object, revision, bytes
struct Entry { key: Key, state: AtomicU16, made: OnceLock<Result<Value, Error>> }   // state is written under `wait`
struct Block<E: ?Sized = [Entry]> { wait: Mutex<Wait>, entries: E }         // one allocation, laid out from the plan
struct Wait { seat: Option<Box<Turn>>, ready: u16, waiters: Vec<(u16, Weak<Block>, u16)> }
struct Handle { block: Arc<Block>, at: u16 }                  // pins a value while its holder may use it
#[must_use] struct Token { block: Arc<Block>, turn: Box<Turn> }             // one for each block, not Clone
struct Turn { region: Option<Region>, facts: Facts, ran: Vec<(u16, Result<Value, Error>)> }   // token holder only
struct Selection { id: SelectionId, rows: RowRuns }           // immutable. A shrink makes another, with another id
struct Region { rows: RowRuns, above: Vec<Handle> }           // consumed by `split` and by `Output::finish`
impl Token { fn split(self, at: u64) -> (Token, Token); }     // two new blocks; both hold handles into the old one
// reads.rs, stage.rs, scan.rs
struct Reads { revision: Revision, extents: BTreeMap<u64, (u64, Handle)> }  // of one object. Extents never overlap
struct Stage<T> { ring: Mutex<VecDeque<Vec<T>>>, pushed: PerWorker<u64>, popped: PerWorker<u64>, busy_ns: PerWorker<u64> }
pub struct Scan { plan: Arc<Plan>, query: Query, frontier: Mutex<Frontier>, io: Stage<Handle>, landed: Stage<Landing>,
    cpu: Stage<Token>, reads: Mutex<HashMap<Object, Reads>>, refused: Mutex<Vec<Handle>>, output: Mutex<Output>,
    bound: Mutex<(Generation, Bound)>, prices: Prices, link: Link, bank: Arc<Mutex<Bank>>, sleep: EventCount }
impl Scan { pub fn turn(&self, w: &mut Worker, now_ns: u64, dev: &mut dyn Device) -> Turned;   // Did | Idle(SleepKey) | Done
            pub fn land(&self, read: ReadId, bytes: Result<Bytes, Error>, now_ns: u64);        // into `landed`
            pub fn next(&self) -> Option<Result<Batch, Error>>;  pub fn tighten(&self, bound: Bound); }
pub trait Device { fn submit(&mut self, reads: &[Read]); }   // one call for a packet's reads
```
`Lattice::next(&Region, &Facts, &Prices) -> Ask` is the only way from the lattice to the queues, and `Ask` is
`Evidence(Decl) | Conjunct(Id) | Output(RowRuns) | Nothing`. `Stage` knows marks and counters and no row. `Prices`
(D59) and `Link` (latency, bandwidth) are atomics, written by the worker that ran the work or processed the landing.

## Locks, and what each protects
| Lock | Protects | Taken |
| --- | --- | --- |
| `Block::wait` | the seat, the count of ready entries, every entry's state and count of unmade inputs, the waiters | twice a round of `run`, once a landing. A made value is read through `OnceLock` without it |
| a stage's `ring` | its packets | once a packet pushed, once popped |
| `Scan::reads` | which extents of an object are held or in flight | by workers in the I/O role only, once for a packet's reads |
| `Scan::frontier` | the cursor in the plan and the window | `try_lock` by a worker that chose to explore |
| `Scan::output` | finished ranges by first row, the watermark, the open regions | once a packet by `finish`, by the host's `next` |
| `Scan::refused`, `Scan::bound` | reads the bank refused; the bound and its generation | rare; read once a turn |
| the bank | memory, debt, charges (today's `Bank`) | once for a packet's reads, once for a turn's values |

No lock is held while another is taken, while a recipe runs or while the device is called. An ask across blocks adds
one to its own count, registers at each input under that input's lock (or finds it made) and takes the one off last.
`EventCount` is two atomics: the host parks on the `SleepKey` and is told whom to wake by `turn` and `land`.

## Transitions
```text
entry   unmade(n) -n inputs made-> ready -claimed in a section by the token-> running -next section-> made | failed
        running -More(spans)-> unmade(new reads)        failed: every user that requires it fails in the same section,
        a read: ready -Io: rows still open, covered or new extents, bank-> in flight | refused -credit, new asker or
        watermark-> in flight -Landed-> made, whoever waits     a user for which it is optional reads "unknown"
token   in a ring -pop-> in a turn -nothing ready-> seated -something made ready, in that section-> in a ring (once)
region  open -split-> two regions | -finish(batch, no rows, or a failure rows need)-> closed. Both consume it
block   held by a region, handles or waiters -output passed its rows and the last holder went-> freed, bank credited
worker  supplies a queue -it is at its high mark or the input is blocked-> the eligible queue furthest below its low
        mark | none below -> Idle(key), registered before the last look
scan    Done exactly when no rows are left open. Nothing stores it.
```
- **`turn`**: choose a stage; pop a packet (what a turn leaves of it goes back to its ring); run it; push what
  came out in packets; `sleep.notify()` if anybody sleeps; write the counters.
- **Frontier**: the next rows inside the window become a region (rows outside `Query::rows` close at once). Its
  entries are laid out in one block, inputs found by position with keys compared, and the token runs. After each
  round it asks `Lattice::next` while the read queue is below its high mark.
- **Io**: a read is issued only if rows that ask for it are open. Covering extents become counted inputs, the rest
  new extents; one bank draw (on debt if a block that waits holds the watermark) and one `submit` for the packet.
- **Landed**: a landing makes exactly its extent. Users in its block count down in that section, waiters in other
  blocks after it. Bytes nobody waits for stay in their block until it goes.
- **Cpu** (`run`): section: make what the last round ran, count down users, claim all that is ready, or seat the
  token. Outside: call the recipes. A piece longer than a packet with legal cuts is divided if the cpu queue is
  below its low mark, else left whole (dividing costs 5% at one worker).

Why no wake is lost: seating a token and making something ready are one section, there is one token for a block,
and inputs form no cycle (a declaration names earlier declarations of its node, nodes above it, and bytes). A
join of 105 inputs is one queueing of its block in any order of arrival.

## What a format writes
```rust
let file   = Plan::unopened(rows_at_most, dtype, node.cell(tail, Footer::plan));                 // More if short
let values = Plan::leaf(entries, node.leaf(span(meta.dictionary), Dictionary::open, Dictionary::values));
let codes  = Plan::concat(dtype, page_ends, Children::new(|p| Plan::leaf(rows(p), pages.leaf(span(page(p))))));
let chunk  = Plan::dict(codes, values).with_evidence(zones_of(node.cell(span(columns), ColumnIndex::parse)));
```
`Children`, `Cell::parse`, `Leaf::open` and `Leaf::decode` see what their node captured, their bound inputs,
rows and a selection, and never the query, bounds, stocks, workers, time or another format (`rounds/forms.md` of
`ngates/sn-forms`). `unopened` leaves coarse or fine to the engine; `More` is for bytes unknowable before.

## The nine rulings, the engine rules and D59 to D62
1. **One declaration.** `node.cell` and `node.leaf` give key and recipe together; a result is made only by `run`.
2. **`Plan::Dict`**, no forms. `unopened` keeps coarse reading and refinement as the engine's two choices.
3. **Selections** from evidence, deletes, a bound or `Query::rows` have ids that are part of every key under them.
   A judgement's key holds its bound condition and the bound's generation.
4. **Reads** are extents of a pinned revision; a span is covered by held and flying extents and cut at their edges
   for the rest; the asker binds slices when all are made. Handles pin; only unheld entries are evicted.
5. **Anchored.** An opening's key names its leaves. `Token::split` gives both halves a handle before either is queued.
6. **No `Gone`.** Work whose rows closed is not run and goes with its block.
7. **Failures** travel counted required edges in the section that fails; optional ones read "unknown".
8. **Landings** are a stage and need no other work. `refused` is tried again on credit, a new asker, the watermark.
9. **Demand** is checked at issue and at settlement, rows close once, the end is "no rows left".
- **Engine rules**: divide by the cpu queue's low mark (above); a round trip is priced at `Link` latency ×
  bandwidth, and how fast workers consume sizes the read-ahead (the marks) and nothing else; a measured rate
  replaces its prior only after enough bytes or time (`Link`, `Prices`); unwatched bytes stay in their scope.
- **D59, D60**: `Prices` learns what each kind of ask paid and released; `Lattice::next` asks nothing whose return
  is below 1. `Emit` is in `Query`. **D61**: the worker's transition above. **D62**: an expression over a
  dictionary's values is keyed by ranges of entries of about a packet in the values' block, built by any worker,
  and offered once the selected rows still to come reach the entries; otherwise it runs per batch.
- **Late columns (D47)** inside a scan are the rule of eligibility: output is read under the final selection. Across
  operators (DuckDB's row-id join) two things carry it, both above: `Query::rows`, a set of rows to fetch, is the
  scan's first selection, so only their pages are explored, read and decoded; `Batch::rows` names each row by its
  position in the root plan, which costs nothing, and the host makes the row-id column from it. The first scan
  emits positions with a projection of nothing, the second gets them back as `Query::rows`.

## Measured (`rounds/floor.md`; kept = private work / all time on cores, keyed and (unkeyed); others busy on 0.1
to 0.4 of 32 cores, on 1.5 to 2.0 for the file lines)
```text
                     32 workers, device, split   32 resident   16 on one node, resident   entries locks wakes
Large  140 µs            91.6 (94.2)             94.5 (99.9)        97.8 (100)                 6     13    1
Dict                     88.8 (94.7)             93.8 (100)         97.2 (100)                 7     22    1.1
More                     84.1 (89.5)             93.3 (99.7)        96.9 (100)                 9     21    3
Wide   105 columns       76.9 (93.8)             90.9 (99.2)        94.2 (99.4)              318    221    2
ten-row resident file as five entries 82.9 (97.9), as one piece 92.0 (99.3): 0.52 µs a file, 3 entries, 2 locks
```
One block for each key instead: 2,216 locks, 317 wakes, 1,306 allocations a 105-column batch. Open a region 377 ns
(23 ns an entry), a landing that readies work 48 ns, a hit 49 ns; with 32 threads each costs 1.5 to 2 times that.
Files handed to I/O workers keep 73% at 181 a packet and 4% at 1. A third session (tables of reads, window) is pending.

## The order to build in, and the check each step must pass
The judge is `ngates/sn-rules` (merge it first): 15 trials for 12 rules, and only `tests/scenarios/contracts/present*`
knows the core. That bridge is written anew on `Scan::turn` in step 1: a test `Plan` whose recipes log, a `Device`
that records, `turn` and `land` in any order. Its log needs nothing else (read, not yet run). A trial whose step is
not built is listed as pending, never passed. Each step ends with the trials of all earlier steps green at 20,000 seeds.
1. `block.rs`, `token.rs`, `region.rs`, a `turn` with one ring: **Collision, Repeat, Shrink, Page, Join** (rules 1, 2,
   3, 11) and `value_orders`.
2. `reads.rs`, the Io and Landed stages, the bank: **Overlap, Abandon, Retry, Last, Close, Leave, Pressure** (1, 5 to 9).
3. `scan.rs`: output, failures, limits, `EventCount` under Loom: **Failure** (4), and today's `demand`, `failure`,
   `wait`, `memory`, `hardest` and `random` scenarios on the new world with `SCENARIO_CASES=20000`.
4. `stage.rs` with D61 and division: **Divide** (10); then `examples/floor` on this core against the bars.
5. `Shape::Dict`, `List` and the ranges of D62: **Dictionary** (12).
6. The frontier with trunk's lattice, `Query::rows` and `Batch::rows`: the lattice's property test, and rule 13 below.
7. Parquet from `ngates/sn-forms`, then the hosts with `Emit`.

Missing in the judge: (13) no read for an output column for rows the lattice has not decided; (14) a round trip
is priced at latency × bandwidth; (15) a measured rate replaces its prior only after enough bytes or time; (16) a
scan of `Query::rows` reads no page without one of them, and every batch names its rows.

## What moves over unchanged
- `scandal-next-core`: `bank.rs` (memory, slots, debt, charges) and `ids.rs` (`Span`, `ScanId`, `Who`). The owner,
  its table, filing, issue, settle, answers and audit go: 2,100 lines, replaced by the files above.
- `scandal-next` on trunk: `region/` (the lattice: facts, rows, values, implications), `condition.rs`, `batch.rs`,
  `fields.rs`, `aggregate.rs`, `counters.rs`. `plan.rs` gains `Decl`, `Dict` and `List` and loses forms. `scan.rs`,
  `explore.rs`, `resolve.rs`, `reads.rs`, `ledger.rs`, `evidence.rs`, `handle.rs` and `sync.rs` go.
- A host makes the scan with a bank and a device, calls `turn`, parks on `Idle`, calls `land`, pulls `next`.
