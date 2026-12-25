# The shape of the core: keys as values, scopes from the tree, one hook

Paper only; corrects findings 1 to 3, 5 to 7, 9, 11 and 12 of `core-review.md` on `ngates/sn-core` (ad5407a1). **A key is a value made by the plan's constructors, a scope
is a plan node the frontier is inside, and the engine asks `next` what comes after each value.** Kept as built: counted inputs, extents, landings, the ordered output.

## 1. Types
```rust
// Identity. All derive Eq and Hash by value; nothing compares an address.
pub struct Source { object: Arc<[u8]>, revision: Arc<[u8]> }  // opaque to the core. The device gets both with a read
pub struct Span { source: Source, bytes: Range<u64> }         // extents are kept by Source: two revisions never mix
pub struct NodeId { root: Arc<[u8]>, path: SmallVec<[u32; 6]> }   // root: given by who opens the plan (table, snapshot)
pub struct Decl { node: NodeId, index: u32 }                  // index: the node's n-th declaration
pub enum Work { Cell(Decl), Open(Decl), Decode(Decl), Narrow(Decl), Eval(NodeId, ExprId, Generation), Emit }
pub struct Key<S> { work: Work, rows: Range<u64>, under: S }  // rows: in the node's own row domain
pub trait Selection: Clone + Eq + Hash + Send + Sync {        // opaque to the core
    fn all(rows: Range<u64>) -> Self;  fn count(&self) -> u64;  fn first(&self, n: u64) -> Self;
    fn clip(&self, rows: &Range<u64>) -> Self;  fn meets(&self, rows: &Range<u64>) -> bool;  fn and(&self, o: &Self) -> Self; }
pub enum Failure<E> { Format(E), Short(Span), Dropped(Span), EmptyMore(Decl), Lost(Range<u64>), Stuck(Range<u64>) }
// Scopes. One block for a node the frontier is inside, one for a region. Laid out once; a slot is asked later or never.
struct Block<S, E> { node: NodeId, rows: Range<u64>, slots: Box<[Slot<S, E>]>, wait: Mutex<Wait> }
struct Slot<S, E> { work: Work, rows: Range<u64>, under: OnceLock<S>, inputs: Box<[(u16, u32, bool)]>,  // (scope, slot, required)
                    spans: Box<[Span]>, recipe: Recipe, made: OnceLock<Result<Value, Failure<E>>> }
pub struct Region<S> { rows: Range<u64>, above: Arc<[Arc<Block>]>, out: Arc<Output> }   // not Clone; `Drop` reports Lost
enum Turn<S, F> { Run { region: Region<S>, facts: F, ran: Vec<Ran> }, Holder }           // a node block's token is a Holder
pub struct Read { span: Span, issued_ns: u64, .. }            // `land(read, bytes, now_ns)` feeds `Link` with both times
// The one hook. The engine's frontier implements it in step 6; the judge's bridge implements it with a script.
pub trait Frontier<S: Selection, E>: Send + Sync {
    type Facts: Send;
    fn enter(&self, node: &NodeId, rows: Range<u64>) -> Vec<SlotSpec>;        // the node's declarations, in index order
    fn layout(&self, region: &Region<S>) -> (Vec<SlotSpec>, Self::Facts);     // the region's slots, by arithmetic
    fn next(&self, region: &Region<S>, facts: &mut Self::Facts, made: &[Made<'_>]) -> Ask<S>;
}
pub enum Ask<S> { Slots(SmallVec<[(u16, u32, S); 8]>), Cut(u64), Again, Close(S, Option<u32>), Wait }
pub struct Made<'a> { scope: u16, slot: u32, value: &'a Result<Value, Failure<E>>, ns: u64 }   // ns: for `Prices`
// Scan::turn(&self, w, clock: &dyn Fn() -> u64, dev) reads the clock around each recipe and at issue.
```
- **`NodeId`** is written by no format. `Plan::root(bytes)` starts a path; every constructor gives its children `parent.child(i)`: a `Concat`'s i-th child, a `Struct`'s
  i-th field (then validity, deletes), `Dict` codes 0 and values 1, `List` offsets 0 and elements 1, the plan an `Unopened` opens 0. `Children` and recipes that return a
  plan get the `&Node` they build under; `node.cell(..)` and `node.leaf(..)` count up `index`. A lazy child built twice, a plan opened twice and a second scan give equal
  ids: the id is where the node stands, not what was allocated. A builder must be pure; a block asserts the count of declarations when a node is entered again.
- **A selection's identity is its rows.** The engine's type is a `RowSet` with a 128-bit digest of its canonical runs, made once: one pass, about 1 µs for 64K rows as a
  bitmap; `all` and empty are constants. `Eq` compares digests, then rows: the second pass is paid on a hit only. Two orders of conjuncts that leave equal rows meet.
- **`ExprId`** is the index of a bound expression in the query's own list, deduplicated by `Eq` when the query is opened and when a split along the plan (D58) adds a part:
  once for a node the frontier enters, never for a batch.
- **D62**: `Key { Eval(values, expr, generation), rows: a range of entries, under: all }`, slots of the values node.
- **No table of keys.** A key is looked up in the block of `decl.node`, and that block is in the region's `above`. The frontier resolves each input to `(scope, slot)` once,
  at layout, and compares `block.node` and `slot.work` there. Running a slot compares nothing.

## 2. Scopes from the tree
- **Made**: the frontier's cursor is a tree: one path along rows, and under a `Struct` one path for each referenced field. A cursor on a node that declares cells and is
  larger than a region holds that node's block, made on entering (`enter`, under `Scan::frontier`, so once): slots at `decl.index`, then `Eval` parts at
  `cells + part × ranges + range`. A node that lies inside one region has its declarations in the region's block.
- **Found**: a region gets `above`, the blocks on the cursor tree when it is made; consecutive regions share one list until a cursor moves. Slots carry `(scope, slot)`.
- **Freed**: the cursor drops its `Arc` on leaving the node; the block goes with the last region below it. No registry, no `holding`. With several workers below, asks are
  serialised by the block's lock as built (`block.rs:105-113`): the first ask makes the state, later ones register, its token is queued once.
- **Split**: `Token::split(self, at)` consumes the region. The old region block becomes a `Holder` appended to both halves' `above`. Under its lock, once: slots already
  asked, and openings of leaves that cross `at`, are inherited by both halves; all other slots are laid out anew in each half. Nothing is decided by arrival order.

## 3. One block for a region
`layout` gives every slot the region could need, from the description and the query: for each referenced column and each of its pieces `Open`, `Decode`, `Narrow` at
`(column × pieces + piece) × 3 + kind`, then one `Eval` for each conjunct, then `Emit`. For 105 columns that is 317 slots, the floor's 318. A slot costs its bytes until it
is asked. `next` is called when the token starts and after each round that made a slot it asked for:
- `Slots`: ask these, each under a selection. An asked slot has `under` set. Asking it again under an equal selection is the same ask. Under another one it is the
  frontier's error and closes the region with `Stuck`.
- `Cut(at)`: split. `Again`: a new block for the same region with the old one as `Holder` (a tightened bound after a decode, or an `Unopened` inside the region whose plan
  is now known). `Close(rows, emit)`: `Output::finish` consumes the region with the made `Emit` slot, or with no rows.
- `Wait`: legal only while a slot it asked is unmade; otherwise the region is closed with `Stuck`.

A region with evidence, three conjuncts and output is one block: the evidence cell is a slot of its node's block, the three `Decode` and `Eval` are asked in three rounds,
each under the selection the last one left, and output columns already decoded are asked as `Narrow`. Publishing and claiming become one section (`token.rs:78-98` and
`137-155`). Expected: 2 allocations (block, turn), 5 rounds, about 25 block locks, 4 to 5 wakes, against the floor's More (9 slots: 21 locks, 3 wakes, 1.2 allocations).
The built code takes 5 blocks, 5 output locks and 10 allocations. `Scan::output` is taken at `finish`, at `split` and once for a packet at issue.

## 4. Rows, debt, time
- **Rows close by consuming the region.** `Region` has no constructor but the root and `split`. `Drop` tells the output: rows still open fail the scan with `Lost`. `Token`
  holds the region in `Turn::Run`, so a dropped token cannot leave a scan idle. `wanted()` and `head()` leave the worker's path.
- **Debt is derived, when a draw is refused and only then**: it is made on debt if the asker's first row is the watermark; for a slot of a node block, if a region that
  waits for it is. Otherwise it waits and is tried again on credit and when the watermark moves. `turn_on_debt` goes. A batch's charge ends when `next()` hands it over.
- **Time**: `issued_ns` at submit, `now_ns` at `land`, and `Made::ns` for each recipe. The core keeps no clock.

## 5. Walked through
1. **Parquet, footer to batch.** The frontier enters file node `F` (`root/f`), an `Unopened`: `enter` gives one slot `Cell(F, 0)` with the tail's `Span`. Region
   `0..rows_at_most`, `above = [table, F]`. `next` → `Slots[(F, 0)]`: bytes land, the recipe returns `More` (a longer footer) or the plan `root/f/0`. `next` gets it,
   moves the cursor into the first row group and answers `Cut(its end)`; the rest stays one region. The cursor enters each referenced chunk (a `Dict`: dictionary, column
   index, offset index). `Cut` at page ends to a batch. `layout`, then rounds: `Decode(a)` under all, with `Open`, its page's `Span` and the dictionary `(chunk, 0)` as
   inputs; `Eval(c1)`; `Decode(b)` under the survivors; ...; `Emit`; `Close(rows, emit)`.
2. **A zone map that does not pay** is a slot of its node's block that `next` never names: no state, no request, no read. It costs the slot's bytes.
3. **A dictionary for 40 pages and two workers.** Values are `chunk/1`; the chunk's block has `Open(chunk/1, 0)`. Worker A's region asks: state made, bytes requested, A
   registered. B's asks: registered. The landing queues the chunk's token once, one worker opens it, both regions count down. Freed with the chunk's last region.
4. **100 of 1M rows.** `Query::rows` is in `Facts` from `layout` on. The frontier cuts at piece ends and closes ranges without a wanted row at once. In a region, `next`
   asks `Decode` only for pieces that `meets` the selection, under it: at most 100 pages a column are opened and read. `Close` carries the rows: `Batch::rows`.
5. **A batch larger than the budget.** Its draw is refused, idle extents go, still refused. At the watermark it is drawn on debt; behind it, it waits until it is the head.

## 6. Trials for the judge
- **Twice** (finding 2): the world builds every lazy child and cell anew at each visit and opens the plan for two scans. A page crossed by a cut and a cell under two
  siblings must be made once a scan. **Unaided** (3): no plan in the judge names a scope; `Page`, `Repeat` and `Dictionary` must still share, and `Leave` must see the
  credit when the last region under the node closes, not at the end. **Equal**: two selections with equal rows, built apart, give one decode. **Stuck**: a hook that
  answers `Wait` with nothing unmade ends the scan with an error. **Big**: case 5 passes with plain `turn`, at the head and behind it.

## 7. The order of regions
One rule: **the core claims the waiting region of the lowest rank, ties by first row.** The rank is the frontier's: `Frontier::rank(&self, region: &Region, facts:
&Self::Facts) -> u64`, called once when a region is made (at `open` and for each half of a cut), from what the facts hold and with no read. The default is the region's
first row, which is the order the core has without it. The host says in the query that it wants the best rows by a key first; the frontier turns what is resident of
that key into ranks; formats know nothing of it.
- **The rank of a region is the best of what is in it.** For Top-N it is the lowest minimum of the key among its row groups, as an order-keeping number. So the region
  that holds the best group is claimed first and cut down to it, about `log2(groups)` cuts and no read, and the rest of the table is not cut ahead of need.
- **A rank is read once and never corrected.** When the bound tightens, a waiting region whose best is beyond it is closed with no rows when it is claimed: one claim,
  no read. The order among the rest does not change with the bound, so a stale rank costs nothing else.
- **A rank cannot change rows**, only what is read and when. The reference checks nothing of it.
- **An ordered scan claims by row** inside its window, as now, and never asks for a rank. A scan by rank hands its batches over in the order of closing.
- **Not covered:** a region that learns only from a read that it is poor (its statistics were not resident) cannot step back behind better ones. It can cut, and its
  halves are ranked; a single group runs on. That is one group of waste for each such case and is left until it is measured.

The fixture of `rounds/topn.md` (groups 0, 30, 33, 34, 78, 79, 80, 81 with minima 1123202, 0, 52, 7, 12, 1, 0, 13; bounds 357 after 30 and 20 after 80), with cuts at
the middle and one region at a time: `[0..34]` and `[78..81]` both rank 0, the first row decides; cut to `[0, 30]`, to `[30]`: read. Then `[78..81]` → `[80, 81]` →
`[80]`: read. Then by rank 79 (1), 34 (7), 78 (12), 81 (13). Group 33 (52) and group 0 are claimed after the bound is 20 and close unread. Order 30, 80, 79, 34, 78, 81,
as expected. `crates/scandal-next-core/tests/rank.rs` runs it on the reference core, and the form with the map bought after the first group.

**Not a cut by a set of rows.** A region would stop being a range. The rule that a scope's rows lie inside its region, the order of output and every map by first row
rest on ranges; and the region that keeps the remainder would hand out all work, one cut at a time, to every worker.

## What goes, and the lines
Out: `Plan`, `Kind`, `pair`, `after`, `offering`, `holding`, `Cell::key`, `Layout::positions`, the search of `above`, `Selection` as ranges, `Error = u32`, `turn_on_debt`,
`debt`, `Scan::new`, `with_bank`, `limited`, `refused`, `wanted`, `head`, `Who`: about 260 lines. In: identity and `Failure` 70, `Frontier`, `Ask`, `SlotSpec` 60, scopes
and split 90, `Region`'s drop and derived debt 50, time 20. Expected 1,304 → about 1,330 (est.). The bridge (`present*`, 430 lines) becomes a script behind `Frontier`.

## Against `owner.md`
| Requirement | After this change |
| --- | --- |
| Everything has a key | `Key` is a value for work, `Source` and bytes for a read; equal declaration, rows and selection meet |
| Formats work out keys and scopes | By where a declaration stands in the plan: `NodeId` and `index`. A scope is its node. Formats write neither |
| Fully declarative | No schedule can be written: `Plan`, `After`, `Cut`, `offers` and `holding` are gone from the core |
| Explore and I/O just enough; adaptive; steady roles | Unchanged: step 4. `next` is called only while the read queue is under its high mark |
| One lattice; a segment starts when covered | `next` is the only place that chooses; `Facts` is the lattice's, in the token |
| `Dict` is a plan node; expressions split | Values are node `dict/1` with a block; parts are `Eval` keys by `ExprId` and ranges |
| Hosts hand over `Emit` | The `Emit` slot of a region; not otherwise touched here |
| Explicit states | `Turn` is an enum; a slot is unasked, asked (counts), made |
| Mistakes impossible | A region cannot be lost, a scope cannot be forgotten, a key cannot be an address, debt cannot be mis-asked. Left: a builder that is not pure (asserted, and trial Twice) |
| Surprises; happy paths | One block for a region again; the floor's shapes are run on it after step 4 |

Taken where open: a charge ends at delivery; a node inside one region has no block; `Again` makes a second block; the digest is 128 bits with a compare on a hit.

