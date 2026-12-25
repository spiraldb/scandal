# Design review after three readers: keys, `More`, shared data, filter form, M4, deletions

Read: `DESIGN.md`, `T8.md`, BOARD decisions and T6, T9, T10, T12, T13, `plan.rs`, parts of `resolve.rs`, `batch.rs`, `scan.rs`, and the three readers' `file.rs`, `table.rs`, `column.rs`. Nothing was built or run. Marks: **(M)** measured on the board, **(R)** read in code, **(G)** reasoned only.

**One change answers most of this: a cell gets a key, and its value lives in a store the host owns.** It removes the readers' memo tables (1), brings back metadata between scans (1), makes a second class of cell cheap to state (3), lets one delete file serve many data files (5), and makes the alternative for `More` safe though still not preferred (2). Decisions 2 and 4 are separate and small.

## 1. Cells get a key; D2 is reversed

**Evidence against D2.** D2 said values are owned by the plan, not by a keyed table. In fact (R):

- The plan owns nothing. `CellInner.memo` is weak; the scan keeps values alive.
- The scan already has a keyed table, `cells.slots`, keyed by the cell's address.
- So every reader had to make addresses stable, with a keyed table of its own: Parquet `Group.fields` and `zones`, Vortex `fields`, `zones` and `kept`, DuckDB `Group.fields` and `shared: FxHashMap<i64, Cell>`. All are indexed by what would be the key. None is weighed, and all live as long as the plan.
- A host that keeps `Arc<Plan>` between scans keeps those tables but loses every value, so the second scan reads the offset index and zone tables again.

D2 bought "formats never look anything up", and that stays true: only the core reads the store.

**Types.**

```rust
/// Names a value within one object. `kind` is the format's own. `at` is an offset or an ordinal.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Key { pub object: u32, pub kind: u16, pub at: u64 }

impl<T: Send + Sync + 'static> Cell<T> {
    pub fn meta(key: Key, inputs: Vec<Need>, parse: impl Fn(&Inputs, Resume) -> VortexResult<Step<T>> + ..) -> Self;
    pub fn data(key: Key, inputs: Vec<Need>, parse: ..) -> Self;      // section 3
    pub fn ready(value: T) -> Self;                                   // no key, never stored
}
pub trait AnyCell { fn key(&self) -> Option<Key>; fn is_data(&self) -> bool; fn inputs(&self) -> &[Need]; fn parse(..) -> ..; }

/// Values of metadata cells by key and type, least recently used out first. The host owns it.
pub struct Store;                                                     // Send + Sync
impl Store {
    pub fn new(bytes: usize) -> Arc<Self>;
    pub fn bytes(&self) -> usize;
    pub fn forget(&self, object: u32);                                // the object changed or went away
}
pub struct Config { /* as now */ pub store: Option<Arc<Store>> }      // None: values die with the scan, as today

/// Resolves one cell with the host's usual pump, so a host can learn a schema before it has a query.
impl Scan { pub fn load<T>(cell: Cell<T>, config: Config) -> Load<T>; }
impl<T> Load<T> { pub fn step(&self) -> VortexResult<Option<Arc<T>>>; /* take_reads, complete, set_wake as Scan */ }
```

**Rules.**

- Two cells with the same key and type are the same cell. The key decides the inputs and the result. The core keeps the first it sees and, in debug builds, checks that the inputs agree.
- `Children` may build a fresh plan on every call. It no longer has to return "the same cells".
- The slot table is keyed by `(Key, TypeId)` instead of by address. Loading, waiting and failure stay in the scan. Failures are never stored. Two scans that load one key at once both load it and the first to finish wins, as publishing twice is harmless today.
- Values that a scan is using count against `Config.memory`, as now. Values nobody is using count against the store's own size. `Memo`, the `RwLock` and the weak pointer go.
- One store means one mapping of object ids. The host gives an id to one revision of one object for as long as the store may hold it, and calls `forget` otherwise.
- `Load` answers the complaint of T6 and T13 that the harness needs its own resolver. A second `open` of the same file finds the footer in the store and reads nothing. This is what `Retainer` gave, with a weight.
- Keeping metadata still never fetches any: the store only holds what a scan chose to load.

**Effect.** Parquet: `Group.fields` and `zones` tables go; keys are `(object, kind, chunk offset)`. Vortex: three tables go; keys are `(object, kind, segment id or column)`. Vortex's own cache of layout children inside its footer stays, and is in the footer's weight or not at all (not checked). DuckDB: `Group.fields` goes; the block id is the key, so `shared` shrinks to a set.

**Strongest alternative.** The core keeps the children it has visited (a table of `OnceLock` per node, in `Children`). About 40 lines, no change to formats, and it removes the same reader tables. It does not weigh them, keeps nothing between scans, and leaves D2's stable-address rule in place for cells that no child owns. T13 also preferred the key.

**Cheapest disproof.** Delete the tables in the Parquet reader and let `Field::try_new` run on every `Children` call, with the slot table keyed by a hand-made key. Count instructions on `hits_full.p` and `q1`. `Plan::child` calls `children.get` on every peel (R), so if instructions rise by more than 1%, the core must also hold the child it last visited, which is the alternative above as a small addition and not instead.

## 2. `More` carries a state and names likely needs

**Decision.** Keep one convention, and let a run hand its progress to the next run. The scan holds it in the slot.

```rust
pub enum Step<T> { Ready(T, usize), More(More) }
pub struct More {
    pub needs: Vec<Need>,
    /// What the next run will probably ask for. Never obliges the engine (policy stage 6).
    pub likely: Vec<Need>,
    /// Given back to the next run, with its weight. Dropped on failure or cancel.
    pub state: Option<(Box<dyn Any + Send>, usize)>,
}
pub type Resume = Option<Box<dyn Any + Send>>;
// Cell parsers and Codec::open take (&Inputs, Resume).
```

- With a state, the next run gets the state and only the inputs that `needs` brought. Without one it gets every input again, as today. So Parquet and Vortex do not change: each asks for more at most once (footer longer than the first read, a dictionary found late) (R).
- The state belongs to one slot of one scan. It is not hidden state of the format: the format keeps nothing, and a slot runs in one place at a time (the `Running` phase), so it needs no lock.
- DuckDB keeps its `DirectoryCursor` and catalog in the state, so opening is linear. After the free list it puts the metadata blocks in `likely`, and the engine reads them in one wave when a round trip is worth more than the bytes at risk.
- `likely` moves here from `Leaf` and `Cell` (section 6). Before the first run, `inputs` says what is needed; after it, `More.likely` says what probably is.

**Strongest alternative.** Chain cells of immutable parser states, which needs no engine change and is safe once cells have keys. Rejected: every intermediate state becomes a stored, weighed value, and `DirectoryCursor` would need cheap snapshots or the copies are quadratic instead of the parses.

**Cheapest disproof.** In the DuckDB reader only: follow the chain first and parse once. If a metadata block names its successor in its first bytes (G; `scandal-duckdb-format` is outside what this review may read), each restart reads eight bytes of the newest block. If `wide` then opens in under about 0.6 G instructions instead of 7.2 G (M), drop `state` and add only `likely`. If the next block is known only by parsing, as T12 says, the state stays.

## 3. Shared table data is a data cell

**Decision.** Restate the rule: *bytes with two users are a cell; a metadata cell is kept and stored; a data cell is held only while the scan can still reach its users.* The format says which with `Cell::meta` or `Cell::data`. That is one bit, and the format is the only party that knows it.

- A data cell never enters the store and never joins the list of kept values.
- Its slot records `until`, the largest end row among the parent nodes of the leaves that named it. It is released when no slot holds it and the smallest live position has passed `until`. Two fields on the slot and one check where a task finishes.
- A wrong `until` costs a second read, never a wrong row, because the key makes a reload the same value.
- Caching table data between scans stays with the host, through `set_resident`.

**Effect.** DuckDB: a shared block is `Cell::data`, checked once. A block shared inside a row group lives for that row group. A block shared with the next row group survives if that group's batches are cut before the first is passed, and is read again otherwise. Parquet: a dictionary is `Cell::data` and goes at the end of its row group, which is what T9 asked for after peaks rose from 33 to 120 MB on `one` (M). The `Values` cell made from it holds the same table data, so it is `data` too. Vortex: a column's dictionary is named by chunks whose parent covers the file, so it lives for the scan, which is right.

**Strongest alternative.** No cell at all: two leaves may name the identical `Span`, and the core holds the bytes until the last asker has opened. It deletes a rule instead of adding a bit. But the checksum runs once per user, a decoded dictionary cannot be shared this way, and users in different stages (filter column, then output column) lose the bytes in between, which the registry cannot see (T9).

**Cheapest disproof.** `long`, all rows, `Config.memory` 1 GiB: peak must fall from 714 MB (M) to a few batches, with bytes still 713.6 MB. If bytes rise by more than 1%, take `until` from the grandparent. If that fails too, use-by-position is wrong and data cells need a small budget of their own.

## 4. The core chooses the form a condition sees

**Decision.** Core only, no format change. For each condition and batch, `Batch::evaluate` picks one of two forms:

```rust
enum Form { Survivors, Whole }     // private to batch.rs
impl Ledger {
    fn form(&self, condition: &Condition, candidates: u64, rows: u64) -> Form;
    fn filtered(&self, condition: ConditionId, form: Form, decoded: u64, rejected: u64, nanos: u64);
}
```

- `Whole` asks `decode` for every row of the batch, so `Piece.mask` is all true and the codec returns its encoding sliced and not filtered. The core filters on the encoding and intersects with the candidates. `Piece.mask` already allows this (R), so T13's "a format cannot do this" needs no new API.
- The ledger keeps nanoseconds per decoded row for each form and condition. It picks `Whole` when `whole x rows < survivors x candidates`. It starts with `Survivors` and tries `Whole` at a decaying rate once at least one row in eight is a candidate.
- A condition that can fail always gets `Survivors` (rule 6). A column decoded whole is not reused for output.

**Effect.** Vortex Q6 should reach the trial's 57.8 M against 81.5 M (M). DuckDB bit-packed and RLE segments behave alike. Parquet pages decode at a mask cheaply, so it should stay on `Survivors`. The UserID lookup stays on `Survivors` because its measured cost says so, not because of a constant.

**Strongest alternative.** Hand the condition to the codec (`Codec::filter`), as the old engine does. It is the fastest for dictionaries and the only way to never decode. It breaks "formats never see a condition", and brings back the copies of null and fallibility rules that T9 removed.

**Cheapest disproof.** Restore T13's reverted trial in `batch.rs` with the ledger rule in place of one in eight. Callgrind: Q6 at most 60 M and cb_user at most 54 M (was 52.9, and 73.6 with the constant). If the clock is too coarse to separate the forms per batch, the rule cannot be measured and a per-codec hint is the fallback.

## 5. What M4 needs from the core

| Need | Who | Smallest API | Stays out |
|---|---|---|---|
| `COUNT(*)` | nobody | An empty projection already gives row counts, and proven regions open no column | |
| MIN, MAX, null count from statistics | core decides, host combines | `Query.stats: Vec<(FieldOrdinal, Stat)>`, `Progress::Summary { rows, values: Vec<Option<Scalar>> }` for a region where every row is a candidate, every condition is proven and zones are exact | SUM, AVG, distinct, grouping, any aggregate state |
| Aggregates per batch | host | none | an aggregate operator in the scan |
| TopK, join filters | host owns bound and recheck; core prunes | Advisory conditions exist. Add `Query.prefer: Option<(FieldOrdinal, bool)>` so the frontier explores by best zone bound; `DESIGN.md` promises that order but the code has none (R) | a heap, a sort, building Bloom filters, proving true from an advisory condition |
| Lance deletes, Iceberg deletion vectors | table crate | `Plan::with_deletes(Cell<RowSet>)` over another object's bytes; needs `Plan: Clone` to wrap a file's root | |
| Iceberg positional delete files | table crate, as its own scan first | The result goes in as cells keyed `(delete object, data file)`; with a store one delete file serves all its data files | a scan inside a cell |
| Iceberg equality deletes | host | A required condition or the host's anti-join | sequence numbers, matching deletes to files |
| Nested structs | core | A validity child on `Shape::Struct`; paths in `Query.projection` | |
| Nested lists | format | One leaf in parent rows (T8 decision 6); `More` fetches elements after offsets | `Shape::List`, element evidence, `Codec::split` |
| Row ids | core | `Query.row_ids: bool` gives `Batch.rows: RowSet` in root rows. `Query.rows: Option<RowSet>` as starting candidates serves takes and index results | stable ids, which are the table's arithmetic |

All of it is fields on `Query`, `Batch` and `Progress`, plus one constructor. No new shape and no new trait.

## 6. What to delete

| Concept | Why | Lines (estimate) |
|---|---|---|
| `Memo`, weak memo, identity by address, "same cells on every call" | Section 1 | -40 core, about -90 across readers, +150 for `Store` and `Load` |
| `Leaf.likely`, `Cell::with_likely`, `AnyCell::likely` | One user in three readers, one line in Parquet `chunk.rs` (R), 27 mentions in the core. That page can list the dictionary as an input when the chunk has one. `More.likely` covers the rest | about -40 |
| `Config.link: Option`, `UNKNOWN_ROUND_TRIP`, the path without an estimate | D14: the host always supplies one | about -20 |
| `Stats.bytes_overlapping` | T9: zero everywhere and blind to the case it was for. A debug check that spans are equal or disjoint says more | -10 |
| `Lookahead::Fixed` in the public `Config` | Only a comparison; move behind the test configuration | 0 |
| `Codec::split` in T8 and D15 | Never built. Parquet has no file that needs it (T9), and DuckDB overflow is served by `refine` for bytes (T12) | 0, removes a plan |
| `Position` with an ordinal prefix, upper-bound row counts | In `DESIGN.md` only; no reader needed inexact rows. Take them out of the document until Lance asks | 0 |
| The DuckDB reader's split between "plain bytes" and "cell" blocks | With data cells every checked block can be a cell | reader only |

Keep, because each was paid for by a measurement: `refine` beside a coarse leaf, `Evidence::Values`, slots with their own state, lending resident bytes, the ledger. `condition.rs` at 1,088 lines should lose `ZoneTable` to its own file; that is hygiene, not a concept.

## Order and risk

1. Keys and store (section 1), with `Cell::data` (section 3) in the same change, since both touch the slot table.
2. The filter form (section 4): core only, independent.
3. `More` (section 2), after the DuckDB follow-first trial.
4. M4 fields, each with its reader.

The largest risk is in section 3: release by position is a guess about where users are, and only `long` and one Parquet case test it.

Not done: no build, no test, no measurement. Every number above is the board's. The line counts in section 6 are guesses.
