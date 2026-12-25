# Simplicity review of `scandal-next`

Commit 8acfb57b. Done by reading only: nothing was built, run or changed. Line savings are my estimates. File names without a path are in `crates/scandal-next/src`.

## Verdict

**No, not in an afternoon.** Two or three days, and most of that goes on `explore.rs`, `resolve.rs` and the policy.

The architecture is good and can be explained: plan, cells, known rows, slots, one loop. `plan.rs`, `known.rs`, `condition.rs` and the registry's coalescing read well. Three things stop a newcomer:

1. **No place holds the policy.** DESIGN section 4 is a table of six stages. In the code those stages are inline expressions in six files, and `policy.rs` has only constants, the window and one formula.
2. **A few functions do many jobs.** `Cursor::cut` (130 lines), `Explore::region` (111), `Column::descend` (95, with 9 arguments), `Sweep::visit` and `Batch::run` (63 each).
3. **Words are reused.** "Open" means five things, "settled" four, "region" three, and `Batch`, `Run`, `Source`, `State` and `trim` each name two different things.

**The size is understated.** The core is 4,548 lines without tests. Put through `rustfmt` with the repository's settings it is about 6,180, because about 95 lines are longer than 120 characters. Compare engines and set budgets on the formatted number.

**Expected gain.** The changes below remove about 260 of the 4,548 lines. The larger gain is about 20 fewer concepts and one file to read for "why did it do that?".

## Findings, in order of value

### 1. The policy is spread over six files

| Stage | Where it is decided now |
|---|---|
| Explore or not, and how much | `scan.rs:565-594` (`admits`), `scan.rs:597-605`, `policy.rs:94-116` |
| 1, 2 Evidence | `evidence.rs:185-193`, `evidence.rs:229` (too many values), `ledger.rs:43-68` |
| 3 Refine | `explore.rs:545-566`, inline in the descent |
| 5 Filter order | `batch.rs:209-214`, `ledger.rs:86-97` |
| 5 Dynamic filters | `batch.rs:137-142`, `ledger.rs:109-112` |
| 6 Speculation | `batch.rs:88-101` for columns, `resolve.rs:426-429` for `likely` |
| Where a batch ends | `explore.rs:204-208`, `452-471`, `scan.rs:436-441` |

- **Do:** one `policy/stages.rs` with a pure function for each decision. Its input is a small struct of numbers, never `&Shared`. Callers gather the numbers and obey. The order of functions follows the DESIGN table, which can then be deleted in favour of a link.

```rust
pub fn explore_now(supply: &Supply, link: &Link) -> Option<Grant>;
pub fn admit_evidence(gain: &Gain, cost: Cost) -> bool;   // stages 2 and 3, one test
pub fn filter_cost(work: &Work) -> f64;                   // stage 5
pub fn speculate(needed: f64, round_trip: usize, bytes: usize) -> bool; // stage 6
pub fn batch_ends(batch: &Fill, bounds: &Bounds) -> bool;
pub fn may_join(a: &Fill, b: &Fill, bounds: &Bounds) -> bool;
```

- **What it exposes:** DESIGN says stage 3 uses "the same test as stage 2". It does not. Stage 2 always charges a head task the round trip, and stage 3 only if the cell has bytes to read. Stage 3 also multiplies the rejection expected of *every* open condition as `ColumnZones` (`explore.rs:552`), whether or not that condition reads the column or has such evidence. Stage 2 counts only the conditions that the evidence serves.
- **Lines:** about 0. **Risk:** none if expressions move unchanged. Do that first, then unify stages 2 and 3 as a separate, measured change (`hits_like.p`, `hits_phrase.p`, `hits_adv.p`; T9 names stage 3 as the cause of their excess).

### 2. The ledger gives up on a dynamic filter for ever

`ledger.rs:109-112`. After 10,000 rows with under 1% rejected, `pays` is false. The filter then never runs, so its counts never change, so it stays false. DESIGN says that the ledger "retries a source it has given up on at a decaying rate, and resets a dynamic condition when it tightens". That is only true of evidence (`ledger.rs:43-68`). A TopK bound that starts loose is the normal case, and its row filter is lost for the rest of the scan. Zone rechecks still work, and rows stay correct because the host checks again.

- **Do:** give filters and evidence the same record and the same give-up rule: `struct Track { tested, decided, excluded, nanos, futile, skip, generation }`. `consult` then serves both and `pays` goes.
- **Lines:** -20. **Risk:** more filter CPU on a dynamic filter that never helps, bounded by the decaying retry. Needs the tightening top k cells of the lookahead study and one test: a bound that is loose for 20,000 rows and then tight.

### 3. Four ways to express "a share, before we know"

`expected` uses a prior of 0.25 over 1000 rows (`ledger.rs:74`), `rank` 0.5 over 1000 (`:93-95`), `passing` 0.5 over 100 (`:104`), and `useful` 0.5 over one batch (`:132`). `rank` and `passing` estimate the same quantity from the same counts with different answers.

- **Do:** `struct Share { hits: f64, seen: f64 }` with `fn expect(&self, prior: f64, weight: f64)`. Name the priors beside each other.
- **Lines:** -10. **Risk:** unifying the 100 and the 1000 changes when a limit stops exploring. Keep both values, named, until the study is run.

### 4. `admits` looks like a question and changes four things

`scan.rs:565-594`. It evicts cells (`:578`), stores `target` and `batch_bytes` (`:581-582`), and drops evicted values under the scan lock, dictionaries included. `unlock` calls it again only to count whom to wake (`:758`), so one lock section can evict twice. `drive` evicts too, with another limit (`resolve.rs:615`).

- **Do:** a pure `explore_now` in the policy. The claim that follows a yes makes room and stores the bounds, and hands evicted cells to the caller to drop after the lock, as `Dropped` already does. `unlock` asks the pure one.
- **Lines:** -5. **Risk:** low, but not zero: the yes must be computed against what eviction *could* free, or a full cache blocks the scan. `memory_limit_counts_shared_values` and `one_byte_of_memory_still_finishes` cover it. T10 measured the scan lock as the largest wait once others were gone, so a shorter section can only help.

### 5. Two walks down the plan

`Explore::region` (`explore.rs:137-199`) and `Column::descend` (`:528-611`) both do: look at evidence, apply findings, collect `later`, load a refinement, replace the node, step into the child that holds the row. They differ in what holds the knowledge (`Known` or `Ahead`) and in who may decline to refine. Refinement state is `Option<Arc<Slot>>` in one and `Option<Refine>` in the other.

- **Do:** put the refinement in `Visit`, and add `Visit::advance(row, ...) -> Reached { Leaf, Struct, Child, Blocked, Excluded }`, used by both. The policy call for refining sits in that one function.
- **Lines:** -35. **Risk:** no intended change, but this is the code with the most history (T5 findings 4 to 7). The oracle and `a_million_children_cost_what_is_visited` are the check. It also gives a place to fix T13's core problem 2, that only one task explores a Vortex file, since splitting is tied to the tree walk today.

### 6. `Cursor::cut` does seven jobs

`explore.rs:374-503`: find leaves in all columns, decide refinements in two passes, skip excluded rows, count four sizes in seven mutable locals, pick the end, build the batch, and commit (reserve, ledger, advance). It then calls itself again.

- **Do:** three steps with a type between them.
  - `align(row) -> Aligned::{At(leaves), Blocked(wants), Excluded}`
  - `Fill::add(leaves, rows)` owns `taken, covered, least, away, least_away, added, counted`, and `policy::batch_ends(&fill)` decides
  - `commit(start..end) -> Batch`
- Pass one `Walk<'a> { shared, conditions, head, later, wants, ctx }` in place of nine arguments. That removes the `too_many_arguments`.
- **Lines:** -10. **Risk:** pure movement. Instructions on `one` and the 1K layout of `tests/scaling.rs` would show a slip.

### 7. The link estimate should be required

D14: "The host always supplies a link estimate". The code still carries the other case: `Option<LinkEstimate>` (`scan.rs:45`), `UNKNOWN_ROUND_TRIP` (`policy.rs:26`), three `Option`s in `Link` (`:50-57`), `UNKNOWN` as a sentinel in two atomics (`reads.rs:97, 315-321`), and three branches of `Window::target` (`policy.rs:94-109`). T7 lists the 1 MiB guess under "goals that conflict" and says that a host with an estimate avoids the choice.

- **Do:** `Config.link: LinkEstimate` with `LinkEstimate::local_disk()` and `object_store()`. `bandwidth` and `latency` become plain values. Only `consumption` stays optional.
- **Lines:** -30, one constant, one sentinel. **Risk:** `examples/compare`, the oracle and `scaling.rs` pass `None` today, so every recorded number was measured without an estimate. The 21 cases must be measured again with `local_disk()` first, and the study's "no estimate" columns go.

### 8. A failed region is explored again on purpose

`explore.rs:114-127` keeps a copy of a task to put back if the next region fails, and `:211` swallows an error after some batches. Both rely on the error happening again when the rest is claimed.

- **Do:** `Explored.failed: Option<(u64, VortexError)>`. The scan stores it as `Work::Finished(Err(..))` at that row. That state already means "an error that waits for its turn, unless a limit makes it irrelevant".
- **Lines:** -15. `again` goes, and the check it hid is `visit.is_open()`. **Risk:** none measured. `ordered_limit_reads_little_and_ignores_later_failures` and `an_error_surfaces_once` cover it.

### 9. The rules for a limit are in 18 places

`remaining` with `u64::MAX` as "no limit", and `batch_rows`: `scan.rs:240, 251, 271-272, 427-428, 444-450, 550, 597-605, 617-629, 666, 701, 705, 727-746`, and `explore.rs:109, 211, 223, 452, 469, 550`.

- **Do:** `struct Limit { remaining: AtomicU64, batch_rows: AtomicU64 }` in `policy/limit.rs` with `is_met_by(certain)`, `take(len)`, `batch_rows()`, `missed()` and `expects_enough(...)`. Say once that a limited scan does not split, does not run its own batch next, and stops on expected survivors.
- **Lines:** -20. **Risk:** none if moved unchanged.

### 10. `Reads` is four things

Its header says it "knows nothing of bytes that have arrived". It holds the registry, the table of cells with its LRU, the memory accounting, the lender and the link measurement. `impl Reads` is split over `reads.rs` and `resolve.rs`, and `impl Slot` over `resolve.rs` and `evidence.rs:302-321`.

- **Do:** `Registry` (runs, flights, news), `Cells` (table, kept, evict), `Budget` (`Tally` and the sums), `Meter` (estimate, bandwidth, latency: `reads.rs:77-82, 319-322, 384-412` and the matching fields of `Flight`). `Meter` becomes a synchronous type with its own tests, as AGENTS rule 4 asks.
- **Lines:** about 0. `Inner` goes from 13 fields to 7. **Risk:** keep the order of atomics in `take`, `withdraw`, `complete` and `settled` exactly. T10 found two races there. The Loom models must be run again.

### 11. Known rows, later evidence and the epoch always travel together

`Explore` and `Batch` both hold `later` and `epoch` beside what is known. `Explore::narrow` (`explore.rs:249-270`) and `Batch::recheck` with the delete block (`batch.rs:117-124, 191-202`) do the same work.

- **Do:** put `epoch` in `Later` and add `Later::news(&mut self, rows, shared, ctx) -> RowSet`: resident deletes, and rechecks if the epoch moved.
- **Lines:** -25. **Risk:** a batch must not run a condition until *all* of its deletes are here, and an exploring task may go on without. Keep that at the call site.

### 12. Eleven answers to "how big is it?"

`leaf_bytes`, `Need::bytes`, `cell_bytes`, `Slot::cell_bytes`, `Slot::value_bytes`, `Slot::weight`, `LeafRef::input_bytes`, `LeafRef::away`, `LeafRef::new_bytes`, `Batch::projected_bytes`, `Wave::bytes`. The caller must know to pass a `counted` list. T9 lost 50 ms on hits_like by choosing the wrong one, with no change in reads, bytes or instructions.

- **Do:** one file `size.rs` with `struct Size { bytes, away }` and one `Counter` that counts each cell once: `counter.leaf(&slot)`, `counter.cell(&cell)`, `counter.except(needs)`. State the rule there: *weight is for memory, size with values is for goals*.
- **Lines:** -20. **Risk:** T9's regression. `values_that_leaves_take_count_as_their_bytes` guards it.

### 13. Row searches that `RowSet` already has

`known::next_row` (20 lines) is `RowSet::first_at_or_after`, and `Known::split_at` (9 lines, about 17 intersections) is `RowSet::delivery_prefix(count, false).bounds()`. Both are `pub(crate)` in `scandal::kernel`. `intersect(&RowSet::from_range(..))` appears five times where `intersect_range` exists.

- **Do:** make the three public and use them. AGENTS rule 4 wants such code in `kernel/`.
- **Lines:** -28. **Risk:** `first_at_or_after` scans a bitmap linearly to the next set bit, by words. Check `groups_under_one_table_cost_the_same_each` and `deletes_of_a_large_file_cost_the_same_per_row`.

### 14. Constants

`policy.rs` starts with "Every constant and the lookahead target". These are elsewhere and unnamed:

| Where | Value | Meaning |
|---|---|---|
| `scan.rs:584` | `2 * workers` | ready tasks that stop exploring |
| `scan.rs:438` | half | of a worker's share, for joining |
| `ledger.rs:74, 93-95, 104, 132` | 1000, 1000, 100, 1 | weights of priors |
| `ledger.rs:111` | 10,000 rows, 1% | when a dynamic filter pays |
| `policy.rs:124`, `reads.rs:397` | 1/8 | moving averages |
| `reads.rs:390, 396-397, 426` | 1/2, 2 | least latency, "alone", most gaps |

Named, but with no reason or measurement given: `MAX_GAP`, `MAX_READ`, `BATCH_ROWS`, `REGION_BATCHES`, `STEP_REGIONS`, `EVICT_LOOKS`, `PRIOR_REJECTION`, `FUTILE`, `MAX_SKIP`, `LIMIT_MARGIN`, `LIKELY`, `GAIN`. The BOARD has the reason for some: `GAIN` (T4 tried 2.5, 3 and 4), `MAX_GAP` (T2: zero costs 25% more reads), `SPLIT_ROWS` and `UNKNOWN_ROUND_TRIP` (T7). Put it in the comment, and write "not measured" on the others.

Two are overloaded:

- `BATCH_BYTES` is the most a batch covers, the size of a part of a leaf, the most a joined batch holds, and the size above which a free refinement is always taken (`explore.rs:453, 459, 560`, `scan.rs:440`).
- `MIN_BATCH_BYTES` is the least a batch reads, the first yield, the first target of a worker, and the least goal of an exploring step (`policy.rs:88-114`, `scan.rs:274, 592`).

- **Lines:** 0. **Risk:** none, values stay.

### 15. Smaller items

| Where | Do | Lines | Risk |
|---|---|---|---|
| `plan.rs:89`, `AnyCell::likely` | `Cell::with_likely` has no caller in the core, its tests or either reader. Remove until a footer reader needs it | -8 | none |
| `scan.rs:155, 292, 800` | `Shared.session` is taken from the first `step` for one use. Every `Condition` already holds one | -4 | none |
| `resolve.rs:156, 165, 421` | A leaf whose bytes were lent is `Idle` with inputs. Start it as `Wanted` with nothing missing | -4 | its `likely` would no longer be asked for early. Lending has only been measured on synthetic pages |
| `batch.rs:31-33` | `columns` and `decoded` hold the same columns before and after decoding. One `Column { field, leaves, decoded: Option<ArrayRef> }` | -8 | none |
| `batch.rs:104-167` | Split `run` into `filter`, `advise` (dynamic) and `project`. Two copies of drive-and-evaluate become one | -6 | none |
| `reads.rs:124`, `Tally.opened` | Only `peak_bytes` uses it. Peak of `reserved` is what the limit limits | -6 | three tests change meaning |
| `scan.rs:122-162` | `Shared` has 29 fields. Group them: `config`, `query` (conditions, required, demanded, names), `counters`, `state` | 0 | none |
| `scan.rs:796-827` | `check_unissued` belongs beside `Recheck` | 0 | none |
| `scan.rs:315-324, 784-792` | `complete` repeats `fire`. Let `fire` take what to do under the lock | -5 | the comment on `:322` must survive |
| `condition.rs:569-1088` | Move tests to `condition/tests.rs` (AGENTS rule 6) | 0 | none |
| everywhere | `field: usize` in `Column`, `ColumnLeaves`, `decoded` and the ledger, `FieldOrdinal` elsewhere. Use the latter | -5 | none |

### 16. Measure, then perhaps remove

- **Null counts that help dictionaries below** (`Fact::NotNull`, `minds_nulls_of`, `without_nulls`, `Ask::not_null`, two closures), about 25 lines and the only fact that is not about a condition. T9 added it and gives no case that gains. Count the proofs it adds on the 21 cases. Without it, a dictionary can no longer prove a condition that rejects null true on a column whose type is nullable.
- **The two passes over refinement** (`decide`, `Descent::Undecided`), about 12 lines. No entry in the BOARD says which case it serves.

## Names

| Now | Problem | Use |
|---|---|---|
| `batch::Batch` / `scan::Batch` | work and output | `Morsel` / `Batch` |
| `resolve::Run` / `reads::Run` | claimed slot, neighbouring bytes | `Claimed` / `Run` |
| `evidence::Source` / `resolve::Source` | | `Column` evidence: `Held`; keep the other |
| `Shared::trim` / `Reads::trim` | tasks past a limit, cells out of use | `drop_unneeded` / `evict` |
| `Slot::settle`, `Reads::settled`, `Batch::settled`, `is_settled` | four meanings | `publish`, `landed`, `report_waited`, `is_decided` |
| `Known::open`, `open_conditions`, `Visit::is_open`, `Sweep::open`, `Codec::open` | undecided, applied, run | `undecided`, `undecided_conditions`, `is_applied`, `run_claimed`, keep the last |
| `Window::region`, `first` | bytes of a batch, while a region is rows | `typical_batch`, `first_batch` |
| `Explore::region` | descends and cuts | `cut_region` |
| `Shared::admits` | see 4 | `explore_now` |
| `away`, `here`, `lent`, `resident` | four words for two states | `to_read` and `resident` |
| `Drive`, `Sweep`, `Until`, `Above`, `Wave` | five nouns for "ask for slots" | `Resolve::{Ready, Wait}`, `Walk`, keep `Until` and `Wave`, `Above` becomes a depth limit |
| `Batch.evaluated` | documented as required conditions, but holds dynamic ones too (`batch.rs:29, 148`) | fix the comment |

## Where the code and DESIGN.md disagree

| DESIGN | Code |
|---|---|
| Sections 3 and frontier order: TopK explores by best bound, resident regions first | By position only (T5 finding 12, still open) |
| "What a worker does next", step 3: explore further if speculation pays | No such step. It explores only when runway is short |
| Section 4: the ledger is keyed by kind, field and condition, and records CPU and bytes of evidence | Keyed by kind and condition. Neither is recorded for evidence, so stage 1's "not worth its CPU" is a count of useless answers |
| The ledger retries, and resets on tightening | Not for filters (finding 2) |
| `target = gain x min(CPU, bandwidth) x latency`, "one number" | Plus a batch per worker, scaled by link over CPU (`policy.rs:102`) |
| `Task { at: Position, stage: Stage, waiting_on }`, `Stage { Explore, Filter, Project }` | `Task { Explore, Batch }`, `u64` keys, a `Waiter`. T8 decision 7 already drops `Position` |
| `refine`: "or start both". Also `plan.rs:148` | The coarse leaf is never read while its refinement loads |
| An exploring task's yield counts as runway | `max(required, goal)`, not the sum (`scan.rs:574`). The comment explains it, DESIGN does not |
| Speculative reads "are issued only when" the pipe is short | Checked when they are registered. `take_reads` then issues whatever is queued |
| Stage 3 is the same test as stage 2 | See finding 1 |
| Memory covers pending bytes, and `Config.memory` says "registered, in flight" | Bytes for `likely` are not in `reserved`, and those of cells only once they have arrived |

Fix DESIGN for rows 2, 5, 6, 7 and 8, and the code for row 4. The others need a decision.

## Public API that nobody needs

- **`condition`:** formats use `ZoneTable`, `ZoneColumns` and `Zone`. Hosts use `Conditions::compile`. Only the naive reader in `tests/sim` uses `Conditions::iter`, `Condition::{prove, prove_values, decided_by, expr, filter}` and `Proof`. `must_follow`, `generation`, `Generation`, `ConditionId`, `Conditions::{get, len}` and `ZoneTable::row_ends` have no user outside. Make all of these `pub(crate)`, with a `testing` feature for the naive reader. The host could pass the bound filter in `Query` and never see `Conditions`.
- **`AnyCell`** is public because each host resolves the footer itself, with 25 copied lines (`examples/compare/new.rs:27-51`, `tests/common/mod.rs:144`). T6 and T13 both report this. Offer `plan::resolve(cell, read)` once, then hide the trait's methods.
- **`Lookahead::Fixed`** exists for the study, which is a gate. Keep it, `#[doc(hidden)]`.
- **`Stats`:** `needs_withdrawn`, `nodes_explored`, `bytes_bridged` and `lookahead_target` are read by nothing but a debug print in `compare`. Useful for tuning, so move `Stats` out of `scan.rs` and call it diagnostics.

## Leave these alone

They look needless and are not.

| What | Why |
|---|---|
| `follow`, and a worker running its own batch next | T10: the scan lock was 43 of 60 ms at 8K rows and 32 threads |
| `Tally`, `Wave`, sums handed over at the end | T10: one lock per leaf was 128 against 44 ms |
| `Explore::split`, joining small regions, the 256 KB goal | T10: small groups were limited by one exploring task |
| Atomics that repeat the length of the queue and flights | T10: the idle check must see a run that is being trimmed |
| `Flight.slots` | T10: without it a tightening top k read 10% more |
| `Wake::Step` once for each worker | T4: scan lock acquisitions from 49 to 11 a batch |
| Evidence is not runway, values count as size | T7, T9 |
| Partial application of evidence (`Visit::look`) | T5 finding 5 |

## Order of work

1. Findings 1, 9, 13, 14 and the names, as moves with no change in behaviour. Check: oracle in the simulator and on threads, and equal reads and instructions on the 21 cases.
2. Findings 4, 5, 6, 8, 11 and 12, one commit each, with the same check. Add `tests/scaling.rs` for 4 and 6.
3. Finding 10, with the Loom models.
4. Findings 2, 3 and 7, which change behaviour, each with its own measurement.

Other branches are changing `explore.rs` and `resolve.rs` in this round. Merge them first, or every conflict lands in the hardest code.

## Proposed layout

Sizes are unformatted lines, without tests.

```text
plan.rs            what a format supplies                                  250
condition/         conjuncts, zone tables, proofs                          560
scan/mod.rs        public API: Scan, Query, Config, Progress, Batch         220
scan/tasks.rs      live tasks: insert, claim, park, finish, close           230
scan/step.rs       the loop: claim, run, end a task, wake                   260
scan/stats.rs      diagnostics                                               50
explore/mod.rs     one exploring step: descend, cut, join                   240
explore/visit.rs   one node: evidence, refinement, next child               300
explore/cut.rs     columns side by side, and where a batch ends             230
morsel.rs          filter, advise, project                                  310
known.rs           rows, facts, later evidence and rechecks                 220
slot.rs            state of one shared value                                270
resolve.rs         walk over slots: ask, claim, run                         260
size.rs            bytes of leaves, cells and needs                          80
io/registry.rs     runs, coalescing, flights                                260
io/cells.rs        table of shared values and eviction                       90
io/budget.rs       sums and the memory limit                                 60
policy/mod.rs      constants with reasons                                    70
policy/stages.rs   every decision, in the order of DESIGN section 4         140
policy/window.rs   target and batch bytes                                    60
policy/link.rs     measuring latency, bandwidth, consumption                 80
policy/ledger.rs   what conditions and evidence were worth                  130
policy/limit.rs    rows still wanted                                         60
sync.rs            Loom shim                                                 38
```

About 4,470 with interfaces and headers added, so the net is close to today's size once finding savings are spent on module boundaries. No file is above 310 lines but `condition`, which reads easily as it is. Imports point one way: `policy` and `known` import nothing from `scan`, `explore`, `slot` or `io`.

## The scan loop as it ought to read

**State.** A scan holds *tasks*, keyed by their first row. A task either explores a range of rows or works on one morsel. It is waiting, claimed, parked until some slots change, or finished and held back until it is the first. Everything shared between tasks is a *slot*: a metadata cell or a leaf on its way to a value. Everything that must travel is a *run* of bytes in the registry. Workers own nothing.

**A step.**

```rust
loop {
    task = match tasks.next(&policy) {          // scan lock
        Output(batch) => return Batch(batch),   // the first task is finished
        Nothing       => return Idle,           // only a read or another worker can help
        Work(task)    => task,
    };
    outcome = match task {
        Explore(region) => region.cut(grant),   // no scan lock from here
        Morsel(morsel)  => morsel.advance(),
    };
    tasks.end(task, outcome);                   // scan lock, and wakes those it has work for
}
```

**What to do next.** If the first task is finished, deliver it. If too little is on the way (`policy::explore_now`), explore the first unexplored region. Otherwise take the ready task nearest to output. Nothing to do while nothing is on its way is a bug, and the scan says so.

**Exploring** goes down from the root to the first row that may still pass.

1. At each node, apply the evidence that is resident. Ask for more only if `policy::admit_evidence` says that it saves more than it costs. Refining a coarse leaf is the same question.
2. At a list of children, go into the one that holds the row and leave the rest as another task.
3. At the struct, walk the demanded columns side by side and cut morsels where leaves end, until `policy::batch_ends`. Join small ones.
4. Register what all new morsels need, in one wave, so that neighbours are read together. Add output columns early only if `policy::speculate` agrees.
5. If something is missing, park on it. What was cut so far goes ahead.

**A morsel** works on its rows until it needs a read.

1. Subtract deletes, and what tighter dynamic filters now exclude.
2. While a condition is undecided, take the one with the least work for each rejected row. Wait until its bytes are here, open, decode, filter. A condition that can fail waits for those written before it.
3. Run dynamic filters on columns that are already here.
4. Open and decode the output columns one at a time.

It returns rows, or the slots it waits for.

**Reads.** The host takes the most urgent runs with their neighbours and completes them. A completion hands bytes to slots, a slot that has all it asked for readies its tasks, and those tasks wake as many idle workers as they can use.

**Policy.** Every choice above that is not about correctness is a function in `policy/stages.rs`, given numbers and returning a decision. Changing one cannot change which rows come out.
