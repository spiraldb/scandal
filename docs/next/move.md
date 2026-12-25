# Steps 6 and 7: the lattice, the readers and the hosts on the new core

**One seam joins the three branches: `Lattice::next`.** Carve it out on today's loop first, where every query still
runs. Then put the new loop behind the same `Scan::open`, one shape and one reader at a time, with the old loop as
the fallback until Lance is over, and delete the old loop in one commit. The engine ends at about 6,000 lines
without tests against 6,255 today (est.; the margin is smaller than the error of the estimate, see the table).
Read, not built or run: line counts are `loc.py` on the worktrees as they stood at 21:35 UTC.

## What meets
| Branch | Brings | State |
| --- | --- | --- |
| `ngates/sn-core` (steps 1 to 5) | `Block`, `Token`, `Region`, reads, stages, `Scan::turn`, `land`, `next` | test plans only |
| `ngates/sn-facts` | `region::Rows` (stretches of facts by path, `learn`, `resolve`, `selected`, `undecided`, `take`, `tighten`), `condition/{domain,truth,zones}`, `evidence/price.rs` (`Demand`), `ledger.rs` (`Offer`, `Offer::choose`) | uncommitted on 30a1a318; 7,140 lines, 243 of them the test `region/lattice.rs` |
| `ngates/sn-forms` | `Shape::Dict { codes, values }`, `plan/dict.rs`, readers that declare it | 73358dfb; 6,652 lines; still has the judging that facts deleted |
| trunk af070ed2 | `Query::emit: Emit` (`Project`; `Unnest` on `ngates/sn-emit`; `Aggregate` bails), D62 measured | 6,255 lines |

## `Lattice::next`, from what facts has
Today the one decision is in four places: `Visit::look` (which evidence at a node), `Region::cut` (which conjunct
runs exactly, and where a batch ends), `Region::project` (late output) and `Offer::choose` (the comparison).
```rust
// crates/scandal-next/src/lattice.rs. Pure: no lock, no queue, no clock. Called by the holder of the token.
pub enum Ask { Evidence(Decl, RowRuns), Conjunct(ConditionId, Generation), Output(RowRuns), Nothing }
pub trait Paid { fn paid(&self, decl: &Decl, rows: &Range<u64>) -> bool; }   // made or in flight: asked of the block
impl Lattice {
    pub fn next(&self, at: &Place, rows: &Rows, prices: &Ledger, link: Link, paid: &dyn Paid) -> Ask;
    pub fn learn(&self, rows: &mut Rows, made: Made<'_>, prices: &Ledger, ctx: &mut ExecutionCtx) -> VortexResult<()>;
}
```
1. **Offers.** Walk the plan nodes over the region's rows as `Visit::sources` and `collect` do. An offer is a
   declared `Evidence` that meets rows where `Rows::undecided(span, id) > 0` for a conjunct it can decide
   (`Source::relevant`); what a shape implies (the values of a `Dict` through `Runs::values`, validity, deletes,
   counts); and each undecided conjunct as `Action::Exact`. Prices come from `Ledger::optional` and
   `Ledger::exact` with `Demand::bytes(link)`. `Demand` asks `Paid` where it asks `Slot::is_claimed`,
   `cell_bytes` and `value_bytes` today. That is the only change inside the pricing.
2. **Choice.** `Offer::choose(&offers)` as it is: expected total time, nothing with a return under 1, one step
   of looking ahead. Its action becomes `Ask::Evidence` or `Ask::Conjunct`.
3. **Output.** If every row of a projection segment (a column over one leaf's rows) is decided, by
   `Rows::undecided == 0` for all conjuncts, and `Rows::selected(None)` keeps a row of it: `Ask::Output(rows)`.
   Segments with no row left are never asked. This is `Region::project`, without its waiting.
4. **Nothing** when all that pays is in flight. The token is seated and the next landing calls `next` again.
5. **`learn`**, in the turn that made an entry: evidence goes through `Source::fact` into `Rows::learn` and
   `Rows::resolve`; an exact result into `Rows::keep`; then `Ledger::observed` or `Ledger::filtered`, once for
   each purchase (`Trial` as it is). A new generation of the bound is seen at the start of a turn: `Rows::tighten`.

`Rows` lives in the token's `Turn`, so facts need no lock; `Token::split` divides it with `Rows::take(at)`. The
frontier lays the entries of an `Ask` out in the region's block: a cell and its reads; or the filter column's
openings, its decode under the current selection, and the comparison as a piece keyed by conjunct, generation
and selection. `next` never sees a queue length, memory or a worker: the frontier calls it only while the read
queue is under its high mark (D61), and gives it `Link` for the price.

## What disappears into the core, and what moves as it is
Lines are code without tests, on facts (dict.rs on forms). "After" is an estimate and the budget to build to.
| File | Now | Fate | After |
| --- | --- | --- | --- |
| `resolve.rs` | 892 | Goes: `Slot`, `Phase`, `Dep`, `Request`, `Holds`, `Wave`, urgency, claim, subscribe, deliver, settle, discharge. `Source::run` (bind inputs, call the recipe) is the body of the core's `run` | 0 |
| `reads.rs` | 378 | Goes: `Waiter`, `Event`, `Run`, `Member`, `join`, `group`, `raise`. `publish` is `Link` | 0 |
| `scan.rs`, `query.rs` | 907 | Goes: `State`, `Entry`, `Work`, `Task`, `Claim`, `Grant`, park, claim, work, feeds, used, issue, step. `Query` (plus `rows`), `Wanted`, `Config`, `LinkEstimate`, stats move to `query.rs` | 165 |
| `explore.rs` | 730 | `frontier.rs` keeps the walk to rows (`Explore::new`, `child`, `advance`, `Column::descend`, `leaf_at`, `Size`). Goes: the loop of `region()`, `cut`, `Refine`, `Refinement`, `Descent`, `Cross`, `crossing`, `is_blocked`, `drive`, `project` | 300 |
| `evidence.rs`, `evidence/price.rs` | 410 | `lattice.rs` keeps `sources`, `collect`, `Source`, `Trial`, `Demand`. Goes: `Visit`'s `Stage` (Fresh, Loading, Open) and all waiting in `look` | 300 |
| `ledger.rs` | 295 | As it is, less `Form` and `Kind::Values` | 260 |
| `region/` | 936 | As it is. `lattice.rs` (243, a test) moves under `tests` | 936 |
| `condition.rs`, `condition/` | 923 | As it is | 923 |
| `plan.rs`, `plan/inputs.rs`, `plan/dict.rs` | 737 | Gains `Decl`, `List`. Loses `held`, `Packed`, the refinement cell of `Leaf`, `Dictionary::tests` | 700 |
| `batch.rs`, `fields.rs`, `aggregate.rs`, `counters.rs`, `lib.rs` | 583 | As they are; `batch.rs` loses `Urgency`, `speculate`, `Form` | 545 |
| `policy.rs`, `audit/` | 409 | `Lookahead` and its target go (the marks). The audit of slots and reads goes; `audit/evidence.rs` stays | 130 |
| `handle.rs`, `sync.rs` | 68 | Go: the host API is the core's, Loom is on `EventCount` | 0 |
| the core crate | 0 | block 280, token 220, region 120, reads 200, stage 130, event 60, scan 280, output 170, bank 150, ids 60 | 1,750 |
| **Sum** | 7,268 | facts with forms' `dict.rs`. Counted by file, so about 190 lines of inline test modules are in both columns | **6,009** |

Where the lines go: the lattice added 750 to today and `Dict` 400. The core takes 2,930 out (resolve, reads, scan,
explore, handles) and puts 2,050 back (core and frontier). The rest is waiting code in `evidence.rs`, the audit of
what no longer exists, and the lookahead. If the core crate passes 1,750, the engine is not smaller than today. Two
places can still give: `aggregate.rs` with `Measure` and `ExactI64` (129) once `Emit::Aggregate` uses the shipped
kernels (D60), and `Conclusion` in `condition.rs` (9 uses left) if judgements are masks only.

## The order, with real queries at every step
The check of every step, unless named: all `scandal-next*` tests, both oracles at 5,000 seeds, `generated_cases`
at 2,000, the DuckDB extension suites (`target/duck.sh`), and the judge at 20,000 seeds once the core is in.
1. **Merge on the old loop**: facts into forms, then into trunk. The one conflict is `evidence.rs` `collect`:
   keep facts' side and give the `Shape::Dict` branch of forms as a source whose fact is `Runs::values`. Take
   facts' deletions everywhere (list below). Real queries: all, unchanged.
2. **Carve the seam on the old loop**: `lattice.rs` with `next` and `learn` as above, `Paid` answered by today's
   slots. `Visit::look`, `Region::cut` and `Region::project` call it and keep only their waiting. No query may
   change its reads or bytes: the 21-case study's counts (not times) equal before and after.
3. **Declared work**: every place that builds a slot from a `resolve::Source` builds a `Decl` with inputs and a
   recipe instead, still run by `resolve.rs`. After this the old loop and the new one take the same `Plan`.
4. **The new loop behind `Scan::open`**, chosen for a scan when its plan holds only shapes the new loop has;
   `Worker::step` stays as a wrapper over `turn` so hosts and tests compile unchanged. In this order, each with
   `scandal-next-compare` on that reader's queries:
   a. `Struct` of resident `Leaf` (Arrow): frontier, `next`, `learn`, output, limits. No reads.
   b. `Concat` with zones and cells with inputs (Vortex): reads, `More`, evidence. Rules 13 and 16 of the judge.
   c. `Unopened`, `Dict`, separate offset and column index (Parquet): D62's ranges; DataFusion and DuckDB queries.
   d. deletes, validity, `List` (Lance, nested Parquet).
5. **Hosts**: `turn`, `land`, `next` and parking natively; `Query::rows` and `Batch::rows` with the DuckDB adapter's
   row-id path; `Emit::Unnest` from `sn-emit`; `Emit::Aggregate` stays unsupported as on trunk.
6. **Delete the old loop** in one commit: `scan.rs`' state, `explore.rs`' rest, `resolve.rs`, `reads.rs`,
   `handle.rs`, `sync.rs`, the switch of step 4. Then the floor's shapes and the 21-case study on the new loop,
   and D61's two weak spots.

From step 4 to step 6 two loops exist behind one `Scan::open`. That is the price of real queries at every step; the
old one is only a fallback for shapes not yet moved and is never extended. The alternative is one swap with no real
query between steps 3 and 4c. I would take the switch, and give it a date: gone when Lance passes.

## Deletable now, before the branches merge
- **On forms, because facts already deleted it** (else the merge brings it back): `Conclusion::decide` and `finish`
  in `evidence.rs` and `rows.rs` (16 uses), `Recheck` (7), `Pending` (3), `count_arrived` (3), `consult` (4),
  `Patience` (5), `PRIOR_REJECTION`, `FUTILE`, `MAX_SKIP` (10), `Visit::admit`. Simplest: merge facts into forms
  now and resolve these by taking facts' file.
- **On forms**: `Shape::Packed` (10 uses) if every reader now declares `Dict`; `Dictionary::tests` and
  `Dictionary::test` in `plan/dict.rs`, since facts keeps one evaluation for each dictionary, conjunct and
  generation in `Domain` (`masks`). Two caches of one result must not both arrive.
- **On facts**: `Form` (11 uses in `batch.rs` and `ledger.rs`) and `Kind::Values` (15) as soon as `Shape::Dict`
  is merged: the values are implied evidence of the shape, through `Runs::values`. `Scan::admit` (1 use).
- **On trunk and emit**: `Measure` and `ExactI64` (21 uses) go with D60 when aggregates come from `Emit`.
- **Frozen, not deletable before step 6** (the old loop needs them; no new caller may be added): `Urgency` (27),
  `Holds` (10 on facts, 28 on forms), `Grant`, `Lookahead`, `speculate`, `Refine`.

## Open, taken the simpler way
- `Paid` is a yes or no for a declaration over rows; bytes partly in flight count as unpaid for the rest only.
- The filter column of an exact conjunct is decoded under the current selection, not whole, unless the lattice
  offers the whole table over a dictionary (D62).
- A projection segment is one column over one leaf's rows; a leaf that crosses a region's cut is asked by the
  first half and found by the second through the handle of `Token::split`.
- `Ledger` keeps its one mutex at first. It is taken once for each purchase, not for each row.
- Not checked: whether `Explore`'s `Size` estimates survive without `Grant`; whether `audit/mod.rs` has checks
  of evidence that must stay; what `sn-emit`'s uncommitted work changes in `query.rs`.
