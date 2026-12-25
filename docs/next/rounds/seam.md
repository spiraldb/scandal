# The seam: the interface of core-shape.md as code

Branch `ngates/sn-seam`. The interface is `crates/scandal-next-core/src/seam/mod.rs`; the serial
reference core is `seam/serial.rs`. Neither uses any other module of the crate.

## What differs from core-shape.md section 1

1. One type parameter. `K: Kinds` names the three things the core carries and never looks into:
   `Selection`, `Error` and `Bytes`. `Bytes` is a `Buffer` (length, slice, concat), so a reader's
   buffers pass through without a copy.
2. `enter`, `layout` and `Again` are one ask, `Ask::Enter(Scope)`. A scope names its plan node, its
   rows and its slots. Its rows must lie inside the region that enters it. It stays with each half of
   a cut while its rows meet the half. The frontier chooses the scope's number `at`; inputs and asks
   name slots as `(at, slot)`.
3. Nothing is asked implicitly. The frontier lists each slot it asks, inputs before their users. An
   input that is not asked is a broken rule, not a hidden ask.

## The serial runner

`Serial { fetch, pick, clock }.run(&frontier)` runs any `Frontier` on one thread: one entry for each
`Key`, each byte of a source read once, reads landing when issued (`pick: None`) or one at a time in
the order `pick` gives once nothing else can run. It returns the closed regions in the order of their
rows and `Counts { reads, bytes, recipes, hits, regions, laid, asked }`.

A broken rule ends the run with `Broken { rule, rows }`. The rules it checks: a region not closed
with nothing in flight; a cut outside the region or while it waits; a close with rows outside the
region or with a slot not made; `Wait` with nothing unmade; a scope outside its region or under a
number still held; an input not laid out before its user; an ask for a scope not held, a slot not
there, a slot under a second selection, a key laid out in two scopes, or a slot whose input is not
asked.

Not in it, by intent: roles, the bank, a memory limit, freeing of scopes, watermarks and debt.

## Run

- `cargo +ohm test -p scandal-next-core --test seam`: 4 tests pass (a dictionary shared by five
  pages under four orders of landing; overlapping spans and `More`; a failed read; six broken rules).
- Not covered by a test: the rules on `Cut` and `Close`, `Short` reads, optional inputs.

## The plan side (part 3)

`crates/scandal-next/src/seam/`. `plan.rs` and the readers are unchanged. A node gets its identity
from where the walk places it, not from the format.

- `place.rs`: `Placed` is a plan node with its `NodeId` and declarations. Children are numbered:
  piece `i` of a concatenation is child `i`; field `i` of a struct is child `i` and its validity
  comes after the last field; a dictionary's codes are 0 and its values 1; the plan that an
  unopened or packed node opens is child 0. A list will have offsets 0, elements 1, validity 2 and
  sizes 3. A node declares in a fixed order: the cells it holds (the order of `Plan::holding`), its
  own work, then each cell that its work or a held cell needs and no node above declares. A
  `Need::Value` is matched to its declaration by allocation, inside one plan value only.
- `lay.rs`: lays a column tree out as slots of one scope and wraps today's recipes. Only the pieces
  that meet the selection are laid out. Cells and opens are asked under an empty constant
  selection, a whole-domain decode (dictionary values) under all its rows, the rest under the
  region's selection.
- `naive.rs`: `Naive`, the first `Frontier`. A region descends the plan of rows: an unopened node
  is a gate cell, a concatenation is cut at a middle child boundary, a struct is a group. For each
  group one round for each conjunct in written order, then one for the output. A round enters one
  scope holding the columns it reads first and its `Eval` or `Emit` slot. A column that an earlier
  round read is narrowed, not read again. No evidence, no cuts but pieces.
- `mod.rs`: the engine's kinds: `Rows` (a `RowSet` with a digest of its runs), `Bytes`, and
  `Arc<VortexError>`.

### Run

`a_filter_and_a_projection_return_the_rows_of_the_present_engine`, in
`crates/scandal-next-parquet/tests/seam.rs` and `crates/scandal-next-vortex/tests/seam.rs`: 40
generated files, 4 queries each, on the serial runner, reads landing at once or in a random order.
Rows are compared with the present engine and with what was written. Both pass.

| reader | queries | selective | reads | bytes | recipes | hits | regions |
|---|---|---|---|---|---|---|---|
| Parquet | 160 | 68 | 2,204 | 4,156,143 | 66,150 | 0 | 2,136 |
| Vortex | 160 | 61 | 6,569 | 6,886,980 | 21,890 | 0 | 320 |

Not run: `SCANDAL_CASE_COUNT=2000`, the present engine's own tests after the three small edits
(`cargo check -p scandal-next` passes), clippy, any timing.

### What the naive frontier does not do

1. Deletes: it refuses a plan with them.
2. Refinement: `finer` is not read, so a Vortex file, whose root is one struct, is one region and
   one batch. There are no cuts inside a group.
3. Evidence: zones, statistics and Bloom filters are not laid out.
4. Bytes that a plan retains (`holding_bytes`, a footer) are not lent to recipes: they are read
   again.
5. `Step::More` that names a cell is refused. `More` is bytes only in the seam.
6. A cell that two nodes need and no node above both holds is made once for each user. This is
   why `hits` is 0 above.
7. Only `Emit::Project` with all rows wanted.
8. It clones counted pointers of the plan for each slot, which the rule on shared writes forbids.
   The real frontier must not.
