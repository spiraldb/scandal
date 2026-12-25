# The seam: the interface of core-shape.md as code

Branch `ngates/sn-seam`. The interface is `crates/scandal-next-core/src/seam/`. It uses no other
module of the crate.

| file | lines | holds |
|---|---|---|
| `mod.rs` | 250 | `Kinds`, `Selection`, `Buffer`, `Value`, `Failure`, `Step`, `Region`, `Made`, `Ask`, `Frontier`, `Batch` |
| `id.rs` | 185 | `Source`, `Name`, `Span`, `NodeId`, `Decl`, `Node`, `ExprId`, `Generation`, `Work`, `Key` |
| `scope.rs` | 148 | `Input`, `Inputs`, `Recipes`, `Slot`, `Layout`, `Scope` |
| `device.rs` | 67 | `Read`, `Guard`, `Device` |
| `step.rs` | 362 | `Stepped`, the serial reference core one step at a time |
| `serial.rs` | 94 | `Serial::run`, `Counts`, `Broken`, `Held`, `Outcome` |
| `extents.rs` | 98 | the reference core's bytes by source, private |

## The rule behind the types

Laying out, asking, running and closing a region writes no memory that a region of another worker
writes, except where the two share a value. It is in the header of `mod.rs`. What follows from it:

1. **Identities are plain values.** `NodeId` and `Source` are 128-bit digests and `Copy`. So are
   `Decl` and `Work`; `Key` is but for its selection. `Node::child(i)` mixes `i` into the digest.
   An id has no path and no `is_within`: nothing needed them. The digest is not cryptographic. The
   names of one scan come from one table, so a forged collision confuses only its own scan.
2. **A slot is plain data.** A scope is built with `Layout::new(at, node, rows)` and
   `Layout::slot(work, rows, &[Input], &[Span]) -> u32`, which appends to two flat lists. A scope
   of any number of slots is three lists and its recipes, and two more lists if it brings sources.
3. **A scope has one owner of its recipes.** `Layout::with(Box<dyn Recipes<K>>)` makes the `Scope`.
   The core calls `Scope::run(slot, inputs)`. A recipe borrows what it needs of a description from
   that owner, so running one counts nothing.
4. **A recipe is lent its inputs.** `Inputs { rows, under, values: &[Option<&Value>], bytes: &[K::Bytes] }`.
5. **A value is the one thing shared.** `Value` is a counted pointer, cloned to each region that
   asked.

## What differs from core-shape.md section 1

1. One type parameter. `K: Kinds` names what a core never looks into: `Selection`, `Error`, `Bytes`.
2. `enter`, `layout` and `Again` are one ask, `Ask::Enter(Scope)`. A scope's rows must lie inside
   the region that enters it, so no other region can enter the same node. It stays with each half
   of a cut while its rows meet the half. The frontier chooses the scope's number `at`.
3. Nothing is asked implicitly. The frontier lists each slot it asks, inputs before their users.
4. `Ask::Cut` is legal while asked slots are unmade. Each half has asked what the region asked in
   the scopes it holds, and each is told when it is made.
5. Everything a scope holds leaves with the last region that holds it: its keys, its values, the
   bytes that no other held scope asked for, and the names of its sources. A key may then be laid
   out and made again.
6. **Sources are brought by scopes.** A span names its source by digest. `Layout::source(Name)`
   gives the scope the object's name and revision, which is what a device needs. A span may name a
   source only while a scope that brings it is held, by its own region or by one its rows lie
   inside. So a file is named once, in the scope of the node its bytes are read below, and not for
   each page. A recipe that finds new files returns them as a value; the frontier then enters the
   scope that brings them. `Device::submit(reads, name)` lends the device the names for the call,
   and `Stepped::name(source)` is the same lookup in the reference.
7. **Nobody narrows a closed batch.** `Ask::Close(rows, emit)` is the frontier's last word on a
   region. A filter, a limit and a bound take rows before it, by what the frontier asks and closes
   with. After it a core hands the batch over as it was closed, or not at all once the host wants
   no more. It never changes `rows`, never cuts the value, and emits a batch also when no row
   passed, because the value may be an aggregate. A host that wants fewer rows than a batch has
   takes them itself. A bound that tightens later leaves a closed batch alone.
8. **Regions are claimed by rank.** `Frontier::rank(&region, &facts) -> u64`, asked once when a
   region is made, default the first row. A core claims the waiting region of the lowest rank,
   ties by first row. An ordered scan claims by row and does not ask.
9. **A frontier fails a region itself.** `Ask::Fail(error)` closes the region with an error of the
   description or of the query. The scan fails at its rows, as with a failed slot.
10. **A frontier sees how a held slot stands.** `Frontier::next` is given `&dyn Standings`:
   `standing(scope, slot)` answers `Unasked`, `Asked` or `Made` for a slot of a scope the region
   holds, whoever asked. It is a look for prices and may be out of date at once. No rule depends
   on it.
11. `Read::new(span, issued_ns, ticket)` makes a read outside the crate. `Read::guarded` adds a
   `Guard` that is told when the read is dropped without landing, which the core reports as
   `Failure::Dropped`. `Buffer::empty()` is the bytes of an empty span.

## The serial runner

`Stepped::start(frontier, clock)`, then `turn(&mut reads)`, `land(read, bytes)`, `next()`, `done()`,
`held()`, `counts()`, `name(source)` and `stuck()`. `Serial { fetch, pick, clock }.run(&frontier)`
drives it to the end, with reads landing when issued or one at a time in the order `pick` gives.
`fetch` is given the name of the source and the span.

A scan is ordered unless told otherwise: every waiting region is held at once and batches leave in
the order of rows. `Stepped::by_rank(at_once)` and `Serial::run_by_rank(&frontier, at_once)` claim
by rank, hold at most `at_once` regions, each until it is cut or closed, and hand batches over in
the order of closing.

It keeps one entry for each `Key` and each byte of a source once, while a held scope has them.
`Counts { reads, bytes, recipes, hits, regions, laid, asked }` is what a run did.
`Held { scopes, keys, values, bytes }` is what is held now.

A broken rule ends the run with `Broken { rule, rows }`. The rules it checks: a region not closed
with nothing in flight; a cut outside the region; a close with rows outside the region or with a
slot not made; `Wait` with nothing unmade; a scope outside its region or under a number still held;
an input not laid out before its user; a span of a source that no held scope brings; an ask for a
scope not held, a slot not there, a slot under a second selection, a key laid out in two scopes, or
a slot whose input is not asked.

The check on sources is weaker than the rule: it passes if any held scope brings the source, not
only one that the region holds.

Not in it, by intent: roles, the bank, a memory limit, watermarks and debt.

## Run

`cargo +ohm test -p scandal-next-core --test seam`: 9 tests pass.

- a dictionary shared by five pages under four orders of landing
- overlapping spans and `More`
- a cut while a slot is unmade: both halves are told
- a key that leaves with its last scope is read and made again
- step by step, a dropped read fails its region, and nothing is held at the end, no name either
- a batch closed with no rows leaves with its value
- the frontier fails one region itself; a page finds the shared dictionary unasked, asked or made
- a failed read fails the regions that require it
- seven broken rules, each by its name

`cargo +ohm test -p scandal-next-core --test rank`: 3 tests pass. They are the fixture of
`topn.md`, eight row groups and a scripted bound, one region at a time.

- least keys known: groups 30, 80, 79, 34, 78, 81 are read in that order, 12 reads and 4,998,108
  bytes; groups 33 and 0 close unread
- the map of least keys bought after the first group: 0, the map, then the same order, 15 reads and
  5,405,813 bytes
- the same frontier as an ordered scan: all 8 groups, 16 reads

Not covered by a test: the rules on `Cut` and `Close`, `Short` reads, optional inputs,
`Device::submit`, a scan by rank with more than one region at once.

## The plan side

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
- `naive.rs`: `Naive`, the first `Frontier`. Its first scope has all rows and brings the scan's
  objects, so every region holds it. A region then descends the plan of rows: an unopened node is
  a gate cell, a concatenation is cut at a middle child boundary, a struct is a group. For each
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

### Why Parquet runs 66,150 recipes for 2,204 reads

Pages explain it. Nothing is made twice. Measured with a wrapper that counted each laid slot by
its work and rows (not committed): in every query each pair was laid once.

| work | slots | distinct |
|---|---|---|
| Cell | 12,855 | 12,855 |
| Open | 22,033 | 22,033 |
| Decode | 27,783 | 27,783 |
| Eval | 2,387 | 2,387 |
| Emit | 1,092 | 1,092 |

The same holds for Vortex: 160 cells, 10,571 opens, 10,867 decodes, 185 evals and 103 emits, each
laid once.

A Parquet column chunk is a packed node: one cell and one read for the whole chunk, and each page
below it is a leaf that is opened and decoded from those bytes. The 2,136 regions are 1,148 row
groups and the cuts above them. That gives 1.8 chunks read for a row group, one footer read for a
query, and about 32 recipes for a chunk. `hits` is 0 because the naive frontier asks no slot twice,
not because nothing is shared. The division by row groups is arithmetic from the counts, not a
second measurement.

### What the naive frontier does not do

1. Deletes: it refuses a plan with them.
2. Refinement: `finer` is not read, so a Vortex file, whose root is one struct, is one region and
   one batch. There are no cuts inside a group.
3. Evidence: zones, statistics and Bloom filters are not laid out.
4. Bytes that a plan retains (`holding_bytes`, a footer) are not lent to recipes: they are read
   again.
5. `Step::More` that names a cell is refused. `More` is bytes only in the seam.
6. A cell that two nodes need and no node above both holds is made once for each user. The tally
   above shows no such cell in the Parquet test.
7. Only `Emit::Project` with all rows wanted.
8. It clones counted pointers of the plan for each slot, which the rule on shared writes forbids.
   The real frontier must not.
9. Objects are fixed when the scan opens. A span of `plan.rs` numbers an object of that list. For
   a recipe to bring a file (Iceberg, Lance), `plan.rs` needs a node that lists the objects that
   the spans below it number. `Placed` would carry them as it carries cells, and the scope of that
   node would call `Layout::source`. The seam is ready for it; `plan.rs` is not changed here.

## For reader authors

You do:

1. Build today's `Plan`, `Cell`, `Leaf` and `Children` from `scandal-next/src/plan.rs`, as the
   Vortex and Parquet readers do. You write no `NodeId`, `Decl`, `Key` or `Source`.
2. Be deterministic. The same file gives the same tree, with children, held cells and needs in the
   same order, each time and in each process.
3. Declare a cell that several nodes need with `holding` on the node that all its users are below,
   and hand the users the same `Arc`.
4. Keep recipes pure: the result depends only on the values of its needs, the bytes of its spans
   and its rows.
5. Name bytes as today: a span with the object's number, offset and length.
6. A plan that does not know its rows before it is opened may state `u64::MAX`. The opened plan
   states the real number.
7. Test by copying `crates/scandal-next-vortex/tests/seam.rs`. The helper is
   `crates/scandal-next-parquet/tests/common/seam.rs`.

You may not:

1. Use the old `Plan`, scan, probe, split or `IoScheduler`, or adapt to them.
2. Answer `Step::More` with a cell. If what to read next is known only after a read, make the
   cell's value a plan.
3. Edit `plan.rs`, `scandal-next/src/seam/` or `scandal-next-core/src/seam/`. Write what is missing
   in your findings.
4. Depend in a test on deletes, refinement, evidence or retained bytes.

## What other parts change when this is merged

- The judge's bridge: `Serial.fetch` takes `(Name, &Span)`. `Stepped` has the shape of its `Core`.
  A cut with a slot unmade and a key made again are in the reference now.
- The core: a scope is a `Layout` and one `Recipes`; `Scope::run(slot, inputs)` with borrowed
  inputs; ids are compared and hashed as values; names are kept as long as the scope that brings
  them.
- The reads part: `Device::submit(reads, name)`, `Read::guarded`, `Buffer::empty()`.
- The lattice's frontier: it builds a `Layout`, brings sources in the scope of the node they are
  read below, and takes rows away before `Close` only.
- Output: it hands a batch over as closed or not at all.
