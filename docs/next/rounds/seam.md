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

`crates/scandal-next/src/seam/`. A node gets its identity from where the walk places it, not from
the format.

- `place.rs`: `Placed` is a plan node with its `NodeId` and declarations. Children are numbered:
  piece `i` of a concatenation is child `i`; field `i` of a struct is child `i`; below a validity
  the values are 0 and the flags 1; a dictionary's codes are 0 and its values 1; the plan that an unopened or packed node opens is child 0; below a node of deletes the plan
  is 0 and the flags are 1; a list's offsets are 0, its elements 1 and its sizes 3. A node
  declares in a fixed order: the cells it holds (the order of `Plan::holding`) unless a node above
  declares the same cell, its own work, its validity read alone, which rows of another domain its
  rows hold (`within`, used by lists), then each cell that its work or a held cell needs and no
  node above declares. A `Need::Value` is matched to its declaration by allocation, inside one
  plan value only. `Placed::reach` is the rows of the root that can use what the node declares.
- `lay.rs`: lays a column tree out as slots of one scope and wraps today's recipes. Only the pieces
  that meet the selection are laid out. Cells and opens are asked under an empty constant
  selection, rows of another domain (dictionary values, the elements of lists) under a selection
  of that domain, the rest under the region's selection. `list.rs` lays out lists.
- `known.rs`: what a region keeps of the slots it laid out, the gates it waits for, and the names
  by which a node's slot takes its inputs.
- `naive.rs`: `Naive`, the first `Frontier`. Its first scope has all rows and brings the scan's
  objects, so every region holds it. A region then descends the plan of rows: a node that lists
  objects or holds cells is a scope that brings them, an unopened node is a gate cell, a concatenation is cut at a middle child boundary, a node of deletes lays out what
  opens its flags and goes on to its child, a struct is a group. For each group one round for
  each node of deletes above it, then one for each conjunct in written order, then one for the
  output. A round enters one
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

1. Deletes are read for every group before its first conjunct. It never lets a zone or a
   condition that cannot fail go first, because it reads no evidence.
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

## Deletes

`Shape::Deletes { child, deleted, stored }`, made by `Plan::deletes(child, deleted)` in
`crates/scandal-next/src/plan/deletes.rs`. `Plan::group` takes no deletes.

- Only a plan of rows can be given: `child` is `Arc<Plan<true>>`, and a doc test checks that a
  field does not compile. `deleted` is a column, non-null boolean, with exactly the child's rows.
  A child that is unopened is refused, because its rows are not known.
- Rows keep their addresses. The child is placed at the node's own start.
- `deleted` is a plan like any other: a concatenation with parts for groups, leaves, evidence.
  `ColumnPlan::flags(rows, set)` is the leaf for deleted rows stored as one set (a bitmap, a
  vector of positions): it is opened once and decoded for any range. `Plan::deleting(child, set)`
  is `Plan::deletes` with that leaf.
- A source that serves several files is a cell that the node above them holds; each file has its
  own node and its own leaf, which takes its rows from the cell. This is the Iceberg position file.
- `stored` is the same rows as one `Cell<RowSet>`. Only the present engine reads it, which takes a
  set at a visit (`Visit::look`), and the audit, which checks that it equals the flags. It goes
  when the present engine does. With `Plan::deletes` it is made by decoding all of `deleted`.

Producers: Lance tables and DuckDB wrap the row group; Iceberg wraps the data file, so a file has
one leaf of flags and no cell for each group.

The naive frontier lays out what opens the leaves of `deleted` in a scope at the node, before any
cut, and asks nothing there. A key is laid out in one scope, so two groups that share a blob need
its open in a scope that both hold. `Naive` is the only frontier that relies on this, and it
relies on it for this one thing. With a core that finds a node reaching beyond a region by its
identity, whether it is entered before or after a cut, laying it out before the cut is a
convenience. Each group then decodes its own rows of the flags and takes
the deleted rows from its selection, in a round before the first conjunct. A part of the flags
whose plan is not open is laid out by the group that reads it, so two groups cannot share such a
part with this frontier.

Tests, `crates/scandal-next/src/seam/tests.rs`, on the serial runner in both orders of landing,
rows compared with what was written:

| test | data reads | reads of deletes |
|---|---|---|
| two groups under one blob, with and without a filter | 2 | 1 |
| flags in two parts, one a blob and one resident and all false | 2 | 1 |
| flags in two resident parts | 2 | 0 |
| one blob of positions held above two files, a leaf for each | 2 | 1 |

Run after the change, all passing: every test of `scandal-next` with the `audit` feature (237 in
the library, the simulator, the doc tests with the `compile_fail` above); the tests of the
Iceberg, Lance table and DuckDB readers, which read deletes with the present engine; the serial
tests of Parquet and Vortex. The reader crates and the DataFusion provider were checked with their
tests. Not built: `scandal-duckdb-adapter`, where one pattern changed. No reader test reads
deletes on the serial runner: only the four above do.

Not done:

1. Zones before deletes. The test asked for, where zones make reading the deletes needless, needs
   a frontier that reads evidence. The naive one reads none, so the lattice frontier must show it.
   What the plan gives it: the flags are laid out and not asked, and a group that closes before
   its deletes round never asks them.
2. The declared number of deleted rows is not on `deleted`. It is the exact sum of the flags: the
   sum of a boolean is its count of true values, and `count(*)` of a group is its rows less that
   sum, with no read. It is declared as ordinary zones of `deleted` when a zone table has exact
   sums (`ngates/sn-exact`); no field is added to the node. Lance and Iceberg still check the
   declared number when the blob is parsed.
3. Nested nodes of deletes are read by the naive frontier, one round each. The present engine
   keeps one set for a stretch of rows, so the inner one replaces the outer there. No producer
   nests them.

Equality deletes fit the node as it is. `deleted` is a column of the child's rows, and nothing
says it must be stored: a leaf whose inputs are the child's key columns for the same rows and the
cell of deleted keys gives the same flags. What is missing is outside the node: a leaf's inputs
are cells and bytes today, not another column's rows, so that leaf needs the columns of a sibling
as an input. That is one more kind of `Need`, and it is not built.

## Validity

`Shape::Validity { child, valid, joined }`, made by `ColumnPlan::nullable(child, valid)` in
`crates/scandal-next/src/plan/validity.rs`. `Shape::Struct` is `{ fields }`.

- `child` is a column that is never null, `valid` a non-null boolean column with the same rows,
  true where the row has a value. The node's type is the child's, nullable. Both are plans like
  any other, with pieces, leaves and evidence of their own.
- A struct that can be null is its fields under a validity: `Plan::structure(rows, dtype, fields,
  Some(validity))` builds that. A plan of rows cannot be given a validity.
- `joined` is today's leaf that decodes values and validity as one column, set with
  `.joined(plan)`. It is a `Joined`, which only `scandal-next` can read: the present engine does, as
  it reads `stored` of deletes, and the audit checks that it equals the two halves. Nothing on the
  seam reads it. It goes when the present engine does. A validity over a struct has none: the
  present engine walks it.
- The node holds the cells that both halves and the joined leaf need, so each is declared once.

Producers:

| reader | under a validity | validity in the leaf |
|---|---|---|
| Arrow IPC | a column of a batch that has a validity buffer | a column whose batch has no validity buffer, dictionaries |
| DuckDB | each data segment of a fixed-width column that may be null | strings (a dictionary segment marks nulls in its codes, and overflow strings), blobs, UUID, `UHUGEINT` |
| Parquet, Lance, Vortex | nullable structs only | every column: definition levels and encodings carry it |

A DuckDB validity segment that is constant has no block, so its half needs no read. An Arrow
batch without a validity buffer has no nulls, and says so as a zone with a null count of 0: that
is evidence, and a frontier that reads none (the naive one) reads the values to learn it.

The naive frontier: a field that a conjunct uses only directly below `is null` or `is not null`
is read as its validity alone (`Lay::validity`), a slot of its own under the node's second
declaration. Below a validity node that is the `valid` plan; below a concatenation the pieces'
validity joined; below any other leaf the column is decoded and its validity taken. A column that
is wanted whole is its values and its flags joined by a `MaskedArray`, which copies nothing. A
decode is laid out once for a declaration, its rows and a selection, also when the validity was
asked alone before.

Tests, `crates/scandal-next/src/seam/tests.rs`: a required struct of one field keeps it; a
nullable struct is its fields under a validity; `b is not null` with `b` projected reads the
validity and then the values under the narrowed selection, and a count of it with nothing
projected reads no values (reads by object, validity then values: `[0, 2]`). The Arrow and DuckDB
tests on the serial runner (`tests/seam.rs` of each) have a number that may be null, filtered by
`is null` and `is not null` and projected, against the present engine and what was written.

Run after the change, all passing, 447 tests: `scandal-next-core`; `scandal-next` with the `audit`
feature (240 in the library, the simulator, the doc tests); every test of the Arrow, DuckDB,
Vortex, Parquet, Iceberg, Lance and Lance table readers. The DataFusion provider, the list reader
and the comparison crate were checked with their tests. Not built: `scandal-duckdb-adapter`. Not
run: `SCANDAL_CASE_COUNT=2000` (the old engine is not touched), clippy, Loom.

### Measured

One column of the 3,339,715 trips of a month of New York taxi data, on the serial runner with
reads landing as issued. `apart` reads the two halves, `joined` reads the joined leaf as the
present engine does. Both in one process, rows equal. The knob that read the joined leaf on the
seam, and the two tests that measured, are in commit `9e3f08d3` only: nothing on the seam reads
`joined`. `passenger_count` has 132,675 nulls, all in three stretches of rows; `fare_amount` has
none. DuckDB: the table written by DuckDB 1.5 with its defaults, 30 row groups. Arrow: the two
columns written as an uncompressed IPC file of 51 batches of 65,536 rows.

| file | column | query | rows | reads | bytes | recipes | thread time, apart ÷ joined |
|---|---|---|---|---|---|---|---|
| DuckDB | `passenger_count` | projection | 3,339,715 | 9 / 9 | 2,109,440 / 2,109,440 | 241 / 154 | 0.89, 1.03, 0.98 |
| DuckDB | `passenger_count` | `is null`, nothing projected | 132,675 | 3 / 9 | 536,576 / 2,109,440 | 150 / 185 | 0.13, 0.11, 0.12 |
| DuckDB | `passenger_count` | `count(x)` | 3,207,040 | 3 / 9 | 536,576 / 2,109,440 | 176 / 211 | 0.13, 0.13, 0.13 |
| DuckDB | `fare_amount` | projection | 3,339,715 | 31 / 31 | 7,876,608 / 7,876,608 | 263 / 176 | 1.01, 1.00, 1.02 |
| DuckDB | `fare_amount` | `is null`, nothing projected | 0 | 2 / 31 | 274,432 / 7,876,608 | 147 / 205 | 0.10, 0.10, 0.10 |
| DuckDB | `fare_amount` | `count(x)` | 3,339,715 | 2 / 31 | 274,432 / 7,876,608 | 176 / 234 | 0.11, 0.10, 0.10 |
| Arrow | `passenger_count` | projection | 3,339,715 | 107 / 107 | 26,753,227 / 26,753,227 | 165 / 156 | 0.94, 0.96, 0.99 |
| Arrow | `passenger_count` | `is null`, nothing projected | 132,675 | 104 / 107 | 25,201,331 / 26,753,227 | 207 / 210 | 0.96, 0.97, 0.96 |
| Arrow | `passenger_count` | `count(x)` | 3,207,040 | 104 / 107 | 25,201,331 / 26,753,227 | 253 / 256 | 0.95, 0.94, 0.97 |
| Arrow | `fare_amount` | projection | 3,339,715 | 104 / 104 | 26,728,978 / 26,728,978 | 156 / 156 | 0.99, 1.06, 1.02 |
| Arrow | `fare_amount` | `is null`, nothing projected | 0 | 104 / 104 | 26,728,978 / 26,728,978 | 207 / 207 | 0.96, 1.05, 0.98 |
| Arrow | `fare_amount` | `count(x)` | 3,339,715 | 104 / 104 | 26,728,978 / 26,728,978 | 258 / 258 | 0.99, 0.99, 1.01 |

Each pair is apart / joined. `count(x)` is `x is not null` with nothing projected. The DuckDB
reads of the last two rows of each column are the table's metadata.

A projection reads the same bytes in the same number of reads either way. It runs more recipes
apart on DuckDB, three more for a segment: the validity's open and decode, and the join.

Thread time is what the kernel counts for the thread that ran the scan, summed over 60 rounds in
which the two ways take turns and change who goes first, in a release build without LTO; the
three numbers are three runs of the process. It is a ratio, no time is reported. The three Arrow
rows of `fare_amount` are the same plan both ways, since no batch has a validity buffer, and
show what the measure cannot tell apart: 0.96 to 1.06. The projections with validity apart lie
inside that.

An Arrow batch costs two reads here, its message and the column's buffer, and a third for a
validity buffer; the file's footer is two more. To answer `passenger_count is null` the values of
48 batches are read: only three of the 51 have a validity buffer, and the naive frontier does not
read the zones that say the others have no null. A frontier that reads evidence needs none of the
51 reads of values for `fare_amount is null`.

Not measured: instructions (no callgrind or `perf` counters on the machine), any other reader,
compressed IPC.

Not done:

1. Open for the core: a validity that was read alone is decoded again with the values when the
   selection has narrowed since. `b is not null` with `b` projected reads the validity's bytes
   once and decodes it twice. The decoded flags are a slot that the region still holds, so a core
   that shares slots should keep them and narrow, as the naive frontier does for a whole column.
2. `not (x is null)` and null-ness below any other expression read the column.
3. A struct's validity is not used to skip its fields.
4. No test reads a validity through zones: a batch or a segment that its statistics say has no
   null is the lattice's to show.

## Objects

`Plan::with_objects([(number, Object { name, revision })])` in
`crates/scandal-next/src/plan/objects.rs`; `Plan::objects()` reads it. Any node may list objects,
as any node may hold cells. It is not a shape: no engine walks through it, and the present engine
does not see it.

- A span names its object by a number. The nearest node that lists the number says what the
  object is: the node of the span's own work, then the nodes above it. A number that no node
  lists is one of the objects the scan was opened with, counted from 0, and otherwise an error
  of the region that reads it.
- A cell's spans are numbered where the cell is declared: at the node that holds it, and
  otherwise at the first node that needs it. A blob held above two files numbers the objects
  above them, whatever the files list.
- So a plan that a recipe makes from a manifest numbers its files as it likes and lists them on
  its root. Nothing asks the host for a number.
- The same name and revision are the same bytes in any scan: `Source` is their digest.

On the seam, `Placed` carries the listings as it carries declared cells (`Placed::sources()`,
and `Placed::declared(cell)` gives the cell's), and `Lay` resolves every span through them,
also those a recipe asks for with `More`. The naive frontier enters a scope at a node of rows
that lists objects, with the cells the node holds, before any cut below it: that scope brings
the names, and every region below holds it. A column that lists objects brings them in each
scope that reads it. A scan that is given no object has no first scope.

Producers: the Iceberg reader lists every data and delete file of the snapshot on the directory,
by its path; a file is written once, so the revision is empty. The Lance table reader lists the
files of a fragment on the fragment's plan, which a cell makes when the fragment is visited: these
are found while reading. Both still take the number from the host, because the present engine
gives its reads to the host by number; a reader for the seam alone would count them itself.

Tests:

| test | where | what |
|---|---|---|
| a manifest brings the files it names | `seam/tests.rs` | the scan knows one object; its plan lists two more as 7 and 9; one read each |
| the nearest listing says what a number is | `seam/tests.rs` | two files list 0 as their own data and 1 as another object; the blob held above them is read from the scan's object 1, once; the other object never |
| 300 random Iceberg snapshots | `scandal-next-iceberg/tests/snapshot.rs` | serial runner with no object given, every file read by name; rows equal what was written, with position deletes and deletion vectors |
| shared positions | same | one read of the shared position file by name |
| Lance tables | `scandal-next-lance-table/tests/table.rs` | every scan of the tests again on the serial runner with no object given; columns and counts equal the present engine's |

Run after the change, all passing, 449 tests: the same crates as for validity, with the Iceberg
and Lance table tests now also on the serial runner. The naive frontier reads no evidence, so on
one Lance scan, where the present engine reads no file at all, it fails on a deletion file that
was damaged on purpose; the test allows a failure there and only there. Not built:
`scandal-duckdb-adapter`. Not run: clippy, Loom, `SCANDAL_CASE_COUNT=2000`.

Not done:

1. The host still resolves a path to a number and, for Lance, to a length.
2. Open: a footer read from the end of a file whose length is not known. A span is an offset and
   a length, so a manifest that gives no length needs a read "from the end", which the seam does
   not have.
3. A listing of many files is one scope with all their names. A directory of 100,000 files with
   names of 120 bytes costs about 15 MB in that scope's `Layout` (32 bytes and the name for each
   source), next to about 19 MB for the plan's own `Object`s, and entering it digests each name
   twice, copies it and inserts it in a map: on the reference cores a scan of it took 136 ms of
   thread time more than the same scan with no listing, 1.4 µs a name, in 40 turns taken in one
   process. Part of that is the reference core's alone: it walks every name it holds each time a
   scope closes. The frontier that cuts a directory should bring a file's name in the scope of
   the file.
4. Listing on a column is laid out but no reader uses it and no test reads through one.

## Lists

`Shape::List { offsets, elements, sizes }`, made by `ColumnPlan::list(dtype, offsets, elements,
sizes)` in `crates/scandal-next/src/plan/list.rs`.

- `offsets` is a non-null integer column with one more row than the list has: list `i` is the
  elements from offset `i` to offset `i + 1`. With `sizes`, a non-null integer column with a row
  for each list, `offsets` has a row for each list too, list `i` is `sizes[i]` elements from
  `offsets[i]`, and lists may overlap and stand in any order.
- `elements` is a column of the list's element type whose rows are the elements. It is a plan
  like any other: pieces, leaves, a dictionary, evidence, a struct with a node for each field.
- A list node is never null. Lists that can be null are a list below a validity:
  `ColumnPlan::nullable(list, valid)`. Every part is taken by name, in the plan and in the slot
  that puts the list together, never by where it stands.
- The present engine does not read the shape: it refuses it, and reads a list as a whole leaf.

Placement: offsets are child 0, elements child 1, sizes child 3; the flags are child 1 of the
validity node above. The rows of the offsets and of the elements are not the list's rows, so
`start` counts in their own domain. `Placed::reach` is in the root's rows for every node: the
node's own rows where they are the root's, one for one, and for the offsets, the elements, a
dictionary's values and all below them the rows of the list or the dictionary. That is the
reach the core's sealing takes for a slot (`core-owner.md`). It is coarse below a list: a piece
of the elements reaches every row of its list node, not only the rows whose lists hold its
elements, because which those are is data. `Lay` refuses to lay a node out for rows that its
reach does not meet.

The naive frontier reads the lists of a selection in three steps (`seam/list.rs`):

1. The offsets, under the boundaries of the selected lists: both ends of each run. With sizes,
   the offsets and the sizes of the selected lists. This is the slot of the node's `within`
   declaration, and its value says which elements the selected lists hold.
2. That value is a gate, as the cell of an unopened plan is: the region lays out what is below
   only once it is made, since which elements to read is data.
3. The elements, under a selection of their own rows: each element that a selected list holds,
   once. Lists that hold nothing read no element. The list is then put together from the new
   offsets and the elements that were read.

A slot is asked under a selection of its own domain. The core never looks into a selection, so
nothing in the seam changed for this.

### What a query on a list needs, and who decides

The plan declares the parts and the planner chooses what to compute from which. The splitter
(`crates/scandal-next/src/split/`) names the parts of an expression: `Input::Length`,
`Input::Validity`, `Input::List { valid, offsets, sizes, elements, reduce }`. The lattice that
lays them out is not in this branch, and the naive frontier evaluates an expression on the whole
list, except null-ness. "Read" below is what the goal needs when the planner uses the parts.

| goal | the plan declares | read | the planner chooses |
|---|---|---|---|
| `length(l)` | the offsets, or the sizes, as a column; the flags of the validity above | offsets at the boundaries of the selection, or sizes alone, and flags; no element | to take lengths from offsets or sizes (`Input::Length`) |
| `l is null` | the flags of the validity above; none for a list that is never null | flags; nothing for a list that is never null | nothing: the naive frontier does this |
| a condition on elements, `any` or `all` of it | the elements as rows of their own, with their zones; `within`, which says which elements the lists of a selection hold | offsets, the elements of the selected lists (all of them without a gate when every row is selected), flags | whether to go through `within` or to read the elements whole; to reduce the result to rows by offsets (`reduce`); whether a zone of the elements can refute rows |
| `contains(l, v)` | as above, the condition being equality; zones and Bloom filters of the elements | as above | as above |
| unnest | the elements as rows of their own, `within`, lengths from offsets for the columns that repeat | offsets, the elements of the selected lists | output whose rows are elements: `Emit` gives rows of the root only, so this is not built |
| a field of a struct inside the elements | the field is a node below the elements with its own declaration and reach | offsets and that field's elements; no other field | to put the list together from offsets and one field (`Input::List` with the field as `elements`) |

A zone of a piece of elements says nothing of a row by itself: a list may lie across two pieces,
and the piece's reach is the whole list node. It refutes rows when the planner maps elements to
rows through offsets, or when the list node is no wider than the piece, as a Parquet page is.

### Parquet

`scandal_next_parquet::open_apart` gives the plan of `open` with a list of plain values in parts
(`crates/scandal-next-parquet/src/nested/list.rs`); `open` gives the present engine a list as one
leaf. A window of a list column, the whole chunk or the pages that the offset index gives, is a
packed node. Its cell reads the window's bytes once and decodes the repetition and definition
levels. That gives the offsets and the flags, which are resident, and a leaf of the elements,
which decodes the values from the same bytes. Lists of lists, lists of structs and lists inside
structs stay whole leaves.

Levels and values are in the same pages, so every part of a window needs the window's bytes:
length and null-ness save the decoding of values, not the read. With the column by page, a
page that no selected row lies in is not read.

### Tests and counts

`crates/scandal-next/src/seam/tests/lists.rs`, on the serial runner with the naive frontier, reads
landing as issued and last first. Each part of a list is in a file of its own; reads are by file:
keys, offsets, flags or sizes, first piece of elements, second piece.

| test | reads |
|---|---|
| all eight lists | `[0, 1, 0, 1, 1]` |
| the lists of rows 5 to 7, all in the second piece | `[1, 1, 0, 0, 1]` |
| two rows whose lists hold nothing | `[1, 1, 0, 0, 0]` |
| a count of the null lists | `[0, 0, 1, 0, 0]` |
| `is null` of lists that are never null | `[0, 0, 0, 0, 0]` |
| lists with sizes, rows 3 and 4, whose elements are in the first piece | `[1, 1, 1, 1, 0]` |
| lists of structs, two rows | every field of the elements, once |

Also there: `length` and `contains` as conditions, the constructor's refusals, the reach of the
offsets, the elements and a piece of them in the second of two groups (`8..16`), and a field of a
struct of elements as a node with its own declaration.

`crates/scandal-next-parquet/tests/lists.rs`, on the serial runner with `open_apart`: random files
with `id` and a list `l` of integers or strings, lists and elements nullable or not, one to 3,000
rows, pages of version 1 and 2, with and without a dictionary, Snappy or none, with and without
an offset index. Five queries a file (no filter, a range of `id`, `l is null`, `l is not null`;
either column or both projected), compared with arrow-rs. Each is run on the plan as opened and,
where a column has pages, on the plan with every column by page. 60 files by default: 300
queries, 220 also by page. 700 more files were run once: 3,500 queries, 2,255 also by page. All
equal.

40,000 lists of up to eight integers, 7,914 of them null, 1,000 rows to a page, every column by
page:

| query | rows | reads | bytes | recipes |
|---|---|---|---|---|
| every list | 40,000 | 35 | 227,108 | 422 |
| the list of one row, found by `id` | 1 | 2 | 9,393 | 16 |
| the ids alone | 40,000 | 1 | 2,870 | 3 |
| the ids of the null lists | 7,914 | 36 | 229,978 | 145 |

The one row costs the ids and one page of lists. The null lists cost every page's bytes and no
decoding of values.

Run after the change, all passing, 491 tests: `scandal-next-core`; `scandal-next` with the `audit`
feature; every test of the Arrow, DuckDB, Vortex, Parquet, Iceberg, Lance and Lance table readers.
The DataFusion provider, the list kernels and the comparison crate were checked with their tests.
Not built: `scandal-duckdb-adapter`. Not run: `SCANDAL_CASE_COUNT=2000` (the old engine is not
touched), clippy, Loom, any timing.

Not done:

1. Splitting an expression over the parts on the seam. The plan and the splitter name the parts;
   the frontier that lays them out is the lattice. Nothing here tests length, a condition on
   elements, `contains` or a field of the elements read through the parts alone.
2. Unnest: no output in the elements' rows.
3. The elements of null lists are read when the lists are projected: the naive frontier does not
   read the flags first and narrow.
4. The Parquet element leaf decodes the levels a second time, through arrow-rs's record reader.
   A decoder of values alone over the level runs removes that.
5. Parquet zones of the elements (the column index of the leaf) are not on the plan in parts.
6. The naive frontier takes no refinement, so through it a Parquet list column is read by whole
   chunks; the test builds the plan by page itself.
7. The reach of a piece of offsets is the whole list node, as for elements. It could be the rows
   whose boundaries the piece holds, which the plan knows without reading.
8. No Vortex, Lance or DuckDB list is lowered in parts.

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
5. Name bytes as today: a span with the object's number, offset and length. A file that your
   plan finds is listed with `with_objects` on the plan it is read below, by a name a device can
   read and a revision that changes when its bytes do.
6. A plan that does not know its rows before it is opened may state `u64::MAX`. The opened plan
   states the real number.
7. A list stored as offsets and elements is `ColumnPlan::list`, below `ColumnPlan::nullable` if
   it can be null. The present engine refuses that plan, so give it only to a frontier on the
   seam, as `open_apart` of the Parquet reader does.
8. Test by copying `crates/scandal-next-vortex/tests/seam.rs`. The helper is
   `crates/scandal-next-parquet/tests/common/seam.rs`.

You may not:

1. Use the old `Plan`, scan, probe, split or `IoScheduler`, or adapt to them.
2. Answer `Step::More` with a cell. If what to read next is known only after a read, make the
   cell's value a plan.
3. Edit `plan.rs`, `scandal-next/src/seam/` or `scandal-next-core/src/seam/`. Write what is missing
   in your findings.
4. Depend in a test on refinement, evidence or retained bytes.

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
- Producers of deletes: `Plan::group(rows, dtype, fields)`, then `Plan::deleting(Arc::new(plan),
  set)` or `Plan::deletes(Arc::new(plan), flags)`. Readers of `Shape::Struct { deletes }` match
  `Shape::Deletes` instead and go on to `child`.
- The lattice's frontier: deletes are a node above the group. Their flags are required before a
  condition that can fail; see `Naive::gone` for the smallest form.
- Readers of `Shape::Struct { fields, validity }`: a struct has fields only, and a nullable one is
  below `Shape::Validity { child, valid, .. }`. `Plan::structure` keeps its arguments.
- A reader that stores validity apart from values: `Plan::nullable(values, flags)?.joined(leaf)?`,
  where `leaf` is the leaf it makes today, and `holding` for the cells that they share.
- The lattice's frontier: null-ness of a column is `Placed::nullable()` and the declaration
  `Placed::valid()`. It cannot read `joined`.
- Hosts of the seam: `Naive::open` may be given no objects when the plan lists them; a device
  reads by `Name` only. `seam::Object` is `plan::Object`. `Placed::root` takes the scan's objects
  and `Placed::declared` also gives what the cell's spans number.
- Readers that find files: `plan.with_objects(...)` on the plan that the files are read below.
- The judge's bridge and every device: `Stepped` settles a landing by the read's ticket. A read
  that lands after its scope has left settles nothing, also when the same bytes were asked for
  again.
- Every exhaustive match on `Shape`: `Shape::List { offsets, elements, sizes }`.
- The lattice's frontier: `Placed::list()` gives the offsets, the elements and the sizes;
  `Placed::within()` is the declaration of the slot that says which elements a selection of lists
  holds; `Placed::reach` is what a slot's reach is given from. A node has one declaration more, so
  the `Decl` of every cell it needs is one higher. `Lay::column` and `Lay::validity` take an
  `Of`, the rows a column is read for and whether they are the region's.
- The splitter: `Child::list_index` gives a list's validity the number 2. In the plan the flags
  are those of the validity node above the list, as for any column, and no child of the list.
- Hosts that want lists in parts from Parquet: `open_apart`. `open` is unchanged.
- `scandal-next` depends on `scandal-next-list`.
