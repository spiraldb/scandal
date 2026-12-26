# Nested format plans

| File | Struct | List | Large list | List view | Fixed-size list |
|---|---|---|---|---|---|
| IPC | children and flags | offsets and elements | i64 offsets | i32 or i64 offsets and sizes | separate flags, scalar child |
| Lance 2.0 | legacy pages unsupported, including flat | same | same | — | — |
| Lance 2.1 and 2.2 | scalar fields with parent flags | scalar elements | i64 offsets | — | existing vector codec |
| Parquet | separate fields, cheapest flag source | scalar or struct of scalars | i64 offsets | — | — |

IPC visits the schema in physical order but interprets each field at its own node length.
Types without a Vortex representation occupy a Null schema slot. Requesting that field fails.
The planner accepts only DType::List in ColumnPlan::list. Fixed-size lists retain their
native type with a value leaf and independent validity until that contract expands.
The ignored `fixed_list_with_implicit_offsets` shows the failed plan construction.
An unsupported struct child can be skipped just like an unsupported root.

Lance 14.0.3 records physical leaves for 2.1 and 2.2 in
`reader/structural.rs`. The mini-block index counts items, the page counts
parents and the repetition and definition streams also include invisible
markers. Full zip interleaves control words and value bytes. Constant pages
can store the scalar separately from both level buffers. The same Lance
unraveler supplies list offsets, child flags and struct flags for all three.
Each column has its own page boundaries. Each mini-block has flags over
its own slots. The 8192-row large-list case checks a filter starting in
the middle of a block and the projection of a nullable multi-block struct.
Structs without a null mask can open any child independently. This lowering
handles one layer above scalar leaves. No Lance I/O or scheduler is used.

2.0 instead numbers parents too (`versions/v2_0/mod.rs`). It needs a legacy
ArrayEncoding decoder even for flat inputs, separate offset columns with
per-page null adjustments and item counts, and struct header handling.

600 IPC files and 600 Lance files passed four serial projections apiece,
against slices of the Arrow batches given to their writers. Lance also
checked whole files through the audit reader. The Lance cases alternate
versions, including mini-block, full zip and constant pages.

Parquet `open_apart` gives each physical leaf of a list its own levels
and encoded values. Sibling fields can have different page cuts. A shared
cell decodes levels once for offsets, sizes, validity and element locations.
Resident offset and column indexes with definition histograms supply both
parent and element coordinates. Without them the packed plan retains a
refinement, which this planner can miss on an output-only column. Forcing
all offset indexes through a page-at-a-time opening made a dense scan
take 2,821 reads. Keeping the coarse choice and grouping consecutive
payloads of the same kind gives one read, 231,568 bytes and three codec
calls for `any_test` in `arrow_list_queries`.

600 Parquet files with nullable point structs passed four projections each.
Counts below are reads / bytes / decode calls with the footer already held.

| Fixture | Projection | Counts |
|---|---|---|
| IPC, 8192 parents | id / list / struct / all | 1/32768/1 · 4/142012/4 · 4/67584/4 · 9/242364/9 |
| Lance 2.1 | id / list / struct / all | 24/18264/16 · 13/103244/64 · 48/49296/64 · 85/170804/144 |
| Lance 2.2 | id / list / struct / all | 22/16604/16 · 24/91440/96 · 48/48455/64 · 94/156499/176 |
| Parquet review | all / none / last list / last id | 50/219115/192 · 0/0/0 · 1/276/4 · 1/276/1 |
| Parquet points | both fields / x only / sibling s.id | 128/139264/256 · 64/69632/192 · 1/13032/2 |

The last list page is already in the trailer. The one read also occurs for id alone.
For parent 2047 the list adds exactly one 4383-byte page (2/4659/4
against 1/276/1). Moving the indexes outside the trailer restores a
280512-byte excess. The ignored `parent_filter_external_indexes` reproduces
this missing output refinement in the lattice. The older `open` reader still
requires whole-list values. Use `open_apart` with the lattice.

A nullable struct shares the smallest compressed child path. The Arrow
fallback and the split reader have different cell results, so `Anchor`
keeps the original cell alive for either kind. If that path is a list,
the parent's flags come straight from its levels. A null probe on a
one-list struct uses one codec call against four to return the list.
The counts are engine decode calls. They exclude computation inside cells
such as level parsing, decompression and dictionary setup.

## Checks on this branch

The three crate suites used local `cargo +ohm -Zohm-defaults=no test`,
`NESTED_FILES=600`, `LIST_FILES=50` and the default differential counts.
The randomized file tests are `random_nested` in Arrow and Lance and
`split_points_against_arrow` in Parquet. The Parquet differential target
passed (19 passed, one ignored). The four Parquet list tests passed too.
The three randomized tests passed again after adding assertions on work
and varying the filter on the point lists. Together they compare 7200
projections. The suite totals include the failures detailed below.

| Suite | Passed | Failed | Ignored |
|---|---:|---:|---:|
| Arrow IPC | 20 | 1 | 1 |
| Lance | 14 | 0 | 0 |
| Parquet | 69 | 6 | 4 |

* IPC `read::dictionary::bounded_delta_depth` reports 3 against a limit of 2.
  The same test failed at the starting revision, 3f058c91. The ordinary
  2000-case IPC differential passed.
* Parquet `listsreview` fails `sparse_delete`, `unnest_struct_of_lists`,
  `validity_over_struct_chunks`, `nullable_dictionary_values` and
  `arrow_differential`. That last test builds plans directly and reports
  the same 22 visibility errors in 4096 cases as the review. The file
  reproducer `listsreview_file::unnest_path` still reports missing child 1.
  These tests are unchanged in intent. No planner changes here.
* The two new ignored reproductions above were run explicitly. Both fail
  as described. No wall-time comparisons or malformed-file campaign.

# Earlier struct round


Decision 6 of [T8](../T8.md) for structs, in the core, the toy format, the oracle and the Vortex reader. Lists stay leaves in parent rows.

## What the core does now

- `fields.rs` is new. `Path` is an owned field path. `Query.projection` and `Condition::fields` are paths, and `prove` takes tables by path. No format sees any of it.
- A wanted field is made from *columns*: one for each field that is no struct, and one for each nullable struct on the way or inside, which says where that struct is not null. Columns are shared, so `s.a` and `s.b` read the validity of `s` once, and `s` next to `s.a` reads `a` once. Batches, the ledger and exploring work on columns as they did on root fields.
- `Shape::Struct` has `validity: Option<Arc<Plan>>`, set with `Plan::with_validity`. Booleans over the same rows, never null, and a leaf like any other. Without it no row is null.
- The descent of a column takes the field at each struct and the row at each concat, in any order. Nodes on a shared path are visited once per column. Each asks only for evidence on its own field, so no table is evaluated twice.
- A condition gets a struct that holds only the fields it reads. Each field is null wherever a struct around it is.

## Null rules

A child may hold any value where its struct is null, and statistics may count it.

- Bounds stay sound and still rule rows out: a null row does not pass a comparison.
- Null counts of a field below a nullable struct are not used. So nothing is proven true there, `is null` is never proven false, and a set of values is also tried with null.
- "Never null" is only learned for fields with no nullable struct around them.

## What does not fit or is not done

- A struct that a format has as one leaf is an error. The rule in `Shape::Struct` is that a field of struct type always has struct shape. A format with whole struct arrays can offer a structure whose fields take the array as a shared value. The Vortex reader does not do this yet, and fails on a flat layout with a struct type when it is read.
- `s is null` reads all of `s`. It needs only the validity. The condition would have to say that it reads nothing else.
- A condition on `s.a` and `s.b` together is proven by tables at or above the root struct only. Below it each column sees its own field.
- A nullable struct that never holds a null loses all true proofs. A zone table with a null count for the struct itself could give them back.
- Statistics in a Vortex footer are used for fields of the root only. The zones of nested fields are used.
- The Parquet reader still has flat columns only.

## The oracle

The toy tables have `n: {x, y, t: {z}}` and `m: {w}`. `n` and `t` are nullable, `n.x` and `m` are not. Children hold values where their struct is null, and statistics and dictionaries count them. Row groups differ in whether evidence for a nested field is at the row group, at `n` or at `t`, in whether the validity of a struct without nulls is left out, and in whether a struct is behind an unopened node. Filters, bounds that tighten, division behind a guard and projections use nested fields and whole structs.

| Run | Result |
|---|---|
| Simulator, 10,000 cases from seed 100,000 | pass |
| Threads, 10,000 cases from seed 200,000 | pass |
| Naive reader, 10,000 cases from seed 1 | pass |

Wrong rules put in on purpose, simulator, 4,000 cases from seed 7,000,000:

| Wrong rule | Failing cases |
|---|---|
| Null counts of a field below a nullable struct are used | 236 |
| Sets of values ignore a nullable struct around the field | 23 |
| A field is not null where its struct is | 2,104 |

The second was not seen until the toy had a field that is not nullable inside a nullable struct. For a nullable field another rule, "never null is only learned without a nullable struct around", hides it.

## Vortex reader

A struct layout becomes a struct at any level, and slot 0 is its validity. The root now takes the same path. 300 random files with structs up to three levels deep, four queries each, agree with the reader of Vortex itself: 303 selective queries, 69 that opened no data, 845 that return a nested field. By default the test runs 60 files, because it is slow in a debug build.

On 50,000 rows of three random `Int64` fields, `s.b` alone reads 400,232 bytes and `s` reads 1,201,292.

## Lines

Core source without tests: about 430 added and 220 removed, of which `fields.rs` is 160 and `explore.rs` 31 added and 17 removed. Vortex reader: 35 added and 26 removed.

## nestedfix

Review 3 stays with D27. A projected non-nullable empty struct has no physical columns. The cursor can cut with no leaves and the struct builder gets the explicit row count. That also means it skips child shape and row-count validation, including a short child. Nullable ancestors still contribute validity.

Before changing the core, the nested unit filter passed the two existing tests and failed all eight new probes.

| Review | Failure observed |
|---|---|
| 1 | Two rows proven true by the all-NaN zone, expected zero proven. |
| 2 | Selecting x from s then testing for null returned 0 instead of 1. A dictionary containing 1 proved both rows false instead of neither. |
| 3 | A temporary test projected a one-row empty struct in a two-row root. The batch synthesized two rows. Removed the probe and left this path alone. |
| 4 | Open accepted conditions bound against a,b on a b,a plan. |
| 5 | The bitmap applied to a concat was ignored. The null test returned 0 instead of 1. |
| 6 | The direct null test failed with "bad read" on the payload despite resident validity. |
| 7 | At least five references to the validity codec accumulated during aligned per-page exclusion, tripping the live-reference bound. |

The nine nested tests now pass. The constructor takes optional validity directly, including on each struct inside a concat. The filter builds a pruned root with the projection builder, retaining the validity of each struct. A direct struct null test stops at the struct. Dictionary proofs try each possible first null separately. Open checks the bound root type. Zone satisfaction skips tables below nullable ancestors and pruning advances the leaf queues even before the first batch.

The toy now includes n.t.u, a float below both nullable structs. Predicates include NaN tests, comparisons and null tests over varying selections within boolean expressions. The oracle also tries binding the same filter with the root, n or t reordered and requires rejection before running the ordinary case. The 400-predicate comparison with Vortex passed. All 10,000 simulated cases starting at 100,000 passed with 798,326 reads, including 258 cases with injected read failures and 744 cancellations. Waste counters agreed where comparable. The probe still saw repeated bytes in 5,350 cases and metadata parsed twice in 3,280.

All 10,000 threaded cases starting at 200,000 passed with 722,580 reads, 219 cases with injected read failures and 754 cancellations. The probe reported repeated metadata parsing in 3,334 cases.

Each reversion used the same 2,000 simulator cases starting at 100,000, all passing with fixes in place.

| Reverted finding | Failures | Example seed |
|---|---|---|
| 1, allow zone satisfaction | 17 | 100053 |
| 2, restore nest for exact and dictionary evaluation, keeping direct null tests validity-only | 106 | 100063 |
| 4, allow a different bound schema | 475 | 100003 |

The full scandal-next library suite passed 44 tests. The known a_chunk_that_describes_itself failure remains, with 160,000 output bytes read before the filter ran instead of zero. The old engine's generated_cases suite was excluded by the round rules. No formatting, clippy or commits.

All four scandal-next-vortex differential tests passed with SCANDAL_CASE_COUNT=300 for both randomized tests. The nested run had 303 selective queries, 69 that opened no data and 845 returning a nested field. Reading s.b took 400,232 bytes and s took 1,201,292. The Vortex build used cargo +ohm -Zohm-defaults=no with both trust settings unset because unsetting them alone still hit the custom-labels sharing error. The Parquet and scaling constructor call sites were updated but their suites were not run.
