# Nested structs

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
