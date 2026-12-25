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
