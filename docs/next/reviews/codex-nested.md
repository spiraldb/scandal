**Do not merge yet.** I found four ways to return wrong rows, including two with valid queries and correctly formed nested data. I found no new hang.

I reviewed `8acfb57b...ngates/sn-nested` at `aa607382`. I read D16–D26 and the primitives reviews from repository history because they are absent from this checkout. The findings below are inferred from verified code paths. I made no edits, builds or test runs.

File references are relative to `crates/scandal-next/src` unless otherwise specified. Vortex references use the pinned `f76caba` source.

## Findings

**1. High — NaN statistics can prove a predicate true beneath a null struct.**

`condition.rs:182–220,515–537` suppresses null counts beneath nullable ancestors but retains NaN counts. The pinned Vortex `vortex-functions/src/pruning/mod.rs:146–152,184–190` proves `is_nan` true from either an all-NaN count or `AllNan`. Neither proof requires a null count.

Take two rows with `s` validity `[false, true]`, physical `s.x = [NaN, NaN]`, and a zone reporting two NaNs. `WHERE is_nan(s.x)` returns both rows. Only the second qualifies. This contradicts `docs/next/rounds/nested.md:18`.

**Fix:** Suppress zone satisfaction whenever a participating field has a nullable ancestor, as specified in `docs/next/DESIGN.md:57`. Keep safe falsification.

**2. High — Reconstructing filter inputs loses observable struct validity.**

`condition.rs:327–349`, `fields.rs:126–143`, `batch.rs:239–243`. `ScanMasks` narrows a `Select` to its included fields (`crates/scandal/src/compile/mask.rs:606–636`). `nest` then makes every enclosing struct non-nullable.

For `s = [null, {a: null}]`, evaluate `is_null(select(["a"], col("s")))`. The first row should pass. Both reconstructed structs are valid, so neither passes. Vortex preserves the selected struct's nullability (`vortex-functions/src/select.rs:129–150`). The same reconstruction is used for dictionary proofs at `condition.rs:247–258`.

**Fix:** Preserve validity at each reconstructed struct level. A smaller immediate fix is to demand the whole input struct for nested `Select` expressions.

**3. High — A projected zero-width struct loses its deletes.**

`fields.rs:99–112`, `scan.rs:240–253`, `explore.rs:348–363,435–436`. A non-nullable empty struct contributes zero columns. Consequently the scan never visits its plan.

Give a two-row root a field `e: {}` with a resident delete of row zero on `e`. Project `e`. Both rows are synthesized. The branch explicitly permits field deletes (`docs/next/DESIGN.md:59`). This is a new case involving a **projected** field, separate from the existing problem with unrequested fields.

**Fix:** Make empty structs participate in descent through the existing validity path, synthesizing all-valid when absent. Longer term, put deletes exclusively on row-bearing nodes.

**4. High — Exact filtering can silently use the wrong field after schema reordering.**

`scan.rs:236–249`, `batch.rs:240–243`, `fields.rs:129–139`. Ordinals are resolved against the plan, but `nest` labels the resulting arrays using the condition's original schema.

Compile `s.a > 0` against `s:{a,b}` and reuse it on `s:{b,a}`, with `b=1,a=-1` and no evidence. The scan reads `b`, labels it `a` and accepts the row. The base already lacked schema validation, but its exact filter used the plan's names (`8acfb57b:batch.rs:239–245`). The new relabeling creates this silent failure.

**Fix:** Reject conditions whose bound root dtype differs from `plan.dtype` in `Scan::open`.

**5. Medium — `with_validity` silently discards a supplied bitmap.**

`plan.rs:227–232`. Apply it to a `Concat` of nullable structs whose children omit validity, supplying `[false,true]`. The method succeeds and both rows appear valid. A caller can make the same mistake on an unopened struct.

**Fix:** Delete `with_validity`. Accept validity directly in `Plan::structure`, making the attachment point unambiguous.

**6. Medium — Struct null tests can fail on entirely unnecessary data.**

`fields.rs:105–112`, `batch.rs:217–221,235–243`. For `WHERE s IS NULL`, provide a readable validity bitmap and an unreadable payload child. The child becomes required, and its failure aborts a query answerable from validity alone. The author acknowledges the extra reads at `docs/next/rounds/nested.md:24`, but the consequence includes unnecessary errors.

**Fix:** Recognize direct struct null tests and demand only the struct's validity and nullable ancestors.

**7. Medium — A fully pruned scan can retain every validity page.**

`fields.rs:71–78`, `explore.rs:397–427,494–500,594–605`. Filter `s.a < 0` over a million aligned validity and data pages. Give every data page resident evidence that its minimum is zero. The validity column comes first and appends a leaf. The data column excludes the page. The loop advances without freeing the validity leaf. No batch is cut, so normal cleanup never runs before the end. Lent buffers can also remain pinned (`resolve.rs:145–157`).

**Fix:** When exclusion advances the start of an empty batch, discard leaves ending before the new start.

## Checked and found sound

- Ordinary nested projections apply every nullable ancestor's mask, including structs of structs (`fields.rs:68–95,115–123`).
- Duplicate projections preserve output order. Overlapping `s`, `s.a` and `s.b` share physical columns and decoded arrays (`scan.rs:240–254`, `batch.rs:155–165,287–299`). Vortex permits duplicate field names.
- Evidence paths advance at struct boundaries and retain their depth through concatenation and refinement. Validity leaves do not receive value predicates (`evidence.rs:131–134`, `explore.rs:539–542,578,607–620`).
- Validity plans inherit the enclosing row base, check their length, and use the same batch clipping and leaf-relative masks as data (`explore.rs:612–620`, `batch.rs:323–333`).
- Vortex slot zero and field-slot addressing match the pinned layout implementation (`crates/scandal-next-vortex/src/column.rs:69–88`).

The most useful simplification beyond deleting `with_validity` is to make the reconstruction of filter inputs preserve the same struct semantics as projection. The separate `nest` convention is where those semantics currently diverge.