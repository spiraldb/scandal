**Merge after fixes.** I found no new wrong-row result in the built-in readers for valid files. The seal still permits three mistakes that silently change results, and the commit introduces repeated schema comparisons that could be expensive on wide tables.

I reviewed `7a9d7ce3..05a90239` by reading the code and report. I made no edits, ran no builds or tests, and started no subagents. Performance costs below are inferred from the code.

## Findings

1. **High — Deletes can still disappear.** `crates/scandal-next/src/plan.rs:393,468`, `explore.rs:423–430`. A format can attach deletes to a nested struct. Selecting that struct produces an error, but `COUNT(*)` or selecting an unrelated column never visits it and returns deleted rows. This remains possible despite sealing. **Smallest fix:** reserve deletes for a row-group constructor whose result cannot be supplied as a field. Preserve that distinction through concat and refinement.

2. **High — Struct validity can contradict its type.** `crates/scandal-next/src/plan.rs:393–394,466–469`, `fields.rs:115–117,139–142`. A format can supply a non-nullable `s` with validity `[false,true]`. Projecting `s.x` then ignores the bitmap and exposes the first row's hidden value. The root has the same problem. **Smallest fix:** reject validity on non-nullable structs at construction. Require an explicit all-valid choice for nullable structs without a bitmap.

3. **High — A resident concat can silently lose a whole group.** `crates/scandal-next/src/plan.rs:189,385–387,476–481`. Two resident groups of 100 rows with ends `[100]` or `[100,100]` pass construction. The second group is never visited. Sorted ends alone cannot establish coverage. **Smallest fix:** for resident children, derive checked cumulative ends from their lengths. Keep explicit ends for lazy children.

4. **High — DataFusion repeatedly compares entire file schemas.** `crates/scandal-next-datafusion/src/files.rs:79–85`, `stats.rs:20,39–43,65–68`, `crates/scandal-next/src/plan.rs:437,464`. `join` already checks every file. The new `plan.get(i)` repeats that check during density detection and again for every uncached column statistic. Independently parsed equal schemas take the structural equality path. A million files and 1,000 requested columns could mean roughly **10¹² field comparisons**. Previously statistics used `children.get(i)`. **Smallest fix:** validate resident concatenations once and reuse their checked children for statistics and traversal. Preserve validation of empty files.

5. **Medium — Nested field checks lose the local schema fast path.** `crates/scandal-next/src/plan.rs:444–447`, `crates/scandal-next-parquet/src/file.rs:102–119`, `nested/mod.rs:62–83`. Previously a field was compared against its own parent's dtype. Now it is compared against the query's dtype, potentially from another file. Projecting `s.x` from a 1,000-child `s` can repeat structural comparisons for every row group in later files, even after checking the file schema. **Smallest fix:** use the immediate parent's expected dtype for structural children, retaining the bound ordinal and diagnostic name.

6. **Medium — `IS NOT NULL` demands the entire struct.** `crates/scandal-next/src/condition.rs:168–171`, `fields.rs:126–129`. The validity-only shortcut recognizes `IsNull` alone. For a nullable struct with 1,000 children, `WHERE s IS NOT NULL` can demand all 1,000 payload columns when evidence is inconclusive. This is an existing gap carried into the new binder. **Smallest fix:** recognize direct `IsNotNull` alongside `IsNull`, preserving the direct-field restriction.

7. **Medium — Equal-typed fields can still be swapped independently of their evidence.** `crates/scandal-next/src/plan.rs:331–337,401,444–447`, `crates/scandal-next/tests/sim/merge.rs:59–66`. The fixture demonstrates rebuilding a schema while copying children and evidence separately. Change `(a,b)` to `(b,a)` with two `i64` fields and the edge checks still pass if the old callbacks are reused. A predicate can prune using the wrong column. **Smallest fix:** provide one remapping operation that translates both children and evidence through the same ordinal mapping. Drop evidence if its mapping cannot be established.

8. **Low — Delete the projected and demanded index vectors.** `crates/scandal-next/src/query.rs:19–22,47–53`, `explore.rs:423–428`, `batch.rs:311–313`. Projection columns are already a contiguous prefix. Required predicates bind before advice, so demanded columns are another prefix. Constructing, sorting and deduplicating vectors buys little, and repeated `contains` calls make projection membership quadratic across wide groups. **Smallest fix:** retain two counts, iterate ranges and compare indices against the counts.

## What looks sound

- `Shape::Unopened` and the leaf-specific refinement remove genuinely invalid states. Deriving leaf dtype from the codec also removes the old deferred-error workaround.
- Exact child lengths, refinement limits and zone extent checks are worthwhile. I found no new per-row validation loop.
- Exact schema equality correctly rejects reordered files in a direct concat. Iceberg and Lance retain their separate logical-to-physical mappings. Iceberg also avoids applying physical statistics after promotion.
- Sharing reconstruction between predicates and dictionary trials is the right simplification. The overlapping nullable projection regression is worth keeping.
- The reported 21 paired cases establish matching output and physical reads. They establish no CPU or elapsed-time result (`docs/next/rounds/plan.md:33–35`).

Of the 164 added lines, I would keep the regression tests and centralized checks. I would cut the redundant index collections and avoid paying for repeated validation of immutable resident children.

**Verdict: merge after fixes.** Address the silent plan-construction failures and repeated schema comparisons first. Require paired CPU or elapsed-time measurements on wide, multi-file scans before accepting the performance claim.