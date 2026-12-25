**Orchestrator's ruling (read this first).** The node stays, the present loop is replaced by the keyed core soon, so nothing structural is built into it now.
- Fix in the merge, each with a test that fails first: 1 (check and take only the entries that selected codes reach), 5 (quadratic expansion of a coarse Parquet chunk and pages kept after their last use), 11 (signed Vortex codes), 13 (a failing optional refinement must fall back), 14 (quadratic counting), 15 (keep the width of Lance indices). Also remove `Packed::collect` and the second place for refinement if that makes the code smaller without a new concept.
- Left to the keyed core, which has them by design: 2, 4, 6, 7, 8, 9, both decisions of formats. List them in dict.md as what the move must bring, with their inputs, so they become trials there.
- Later, not now: 3 and 12 (damaged files), 10 (nested Parquet comes with `Plan::List`).

**I would keep `Plan::Dict` and reject this implementation as it stands.** The main problem is that the engine turns the values plan back into one indivisible decode, and introduces a second plan walker for encodings discovered from bytes. Both lose decisions the owner wants the engine to make.

I reviewed the committed diff `91036af0..73358dfb` read-only. No builds or tests. Engine paths below are relative to `crates/scandal-next/src/`. Reader paths are relative to their respective `src/` directories.

## Confirmed — owner requirements first

1. **An unused entry can fail a valid projection.** `plan/dict.rs:78–109,160–163,194–207` (owner 10, 16, 19).
   Outer codes `[0]`, values `Dict([0,99], [7])`. The inner dictionary checks both codes, including the unreachable second entry. Projection fails instead of returning `[7]`.
   The same problem occurs with resident values containing a lazy cast of `[7i32,-1]` to `u32`. Canonicalization executes the failing cast on the unused entry.

2. **A speculative read can fail a query that never needs it.** `batch.rs:96–102,127–145`, `resolve.rs:330,457–468`, `explore.rs:406–412` (owner 10, 19).
   For `a > 0 AND b = 7`, let every `a` be negative and `b` be a packed Parquet chunk. With spare capacity, issue both reads. Fail `b` before `a` succeeds.
   The failed cell counts as done. The batch expands it before evaluating `a`, propagating its error instead of returning zero rows.

3. **A positive dictionary proof bypasses bounds checking.** `plan/dict.rs:139–144`, `evidence.rs:340–348`, `explore.rs:467–471` (owner 19).
   Non-null codes `[1]`, resident entries `[7]`, `SELECT b WHERE a = 7`. Every entry matches, so the engine proves the predicate and drops `a` from demand. It returns `b` despite the selected code being invalid. This violates `rounds/dict.md:7–9`.

4. **The values child loses independent scheduling.** `plan/dict.rs:27–32,78–101,175`, `batch.rs:264–270` (owner 9, 10, 13, 16).
   Give a dictionary 100 independently readable values chunks and one surviving resident code `0`. Construction visits all 100 children. Projection requires all 100 reads and decodes. The sparse-selection check runs after that cost.

5. **Coarse Parquet expansion is quadratic and retains past pages.** `explore.rs:398–434,603–606`, `batch.rs:127–140`, `resolve.rs:579–584` (owner 7, 8, 10).
   A compressed chunk with P pages of 65,536 rows produces roughly P batches. Each scans all P page references. The shared vector also retains opened page slots through the last expansion, preventing their earlier release.

6. **The cached masks escape memory accounting.** `plan/dict.rs:16–19,160–191`, `resolve.rs:538–541`, Arrow `lib.rs:105–106` (owner 7, 8).
   With 8,388,608 entries and 32 distinct mixed conditions, the cached bitmaps alone consume 32 MiB beyond the recorded weight. IPC can retain them across every batch of the file. Lookup and replacement also scan the growing vector, giving quadratic work across conditions.

7. **Selected code decodes lack a reusable key.** `batch.rs:277–295,365–374,407–422` (owner 7).
   Give two conditions the same four-row code leaf, with zones satisfying both on rows 0–1 and both still open on rows 2–3. If the first rejects nothing and both use survivor evaluation, the same two codes are decoded and checked twice. Projection can decode them again.

8. **Covered projections wait for unrelated filtering.** `batch.rs:94–102,252–260` (owner 10, 13, 14).
   In one batch, let evidence settle the filter on the first page and leave the second open. The first output page is eligible immediately, but the wave requests only the second filter page. This diff also removes speculation for projection-only columns across all formats.

9. **Dictionary evidence can be bought when it cannot be used.** `evidence.rs:284–293,340–348`, `plan/dict.rs:175` (owner 10, 13).
   With a cold ledger, one candidate, a usable advisory condition and a separate million-entry dictionary, admission accepts the values read. After materialization the cardinality check declines the test. An unprojected advice-only column has no subsequent exact use for those bytes.

10. **Nested Parquet still bypasses the dictionary node.** Parquet `file.rs:126–134`, `nested/mod.rs:88–111,141–159`, `nested/pages.rs:49–70`, engine `fields.rs:88–90` (owner 15, 16).
    Select only a plain fallback window of `list<string>` following dictionary pages. Its inputs still require the dictionary prefix. The engine sees an opaque array decode. This is an inherited gap, including for nested scalar leaves.

## Confirmed — other correctness and cost findings

11. **Valid signed Vortex codes regress.** Vortex `column.rs:43–48`, engine `plan/dict.rs:28`.
    A Vortex layout with `i8` codes `[1,0]` and entries `[10,20]` now fails construction instead of yielding `[20,10]`. The pinned Vortex layout accepts signed integers (`vortex-layout/src/layouts/dict/plugin.rs:102–128`). IPC already normalizes signed keys.

12. **DuckDB validates deleted codes.** DuckDB `column.rs:105–124`, `scandal-duckdb-format/src/codec/string/mod.rs:368–374`.
    Two entries including the null placeholder, codes `[1,3]`, second row deleted. The decoder requests the entire segment and rejects `3` before selection. The surviving first row should decode successfully. Even valid segments unpack every code for a single survivor.

13. **Optional refinement becomes mandatory.** `plan.rs:463–469,537–545`, `explore.rs:861–896`.
    Attach a failing optional refinement to `Dict(Concat(two readable code leaves), values)`. `coarse_bytes()` returns `None`, so the engine propagates the failure despite the readable coarse plan.

14. **Counting values dependencies is quadratic.** `explore.rs:772`, `evidence.rs:474–476`, `resolve.rs:945–950`.
    N distinct values children cause N growing linear membership searches before reading them. At 10,000 children that is about 50 million address comparisons.

15. **Lance widens every index to 64 bits.** Lance `values.rs:117–126`, engine `plan/dict.rs:194–208`.
    One million selected 8-bit codes become an 8 MB primitive buffer instead of 1 MB, although the engine already handles the original unsigned width.

## Decisions still taken by formats

**Yes.** Parquet `chunk.rs:92–96,128–174` makes a known dictionary prefix mandatory whenever the coarse chunk might contain plain pages. With a 1 MiB prefix and survivors exclusively in the plain tail, it fetches that extra MiB. The engine should decide whether to combine the two extents. An unknown prefix boundary is a different case.

DuckDB `column.rs:105–128,149–158` bundles validity, dictionary decompression and whole-segment code decoding into refinement. The format knows how to decode selected codes. The engine should decide when and how many.

I would remove `Packed::collect` and reuse ordinary plan descent after bytes reveal the shape. I would also remove the second refinement storage location (`plan.rs:192,205,406–409`) and retain one representation for optional refinement.

## Guesses and limits

- **Guess:** Holding the mask mutex through expression evaluation (`plan/dict.rs:169–190`) contributes to the 16-worker CPU miss. The measurements in `rounds/dict.md:52–62` use a different baseline and cannot establish that attribution.
- **Guess:** A parked projected dictionary can retain its full values buffer after the slot charge disappears (`batch.rs:341–344,370–384`). The alias survives visibly, but the precise peak depends on other outstanding holds.
- I found no incorrect match from an unused entry alone, no ordinary null-code/null-entry confusion, and no cross-scan mask reuse. The fallible predicate guard and dictionary identity check across mixed pages look sound. The unused-entry failure above occurs during values materialization.