**I would not merge yet.** Allocation identity fixes the four original key collisions. It does not establish that evidence describes the right values, or that memory follows every surviving buffer. I found three ways to return wrong rows.

I reviewed committed `fb5a49db..021d0380`, ignoring working-tree changes. D22–D26 and the primitives reviews are absent from HEAD, so I read them at `8e5fbe08`. No edits, builds, tests or subagents.

Below, code observations are verified by reading. Examples and consequences are inferred. Paths are relative to `crates/scandal-next/src`, with reader names indicating their respective `src` directories.

## Findings

**1. Critical — Vortex can prune dictionary values using statistics about codes.**  
`vortex/column.rs:48–60`, `vortex/stats.rs:34–58`, `condition.rs:208–216`.

Descent into dictionary codes retains the logical column type and attaches any zoned child's evidence. Take a `u32` dictionary `[7,9]` with zoned `u32` codes `[0,1]`. The code maximum of 1 excludes both rows for `x = 7`. The type check passes.

Skip zoned evidence while descending dictionary codes. Keep evidence above the dictionary.

**2. Critical — Rejected evidence still proves absence of nulls.**  
`evidence.rs:254–262`, `condition.rs:211–215,271–289`, `tests/pruning.rs:157–176`.

A failed zone proof becomes empty, but the same table still supplies `NotNull`. Give nullable `i64` rows `[NULL,7]` an erroneous `i32` table reporting zero nulls and valid dictionary evidence `[7]`. For `x >= 0`, the dictionary can now prove both rows true. The wrong-type test uses a nonnullable field and misses this.

Discard incompatible tables before deriving **any** facts.

**3. Critical — Schema and revision identity remain unchecked.**  
`scan.rs:99–107,245–256,334–343`, `explore.rs:311–315`, `reads.rs:228–231,253–260`.

Compile `a = 7` against `(a,b)` and scan `(b,a)` with identical field types. Evidence for ordinal zero can exclude matching `a` rows. Refinement checks only row count. Separately, two scans can issue identical read IDs and accept each other's same-length bytes. Resident bytes have no revision check either.

Implement D29 (`docs/next/BOARD.md:47`). Bind conditions at opening, check refinement dtype, and make completion consume a scan-bound read. Require immutable revision identity for both read paths.

**4. High — DuckDB continuation validation is incomplete.**  
`duckdb/overflow.rs:72–74,89–103`, `crates/scandal-duckdb-format/src/codec/string/dict_fsst.rs:203–222`.

A corrupt continuation can point to the segment's already loaded data or validity block. `missing_block` follows it without calling `need`, bypassing membership validation. A plausible payload supplies unrelated string bytes.

Check every traversed ID against `overflow_blocks`, including resident ones.

**5. High — Successful evidence inputs can die before their declared scope starts.**  
`parquet/file.rs:75–77,100–107`, `duckdb/file.rs:83–99`, `evidence.rs:152–155`, `resolve.rs:659–678,714`.

Row-group evidence resolves the dictionary, index or segments before the field visit holds them. Under pressure, once the evidence parser releases its input, `trim` can evict it. Descent then reads it again.

Create the field visit before gathering its evidence. Use that visit for descent.

**6. High — Memory accounting follows wrapper references, not backing allocations.**  
`resolve.rs:160–161,305–308`, `reads.rs:287–294`, `batch.rs:308–329`, `vortex/flat.rs:123–129`.

A decoded dictionary array clones the inner array. Releasing its leaf can discharge the dictionary while a parked batch still owns its bytes. A small retained slice can also pin an entire coalesced read. Conversely, another worker temporarily holding an input makes an unrelated result retain it. Even `tests/slots.rs:178` clones the inner buffer.

Attach credit to backing storage and propagate it through slices and exported arrays. Remove `is_aliased`.

**7. High — Speculative read failure can still poison required work.**  
`resolve.rs:252–268,280–290,589–599`, `tests/slots.rs:125–136`.

A speculative dictionary read fails before anyone parses it. Its error sits in the byte dependency, while `is_failed()` still returns false. A required page requesting that dictionary inherits the error. The test fully resolves the optional slot first.

Publish terminal input failures immediately and detach failed slots from lookup.

**8. High — Pruning still waits for unrelated work.**  
`evidence.rs:180–190`, `reads.rs:26–36`, `explore.rs:663–689`.

One zone table excludes everything while another read stalls. The waiter and visit both require all sources. Output refinement can also read an entire rejected column. The existing failing regression is recorded in `docs/next/rounds/corefix.md:29`.

Wake on the first completed offer, apply it, withdraw unnecessary needs and defer output descent until filtering.

## Original ten

Checked all ten against `docs/next/reviews/codex-keys.md:9–69`.

- **1–4 fixed** by allocation identity (`plan.rs:77–98`, `resolve.rs:580–601`).
- **5, 7, 9 partial**, as above. DuckDB now retains overflow input Arcs (`duckdb/column.rs:39–47`).
- **6 fixed** for transitive ancestor retention (`resolve.rs:74–87,432–435`).
- **8 fixed** for successful speculative values through the shared lookup.
- **10 fixed** for ordinary dependency rings (`resolve.rs:504–507,540–547`, `reads.rs:325–336`). Unbounded fresh recursion remains explicitly unsupported.

## What could be deleted

Delete the Parquet and DuckDB field memo tables once the engine owns field visits. Delete the duplicate child walk in `evidence.rs:207–218`. Seal `AnyCell` so formats cannot bypass typed construction. Keep allocation identity and stateless `Children`.