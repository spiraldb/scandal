**I would not merge this diff yet.** The direction is sound, but several keys can identify different values, including evidence that can silently discard matching rows. The lifetime implementation also lets ordinary leaf dependencies accumulate outside their intended scope.

I reviewed `fb5a49db...8252a028` by reading only. I found D22–D26 and the three missing primitives reviews in local commit `8e5fbe08`. No builds, tests, edits or subagents.

Below, the cited code is verified by reading. The failing examples and their consequences are deductions, not executed reproductions. Paths are relative to `crates/scandal-next/src` unless qualified.

## Findings

**1. Critical — DuckDB metadata keys overlap.**  
`scandal-next-duckdb/src/table.rs:111–134` packs the offset into 19 bits without checking it. Yet `scandal-duckdb-format/src/header.rs:119–122,149–154` accepts blocks up to 256 MiB.

With 64 MiB blocks, metadata pointers `(block 7, part 0, offset 524304)` and `(7, 1, 16)` produce identical keys. Both offsets fit their sub-blocks. Two same-typed columns can therefore use the first column's segments and zones (`file.rs:71–90`). The debug check also passes because both read block 7.

Use the checked physical byte offset. Use the unshifted block ID for whole blocks. Delete `place`.

**2. Critical — Vortex keys identify the first segment, not the derived table.**  
`scandal-next-vortex/src/flat.rs:47–74`, `stats.rs:34–59`, `column.rs:48–51`, `holds.rs:29–45`.

Consider a zoned column `[0,0,0,0,7,7]` with zone length two, containing a zoned child over rows `2..5` with zone length one. Both can use the same min/max arrays `[0,0,7]`. Their row ends differ. The child finds the parent's table and, for `x = 7`, excludes its entire three rows, including row four. Clipping cannot repair the wrong coordinates (`known.rs:36–38`).

Key the derived table by its declaring layout's unique position. The same rule covers multi-segment dictionaries.

**3. High — Parquet page evidence has the same defect.**  
`scandal-next-parquet/src/chunk.rs:162–175`, `stats.rs:147–153,182–186`, `file.rs:58–65`.

Two columns `[0,0,7]` and `[0,7,7]` can reference identical column-index bytes with different offset indexes. Both report page bounds `[0,7]`. Reusing the first table's row ends makes `a = 0 AND b = 7` lose row one. Different offset-index inputs trip the debug assertion, but release builds reuse the slot.

Key page zones by the column chunk's identity, including its ordinal. Reject inconsistent aliases.

**4. High — DuckDB table selection uses a hash as identity.**  
`scandal-next-duckdb/src/table.rs:32–36,54–59`. The pinned `rustc-hash` 2.1.3 implementation (`src/lib.rs:193–195,263–272,307`) gives the same hash to `T¡e$aAAT¡e$aAA` and `ùrめgvùrめgv`. Their two seeded operands exchange places before multiplication.

A common ancestor holding both table opens can return the first plan twice. The comparison host opens one table outside the scan, so its measurements cannot expose this (`scandal-next-compare/src/new.rs:53–59`).

Keep table selection outside keyed opening, or use an exact catalog ordinal.

**5. High — Removing the overflow table removed validation.**  
`scandal-next-duckdb/src/overflow.rs:69–76,93–99`, previously `fb5a49db:.../overflow.rs:73–75`.

A corrupt marker naming a valid block belonging to another segment now requests and accepts that block if its checksum and string layout pass. Previously it failed before requesting it. Check membership in the existing `segment.overflow_blocks` for initial and continuation blocks.

**6. High — Private leaf dependencies can live for the entire scan.**  
`holds.rs:20–25,40–59`, `resolve.rs:388–394`, `scan.rs:585–596`.

Take a million ordinary leaves, each needing a private cell A whose input is a distinct 64 KiB cell B. Nodes without evidence or declarations reuse the ancestor's `Holds`. A is private, but its B is inserted with `stay=true` into that ancestor. Finished leaves release none of those B values. The head exception keeps admitting work. Lookup also becomes quadratic under one mutex.

Keep undeclared dependencies with their immediate consumer. Only explicitly held or independently named values need ancestor storage.

**7. High — Overflow buffers lose their memory charge while still live.**  
`scandal-next-duckdb/src/overflow.rs:84–103`, `resolve.rs:267–276,282–287,547–563`.

With 2 MiB configured, a 256 KiB block exceeds the retention allowance. Opening an overflow leaf copies its buffer handle into `Segment`, releases the input slot and charges only `size_of::<Segment>()`. A long chain therefore remains allocated after its charge disappears. Another leaf can reread the same block.

Keep the contributing slots with the opened leaf until it releases their buffers, charging each once.

**8. Medium — A speculative value can be read twice.**  
`resolve.rs:246–255,392–393,446–448`.

A leaf speculates on an undeclared cell K. Its bytes arrive. `open` requests K through `More`. Promotion searches only byte dependencies, and private lookup creates another slot. Match existing value dependencies by `CellId` too. Deleting `likely` as D19 proposed also removes this case.

**9. Medium — Failed optional loads poison later required uses.**  
`resolve.rs:263–276,508–513`, `evidence.rs:234–239`, `holds.rs:43–45`.

A transient dictionary read fails during optional evidence. Evidence ignores it, but the held failed slot survives. A required page subsequently inherits the failure without retrying. Remove failed slots from lookup after publishing to current waiters. This matches `primitives-design.md:68`.

**10. Medium — Dependency cycles leak.**  
`resolve.rs:246–255,418–424,585–590`.

A parser returning `More` for its own keyed cell installs a strong self-reference. Traversal eventually reports an error, but the reference survives scan destruction. A two-cell cycle behaves similarly. Reject the back edge and clear the offending dependencies when detecting the cycle.

## Is `shared` needed?

DuckDB needs lookup across unrelated branches. **The 1/16 allowance is unnecessary.** `policy.rs:23–24`, `reads.rs:145–147`, `resolve.rs:547–563`.

Keep a scan-wide weak index for unscoped values and retain unused successful values only while the ordinary memory budget has room. Reclaim them before denying admission. Explicitly held cells stay local. This can remove `Cell::shared`, its flag and `SHARED_PART`, while preserving reuse across unknown users.

## What checked out

- `(Key, TypeId)` separates ordinary typed cells. Ready values bypass lookup (`plan.rs:121`, `holds.rs:42`).
- Remainders and refined descendants retain their ancestor handles (`evidence.rs:138–140`, `explore.rs:173,576`).
- I found no normal lock inversion. Eviction and shutdown release slots outside the shared mutex (`resolve.rs:547–564`, `reads.rs:323–332`).
- Scans have independent registries. Revision correctness still depends on the host, including resident bytes (`scan.rs:100–105,263,343–345`). The comparison host's open file protects against rename, but an in-place overwrite remains unsafe (`scandal-next-compare/src/host.rs:86–103`).