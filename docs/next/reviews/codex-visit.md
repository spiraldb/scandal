**Do not merge yet.** I found a new way to return wrong rows, a lost wakeup, and gaps in the failure fixes. Allocation identity is sound for live cells. Child identity is still incomplete.

I reviewed `9a293eac..b156f4e1` and the requested documents. Code observations below are verified by reading. Inputs, interleavings and consequences are inferred. No builds, tests, edits or subagents. Paths are relative to `crates/scandal-next/src`, with reader names indicating their respective `src` directories.

## Findings

**1. Critical — A nested field can borrow another field’s values and evidence.**  
`explore.rs:658–662,746–748`

`visited` matches a parent by allocation and base, without checking its depth. It then interprets equal child and requested-parent depths as a concat edge.

Reuse one struct plan `P = {y: i64, x: {z: i64}}` as both `a` and `b.c`. Project `a.x.z` first, then `b.c.y`. Let `z=0` and `y=7`. The second walk takes `x` at depth two, then its field zero, `z`. Both leaf depths match. It can return `(0,0)` or use `z`’s statistics to reject `y=7`.

Require `from.depth == parent.depth` in the parent match.

**2. High — Immediate cell failure can strand a waiter.**  
`resolve.rs:265–275,343–350,533–553`, `reads.rs:26–36,41–45,217–219`

Evidence cell A needs its own bytes and private cell B. Subscribe to both. Issue only A’s read and fail it. Clearing A drops B’s last strong reference. B’s queued read is withdrawn, and its subscription disappears without firing. A’s waiter never reaches zero. The scan can sleep indefinitely or report an internal error.

Wake on the first subscribed event and reconsider outstanding dependencies. This also addresses D33.

**3. High — Required failures can disappear, and retries can wait for nonexistent reads.**  
`resolve.rs:283–288,452–464,515–535`

Required A needs bytes and required B. B fails, then A’s bytes arrive. Delivery clears A’s urgency. The next required visit treats B’s failure as optional and retries it.

Separately, fail a speculative leaf read, then let the host lend those bytes on promotion. `missing` increments before the replacement becomes `Lent`. Nothing will deliver the missing event. The old byte charge also survives replacement.

Preserve whether the demand was required. Recompute missing inputs and adjust charges after replacement.

**4. High — DuckDB still accepts an unlisted overflow pointer on another path.**  
`duckdb/column.rs:96–102,162–173`, `scandal-duckdb-format/src/codec/string/mod.rs:637–644`

An empty `overflow_blocks` list selects ordinary decoding. A corrupt uncompressed string marker pointing into its resident data block can supply plausible unrelated bytes. This bypasses `LongStrings` entirely.

Reject overflow markers when the segment declares no overflow blocks.

**5. Medium — An abandoned split builds a nonplain child twice.**  
`explore.rs:407–409,617–620,758–761`

Cut through an unvisited chunk carrying evidence. `crossing` constructs it before discovering it cannot split there. Ordinary descent constructs it again. The exception documented in `rounds/identity.md:66–67` is wider than stated.

Keep the discovered child for descent or decline cuts through unknown children.

**6. High — Memory still follows wrappers.**  
`resolve.rs:164,325–328`, `reads.rs:292–299`, `batch.rs:318–343`, `vortex/flat.rs:123–129`

A parked decoded dictionary can outlive its charge. One small slice can retain a whole read. Conversely, another worker temporarily borrowing an input can cause unrelated output to retain it. The round reports 86 MB uncharged at eight workers (`rounds/identity.md:117–130`).

Attach credit to backing allocations and carry it through slices and decoded arrays.

## Previous findings

| Previous | Verdict |
|---|---|
| 1 | **Fixed in Vortex.** Code descent skips zones, including through chunks. Still expressible through the format API. `vortex/column.rs:42–75,93–105` |
| 2 | **Fixed.** Failed proofs cannot contribute `NotNull` through this path. `evidence.rs:295–304`, `condition.rs:218–228` |
| 4 | **Partial.** Resident bypass prevented inside `LongStrings`. Ordinary decoding remains exposed. `duckdb/overflow.rs:89–105` |
| 5 | **Fixed for declared inputs.** Field entry precedes evidence and descent shares its holds. Formats can still omit declarations. `evidence.rs:152–170,190–197`, `explore.rs:390–393` |
| 7 | **Partial.** Fresh lookup excludes failed cells. Existing dependencies still have the promotion problems above. `resolve.rs:615–636` |

I found no premature publication of crossing slots. Both cursors receive them before publication (`explore.rs:624–635`, `scan.rs:753–760`).

## What could be deleted

Delete `Dep::is_aliased` with allocation accounting. Delete the all-events waiter count and the all-sources evidence barrier together (`evidence.rs:213–223`). Keep allocation identity, stateless `Children`, and the removal of reader memo tables.