# Joined6 integration

## Parquet SF1 T6 at one partition

Zonecut (1685866e, merged in 4bfd5d27) introduced the regression in
62eb4bab at the line that became `lattice.rs:365` on 76116636.
`f.undecided(self,r.rows.clone()).is_empty()` in `Lattice::advance`
builds masks for the remaining region to decide whether a scalar proof
should precede division. The current row group can be much shorter.
Each switch between that group and the remaining region replaces the
cached guard mask. Sparse matches in the current group then get unioned
with the untouched suffix over and over, even when division is impossible.

The prediction was that checking coverage before dividing costs one lookup.
The lookup reused a mask only when both spans were identical.
The division decision needs just the existence of an unmet required test.

DataFusion owner, one partition, Parquet SF1 lineitem. Each row is a single
`compare --plan --scan-only` run under Callgrind collecting inside `Owner::step`.
Reads and bytes are scan counters. Pieces count `Placed::piece` calls, closes
count regions and opens and decodes count Parquet `Pages` codec calls.
A decode can consume multiple pages. Ir and the inclusive cost of
`Facts::undecided` are in millions. The measured link can change read grouping.

| Revision | Reads | Bytes | Pieces | Closes | Opens | Decodes | Scan Ir | Undecided Ir |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| fused eb137373 | 367 | 48,060,043 | 50 | 49 | 1,176 | 266 | 1,278 | 2 |
| joined6 76116636 | 357 | 48,059,181 | 50 | 49 | 1,176 | 216 | 2,894 | 1,618 |
| joined6 + efff0550 | 357 | 48,059,181 | 50 | 49 | 1,176 | 216 | 1,280 | 2 |

Changing only the division question recovered the fused instruction count.
Both cut paths require visibility and use the same short-circuit test for
a missing predicate on the current span. Division already requires that
span to reach the region end. The two-group test went from four extra
guard checks to zero. All 41 aggregate tests passed.
