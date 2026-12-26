# Local grouping

Integer fields used directly as keys take inclusive bounds from resident
zone tables. No predicate, new read or whole-zone selection is required.
Intersect overlapping bounds, carry them through cuts and take their union
when batches join. Missing coverage leaves the key alone. Preserve existing
array statistics and mark forwarded bounds inexact. Computed keys cannot
inherit their arguments’ ranges.

The kernel reads these statistics before reducing the batch. Small domains
use direct addressing, including mixed-radix integer tuples and null digits.
An impractically wide bound still allows a tighter local range. For a small
leading integer, compare the rest on every hit and retry with the full tuple
on conflict. Compact IDs limit scattered writes above 4,096 slots. Counts
need no ID vector. A direct u32 map covering up to 16,384 slots
fits in the same space as the minimum 4,096-entry hash table.

Dictionary codes address slots directly. String hashing uses lengths and
prefixes before comparing outlined bytes. The table stores a hash, ID and
population per entry. Keys are gathered from representative rows and
compacted before export so a small result releases large string buffers.

For tuples with measures, form a mixed-radix index from dictionary codes
and single-byte ranges if the domain is at most half the batch. Reserve a
digit for null codes. Representative rows retain the original key values.
Aliases may split partials, which the host merges. This avoids string
hashing for scattered short tuples. Earlier runs alone emitted 447 MB for
Q1 DataFusion Parquet. The new path emits 42,140 bytes vs 186,714,961.

On a sole DuckDB minute key, group signed minute ordinals or 0–59 directly.
Sparse spans can still use the general table. On tuples, evaluate the minute
column once for both run detection and export. DataFusion uses its own
physical time functions. If every tick falls on a minute boundary,
use direct indexing on the quotient, still exporting original keys.
Run detection, indexing, fallback and export now reuse decoded integer
keys. The regression went from four evaluations to one.

## Sparse strings
A view retains its whole backing buffer. Sum the lengths of outlined
values and compare with retained bytes. When even unique strings plus
their counts cost less than half the backing, hash and compact. A string
dictionary with at least twice as many entries as survivors can instead
use the sparse code map, sized by survivors. C39 Parquet dropped from 52.46
and 76.77 MB to 1.85 MB, Vortex from 15.29 to 1.96 MB in both hosts.

Each batch emits partials and the host merges repeated groups.
On DuckDB Vortex Q15, 225,955 rows become 200,007 partials. The host
still calls FindOrCreateGroupsInternal and sums wide decimals. On Q6
Parquet, ZSTD_decompressSequences dominates both profiles (174 vs 163).
The samples do not isolate the cause of the Q6 regression.
