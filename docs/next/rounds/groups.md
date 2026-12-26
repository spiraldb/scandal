# Local grouping

Each batch emits keys and mergeable states. The host merges repeated groups.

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
need no ID vector. Compatible integer measures share a checked sum.

Dictionary codes address slots directly. String hashing uses lengths and
prefixes before comparing outlined bytes. The table stores a hash, ID and
population per entry. Keys are gathered from representative rows and
compacted before export so a small result releases large string buffers.

For tuples with measures, bound string combinations by multiplying dictionary
sizes or one-byte ranges, including nulls. Hash if at most half as many
combinations as rows. Q1 DataFusion Parquet fell from 447 MB with runs
to 41 KB. DuckDB emitted 26 KB. The original scans emitted 187 MB.

## DuckDB C34 and C35 repeat
With the archived du2 and newdu binaries, each query returned 10 rows
from 8,974,421 partials. Both versions read 129,580,265 bytes in 83 requests.
C34 emitted 976,356,520 bytes, C35 976,356,684. Five alternating runs in
one quiet.sh session gave process CPU medians of 3,554 → 3,728 ms (+4.9%)
and 3,097 → 3,196 ms (+3.2%). The [earlier pair](groups-paired.csv)
showed +19% and +9%. Neither magnitude repeated. The revised rule checks
adjacent strings in each batch where the old rule could skip after a
failed trial. Equal export bytes do not count these comparisons.
The repeat does not establish a regression above the 5% threshold.

## Sparse strings
A view retains its whole backing buffer. Sum the lengths of outlined
values and compare with retained bytes. When even unique strings plus
their counts cost less than half the backing, hash and compact. A string
dictionary with at least twice as many entries as survivors can instead
use the sparse code map, sized by survivors. C39 Parquet dropped from 52.46
and 76.77 MB to 1.85 MB, Vortex from 15.29 to 1.96 MB in both hosts.

[Earlier matrix](groups.csv) and [new host pairs](emit.csv) report process
CPU and encoded output before host conversion. Shared backing counts once
per batch.
