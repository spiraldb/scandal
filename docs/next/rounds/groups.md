# Local grouping

All aggregates remain pushed. A batch can emit runs, one state per row,
or indexed groups. All three have the same schema. The host merges
repeated keys, including keys split across batches.

## Before building an index
For an all-valid integer key, sample up to 256 rows across the batch.
Count equal neighbours. If half repeat, or the sample is monotone with
repeats, compare adjacent keys and emit one partial per run. A resident
range no longer forces an index. The sample never certifies equality.
For scattered keys sort the sample and count duplicates. At low density
the expected number of matching pairs scales with the square of sample
size. Below one estimated match per three rows, keep the key array and
produce singleton states. A wrong estimate costs work, never rows.
Dense dictionaries near batch size can sample canonical codes too.
Larger dictionaries already pass through, except for sparse compaction.

For tuples with a plain integer first, frequent changes in the first 256
pairs can rule out enough runs to skip the batch of flags. Other tuples
compare adjacent keys column by column. Equal dictionary codes suffice.
Aliases can split a partial. For [C19](share-groups.md), both the ID and
phrase were dictionaries on 98.7% of Vortex rows. Gather representative
codes when the string dictionary has at most as many entries as output
rows. DuckDB can reuse it across vectors but still hashes the tuple.
Compact sparse gathers to avoid retaining large backing buffers.

## Indexed groups
Resident zone bounds follow direct integer fields through cuts and joins.
Use inclusive ranges only where coverage is complete. A wide bound can
still permit a tighter batch range. Compare secondary keys on every hit
of a leading-key index, retrying with full tuples on conflict. Compact
IDs limit scattered writes above 4,096 slots. A direct map of 16,384 u32
slots takes the same space as the minimum hash table.

Dictionary codes and single-byte keys form mixed-radix digits when the
domain fits half the batch. Reserve a digit for null codes. This keeps
Q1 at 42,140 output bytes in DataFusion Parquet. A single minute key can
use dense ordinals, restoring timestamps at export. Evaluate lazy integer
keys once for detection, indexing and gathering.

A string view may retain many unused bytes. If even unique strings plus
counts cost less than half the backing, hash and compact. Sparse code
maps for strings use space proportional to survivors.

In an alternating DuckDB check, Q15 Vortex handed over 4.41 MB with
singletons versus 3.95 MB with indexing. Skipping the index won CPU.
C19 Vortex fell from 6.66M to 6.24M partials and 244 MB to 237 MB.
These are bytes retained by arrays, including dictionary payloads.
