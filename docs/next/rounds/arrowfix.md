# Arrow IPC reader

All four findings reproduced in tests run against the unmodified reader.
Production Rust went from 350 to 349 lines by wc -l across src/*.rs
(codec 91 → 89, layout 161 → 141, lib 98 → 119). No core edits.

## Regressions

| Finding | Observed before | Change and result |
|---|---|---|
| 1 | The absolute-value extension over -1 produced zero batches for x = 1. | Pass the Arrow field to the array importer. The filter now returns the row. For dictionary values, change only the field's datatype. Reject struct extensions whose importer would be bypassed by decomposing the struct. |
| 3 | Selecting one of 2,048 references to a 1 MiB Utf8 value failed with “Offset overflow error: 2147483648”. | The file shares one Keys codec. Open builds a Vortex DictArray with shared values. Selection precedes output conversion and returns the original string. |
| 5 | A base and 31 single-entry deltas reached cell depth 32. The probe measured recursion directly without attempting a stack crash. | A shared header cell groups fragment descriptors in footer order. One cell per ID requests all its spans together and calls concat once, then imports the result once. Depth is 2. |
| 6 | Opening a single Int8 key referencing a 64 KiB Utf8View value shared by two batches charged 65,552 bytes. | The values cell charges its imported array once. Opening charges only keys and their validity. The same key now costs one byte. |

## Physical work

plain_projection uses seed 99, one uncompressed 1,000-row batch, nine top-level
fields, no filter and a fixed clock. It projects only u (UInt64). The file is
68,162 bytes. Counts come from the host's physical read requests.

| Read | Offset | Before bytes | After bytes |
|---|---:|---:|---:|
| Trailer | 68152 | 10 | 10 |
| Footer | 67464 | 688 | 688 |
| Dictionary header | 704 | 192 | 0 |
| Record header | 1088 | 640 | 640 |
| u data | 51456 | 8000 | 8000 |
| Total | | 9530 (5 reads) | 9338 (4 reads) |

Record headers still supply dense row boundaries. The schema gives fixed
field positions once per file. Each batch keeps its verified message and
prefix sums of variable buffer counts. Children::new builds only visited
field plans, including nested children. The first dictionary requested needs
all dictionary headers because the footer blocks omit IDs. Only the selected
IDs need bodies. Physical null counts are withheld for dictionaries and
extension fields where logical nulls may differ.

## Checks

The differential oracle reads IPC with Arrow FileReader, normalizes the
view dictionary per batch, applies absolute value independently, filters,
then compares projected values in order. Seeds 0–1999 cycle plain, LZ4 and
ZSTD. Every fiftieth seed has 32–64 batches. The view dictionary grows by
one entry per batch and includes a 2–8 KiB value. IPC files forbid dictionary
replacement and the pinned FileWriter rejects it. The writer uses Delta.

Used the shared Ohm environment, offline, four jobs and the worktree target.
The default registry sharing failed on custom-labels even after unsetting
both trust variables. Kept them unset and used cargo +ohm -Zohm-defaults=no
test -p scandal-next-arrow -- --nocapture. No workspace suite, release
benchmark, formatting run, clippy or independent review.

All ten tests passed, including all 2,000 random files. A subsequent focused
test, extension_on_dictionary_values, also passed on the same reader. It
selects the imported value 2 from a delta containing -2. git diff --check
passed. No commits were made, per code.md.
