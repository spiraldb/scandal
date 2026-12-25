| Format | Files | Present reads, bytes, leaf opens, batches | Serial reads, bytes, recipes, regions |
|---|---:|---|---|
| **Blocked** Vortex and Parquet required structs | | two fields | panic, one field left |
| Arrow IPC | 100 | 4577, 702354, 1707, 99 | 4577, 702354, 9822, 691 |
| Lance | 100 | 1503, 40777947, 1441, 127 | 1504, 40777947, 6767, 200 |
| DuckDB | 100 | 632, 10960896, 610, 159 | 806, 12795904, 5402, 394 |
| Vortex | 100 | 1561, 4280476, 3701, 100 | 1617, 4280688, 8617, 200 |
| Parquet flat | 100 | 1004, 5976542, 5075, 227 | 2068, 5966816, 18891, 420 |
| Parquet nested lists and maps | 100 | 100, 1715399, 3105, 155 | 100, 1715399, 12953, 800 |

**Interface blocker** in `scandal-next/src/seam/lay.rs:241`. The struct join pops the last array before checking for validity.
With no validity it discards a field. Only pop when validity exists. Both traces reach StructArray construction at line 246.
Vortex `serial::required_struct_keeps_its_last_field` and Parquet `serial_structs` remain failing. Nullable structs pass.
Present Stats has no recipe or region counts. Leaf opens and output batches measure different work.

The six numeric rows each cover 100 random files with a filter and projection. Both arrival orders matched the input
and present engine. Counts are for one order, identical for both. Each format also passed a separate two-process
comparison of the same file's placed tree including lazy children, mandatory openings, declarations and inputs.
Counts include cold directory reads, excluding catalog type discovery. No range was fetched twice in these runs.
Naive ignores optional refinements, evidence and retained buffers. Serial tracks every byte and issues each uncovered
span separately. Present joins neighbours. Each directory leaves one empty region per file after the last row.
Lance and Vortex have a struct root. Column boundaries cannot cut it in Naive, leaving one data region each.
Opening, decoding, joining, evaluating and emitting are separate recipes. Only More reruns a recipe here.

- Arrow's six dictionaries exposed declaration 11 vs 13 across processes. Holding them by IPC ID fixed hash order.
  The 1377 hits share dictionary inputs across 591 batches. Two footer retries per file and 198 dictionary retries explain all reruns.
- Lance 2.1 and 2.2 wrote null, inline and stored constants, mini-blocks including dictionaries and vectors,
  fixed full-zip and indexed variable full-zip. Writer compression varied byte totals between runs on the same seeds.
- DuckDB asked for cells through More. Metadata now replays missing spans in private stores, one retry per sample file.
  N linked blocks can cost quadratic verification. No cursor survives a call. An overflow continuation read as raw bytes
  overlapped another string's first block on seed 1. Each pointer now reveals a shared cell below an unopened node.
  Column holds follow block order. File holds let multiple groups reuse shared blocks, saving 252 serial recipes.
  In the separate 60-file differential test, seed 5 reread block 6 after its users left. With file holds, the final
  run reread 131072 bytes within the gap budget. Seeds 10 and 26 showed bridged blocks later needed by another read.
  The extra 112 serial blocks in the table all belonged to the ID filter, whose segment bounds the present engine uses.
- Vortex covered flat, chunked, zoned, dictionary and struct layouts, lists and structs to depth three.
  The extra 212 bytes were one 13-row ID chunk at offset 28520 on seed 83. Naive cannot use its zone proof.
- Parquet covered the generated scalar types including fixed binary, lists, lists of structs, nested lists and maps.
  Flat files included 38 with several groups, 16 without indexes and 229 mixed dictionary/plain chunks. Observed
  plain, RLE, RLE dictionary, all three delta encodings and byte stream split. Present alone read 10326 index bytes
  and skipped 600 data bytes. Serial retried 74 short footer reads. Each small nested file fit in its first read.

Ran Ohm with defaults disabled for custom-labels, DuckDB CLI 1.5.2, the five seam targets, DuckDB differential,
Vortex and Parquet differential serial tests and Parquet nested serial tests. No full workspace, generated_cases or timing runs.
