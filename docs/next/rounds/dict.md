# Dictionary columns

ColumnPlan::dict builds Shape::Dict { codes, values }. The codes plan sets
the row count. The values plan has its own coordinates, one row per entry.
For IPC and Parquet an unopened values plan gives an upper bound until its
header is read. The resolved array gives the exact count, including zero.
Codes must be unsigned. Both null codes and null entries produce null.
Every selected valid code must be below the entry count, so only null codes
are legal with zero entries. Either child can itself be a dictionary.
List and other array values work as a unit. Struct entries would need a
separate field walk and are rejected by the constructor.

A values plan owns one cell recipe. Cloning its Arc shares the key. A
common ancestor holds it across sibling visits. Each scan resolves it in
scope and keeps a mask per single-field infallible condition and generation.
Evidence and exact filtering share the mask. Sparse selections can test
fewer rows directly. Fallible expressions keep their normal evaluation order.
Consumers can keep a dictionary array or materialize its selected values.

Parquet uses a Concat of indexed pages with one values plan per chunk.
If the encoding is uncertain, the bytes of the page reveal the shape.
Packed delays this refinement to the batch, retaining the same bytes.
A coarse chunk reads its data extent and walks headers to find page rows.
Only pages overlapping candidates reach decompression. An all-coded chunk
can expose its dictionary before splitting the codes. The parquet-rs
fallback for unsupported encodings still decodes a whole column chunk.
DuckDB uses the same delayed refinement for dictionary and literal FSST.
IPC shares a values plan per dictionary ID across batches and supports
scalar entries. Lance pages and the Vortex dictionary layout expose their
code and value columns directly.

## Reader size

Rust lines in each reader’s src, including inline tests, against 67acab56.

| Reader | Before | After |
| --- | ---: | ---: |
| Arrow | 353 | 332 |
| DuckDB | 720 | 714 |
| Lance | 956 | 926 |
| Parquet | 1332 | 1268 |
| Vortex | 388 | 367 |
| Lance table | 188 | 186 |
| Iceberg | 268 | 269 |
| List | 436 | 436 |

## Checks
293 tests passed, 11 ignored. Both oracles passed seeds 0–4999. Cases with repeated
reads / metadata parses totaled 1,804 / 401 simulated and 0 / 505 threaded. The 2,000 generated
cases passed in 6,250 executions. The DuckDB extension passed eight suites.

21 cases matched hashes and rows against 67acab56. Both Ohm builds
alternated in one quiet session on node 1. Sums of medians, geometric mean CPU.

Workers | busy cores 1/0 | reads | MB | M filter rows | CPU
--- | --- | --- | --- | --- | ---
1 | 1.18/0.37 | 1555→1589 | 582.71→582.63 | 48.73→19.76 | +0.62%
8 | 6.81/0.48 | 1490.5→1582 | 584.12→583.44 | 51.80→19.90 | +1.19%
16 | 9.34/0.35 | 1575.5→1611.5 | 584.96→583.12 | 50.61→19.80 | +3.64%

Reads and 16-worker CPU miss. Waiting for output splits reads on cb_user.
Q6 uses 5.25–8.80% less CPU with code filtering. hits_phrase costs 8–17% more.

## Format callbacks and visible inputs

- Directory::lazy receives the file ordinal. Plan::lazy and Children::new
  receive a child or field ordinal and use captured physical metadata.
- Evidence::Zones receives a field path relative to the node.
- Cell::read and Cell::read_likely receive bound declared inputs and any
  earlier discoveries. Step::More requests newly discovered dependencies.
  Hints expose no handles. Cell::zones receives the metadata value.
- Plan::array gets bound inputs. Codec::dtype uses the descriptor.
  Codec::open sees the part number and bound inputs. Codec::decode sees
  opened pieces with local row ranges, masks and an execution context.
- Parquet open_with binds a decoded file. Lance footer binding gets a file,
  tail offset and bytes. Its open_columns resolver gets a physical ordinal
  and target type. Lance table and Iceberg hosts resolve object paths.
- DuckDB metadata parsers see the table and metadata blocks. Vortex stats
  conversion sees an array and execution context. No format callback
  receives a query, bound, queue or worker count.
