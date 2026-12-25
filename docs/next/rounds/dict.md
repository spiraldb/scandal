# Dictionary columns

ColumnPlan::dict builds Shape::Dict { codes, values }. Codes set the row
count. Entries have independent coordinates. IPC and Parquet can bound
their count until a header gives the exact length. Signed or unsigned
non-null codes must lie in [0, entry count). Null codes and null entries
yield null. Either child can be a dictionary. Lists work as a unit.
Struct entries need a field walk and are rejected.

A common ancestor holds the shared recipe across siblings. Each scan
caches masks by single-field infallible condition and generation. Sparse
selections can test rows directly. Fallible expressions keep their order.

Parquet shares entries per chunk. Packed defers subdivision to the batch
that needs the bytes. Page headers reveal row ranges and encodings. Only
candidate pages reach decompression. All-coded chunks can expose entries
before subdivision. Unsupported encodings use parquet-rs on whole chunks.
DuckDB defers dictionary and literal FSST refinement. IPC shares scalar
entries by ID across batches. Lance and Vortex expose both children.

## Reader size

Rust lines in reader src including inline tests against 67acab56.
Arrow 353→332, DuckDB 720→714, Lance 956→926, Parquet 1332→1268,
Vortex 388→367, Lance table 188→186, Iceberg 268→269, List 436→436.

## Checks before merging trunk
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

Directory, lazy and field builders receive ordinals and captured metadata.
Zones use relative field paths. Cells receive declared inputs and discoveries.
Step::More adds dependencies. Hints give no handles. Array and codec opens
bind inputs, codecs also see part numbers. Decode sees opened pieces,
ranges, masks and context. Parquet binds a file, Lance its tail and physical
columns, table hosts object paths, DuckDB metadata blocks and Vortex stats
an array and context. None sees queries, bounds, queues or worker counts.

## Merge with af070ed2

Visits enumerate zone tables and dictionaries together. Rows::values brings
the cached mask into each stretch. Exact filtering shares it. Emit keeps
encoded output where possible. D62 sharing belongs to the keyed core.
Selected codes precede inner bounds checks and lazy casts. Vortex keeps
compressed entries and accepts signed codes. Lance keeps index widths.
Failed optional refinement falls back even with chunked codes. Batches seek
packed pages and share crossing pages. Dependency counts use hashed keys.

Trials for the keyed core (review of 73358dfb) include the following.

- Fail speculative packed b before a rejects every row of a > 0 AND b = 7.
- With 100 independent entry chunks and code 0, read only the first chunk.
- Charge 32 mixed masks on 8,388,608 IPC entries and bound lookup work.
- Two filters settle rows 0–1 of four. Share codes 2–3 through projection.
- Start output on a settled first page while filtering the second.
- Price a million cold advisory entries against one candidate before I/O.
- Skip a known 1 MiB Parquet prefix for plain tails. Separate DuckDB
  validity, decompression and selected code decoding for one survivor.

Later trials cover damaged files (positive proof with code 1 for [7],
deleted DuckDB code 3 for two entries) and plain list<string> tails
after dictionary pages when Parquet adopts Plan::List.

345 tests passed including docs and URL lengths, 11 left ignored. Both
5,000-seed oracles, 2,000 generated cases, DuckDB and 21 row hashes passed.
