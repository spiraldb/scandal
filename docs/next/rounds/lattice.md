# Lattice planner

[Planner and owner requirements](../planner.md)

The inventory is **55**. There are 14 shared query and data concepts, 15 physical,
6 decision and output concepts and 11 execution concepts. Lattice, Facts, Goal,
Candidate, Placed, Id, Slots and Layout add eight. The element domain adds one.
Its representation is the resolved selection from scandal-next-list. The parent
goal retains its obligation while the same pending candidate awaits a mapping,
optional evidence or an exact test. A child selection changes decode coordinates.
Only a parent interval can change ownership.

Parquet open_apart exposes list parts for supported single-leaf lists. A page
shares bytes between levels and values. Vortex's list layout declares offsets,
elements and optional validity as separate plans. Flat layouts and other readers
keep whole arrays. Both formats retain their normal footer and byte scopes.

## Work on generated files

Each cell gives **reads / bytes / codec decodes / Eval slots executed**.
The control projects every whole list from the same plan. Each scan starts
with a fresh Lattice after footer resolution. Bytes retained at open are free
to every query. The serial runner uses a constant clock. Work::Emit, mapping
decodes, opens and narrowing are outside the Eval count.

| Request on 32,768 parents | Parquet | Vortex |
|---|---|---|
| Whole lists | 1 / 231568 / 3 / 2 | 2 / 692720 / 3 / 2 |
| Nullness | 1 / 231568 / 1 / 2 | 0 / 0 / 1 / 2 |
| Length | 1 / 231568 / 2 / 2 | 1 / 203044 / 2 / 2 |
| Null or length test with length output | 1 / 231568 / 2 / 5 | 1 / 203044 / 2 / 5 |
| ANY, ALL, IN or contains, each | 1 / 231568 / 3 / 4 | 2 / 692720 / 3 / 4 |
| ANY, ALL or contains test with length output | 1 / 231568 / 3 / 7 | 2 / 692720 / 3 / 7 |
| Filtered UNNEST, first 32 matches | 1 / 231568 / 3 / 3 | 2 / 692720 / 3 / 3 |
| Sum of lengths or count of occurrences | 1 / 231568 / 2 / 3 | 1 / 203044 / 2 / 3 |
| Count of present elements | 1 / 231568 / 3 / 5 | 2 / 692720 / 3 / 5 |
| Whole list of pairs | — | 3 / 1166352 / 4 / 2 |
| Transform to the first field | — | 2 / 692228 / 3 / 3 |

The integer files use independent seeds. On these files a witness still
requires the element stream. With two separate four-element pages the
witness test reads just the first page. The equality test on zoned elements
reads only the second. In the generated 40,000-row Parquet page test the
IDs alone take 2,870 bytes. Selecting one list with those IDs takes 10,321
bytes in total. Parquet's shared levels explain why nullness saves decodes
even when a scan of every parent transfers the same bytes as whole lists.

## Verification

LIST_FILES=50 runs 50 queries on each of 50 generated files per format
in arrow_list_queries. The 5,000 comparisons use sliced Arrow lists, null
parents, empty lists, null elements, varying row selections, batch sizes,
thresholds and limits. The oracle iterates the Arrow values in occurrence
order. Vortex Sum exports zero for an all-null additive partial. A SQL host
also needs the count of present arguments to finalize a nullable sum.

The release library passes 477 tests. The existing ordered zero-column
lookahead test remains ignored. All 12 list kernel tests pass. Allocation,
lattice review, list cuts, simulation and scaling pass in normal mode.
Both 20,000-case mixed reviews pass with and without pages. All five address
checks pass for rows, reads and allocations in a temporary copy with clocks
and timing assertions removed.

Core and Tokio device tests pass, along with 2,000 generated execution cases,
20,000 generated scans and 2,000 generated parallel cases per worker count
at 2, 8 and 32. Arrow, DuckDB, Lance, Parquet and Vortex pass seam checks on
Serial and 1, 2, 8 and 32 workers. The filtered aggregate test reads across
Parquet groups with deletes and a budget of 53 survivors. All four worker
counts agree on the count and sum of lengths. The 24 serial replays over
ClickBench and SF1 lineitem match the selected-row control in counts mode.

All builds used Ohm. No timing, Loom run or independent architectural review
was performed.
