# Chain: opening a wide DuckDB table

Opening is linear in the length of the metadata chain, with no change to `crates/scandal-next/src`. `Step::More` needs neither a state nor likely needs for this.

## Result

`wide`: 200 columns, 2,000 row groups, 4,096,000 rows, made again with T12's SQL. DuckDB writes with several threads, so this file has 31 blocks to open where T12's had 19, and its counts are not T12's.

| | Before | After |
|---|---|---|
| Instructions to open, M (callgrind) | 7,280 | 549 |
| Instructions of the scan after it, M | 540 | 542 |
| Dependent round trips to open, 20 ms link | 31 | 6 |
| Dependent round trips to open, link without latency | 31 | 31 |
| Reads to open | 32 | 7 |
| Bytes to open | 8,138,752 | 8,138,752 |
| Bytes of open and scan | 164,114,432 | 164,114,432 |
| One of three such tables in a file, 300 row groups: instructions to open, M | 187 | 91 |
| The same: round trips to open | 10 | 7 |
| The same: bytes to open | 2,633,728 | 2,633,728 |
| `lineitem` SF1, one column: round trips, reads and bytes to open | 2, 2, 274,432 | the same |

The engine resolves the opening cell inside a scan, and every read of a round trip is answered at once (`examples/opening.rs`). Without latency the engine rightly takes no risk, so it reads one block at a time.

Counted with `MALLOC_MMAP_THRESHOLD_=131072`. With the default, the example's own zeroed read buffers come from recycled memory more often after the change, which adds 104 M to its scan.

## Tests

- Differential test, all rows equal: 60 files (debug) and 300 files from seed 1000 (release, 5 refused as Zstandard), 8 queries each.
- All tests of `scandal-duckdb-format` pass. The other two tests of the crate pass.
- Not run: the old engine on the new file, a real store, corrupt chains, a free list or a catalog of several blocks on purpose, wall times.

## How

- **Follow, then parse once.** Every metadata sub-block starts with the pointer to the next one. The free list and the catalog have streams of their own, so all their blocks are collected through these pointers and parsed once.
- **This does not work for the directory.** Its stream goes on into what other tables wrote, and only the parser knows where it ends. Following it to its end would read other tables' metadata.
- **The directory is a chain of cells.** One cell per block holds the row groups that the block completes, and the cell of the next block. The parser state that the next cell starts from is a small `Copy` cursor and the blocks from the cursor on. Nothing that has been parsed is copied until the end, when the parts are joined once.
- **Likely blocks.** A cell is made when its predecessor has been parsed, so its `likely` can use what is known by then. The size of the row groups read so far says how many blocks are left. Before the first row group, it offers as many blocks as were read. They are the next metadata blocks of the free list, in the order of the file.
- Cells of metadata blocks are made once, from the free list, so blocks read early are the same cells that the scan uses later.

## Effect on the `More { needs, likely, state }` proposal

- `state` is not needed. The objection was that cursor snapshots would copy quadratically. The cursor is `Copy`, and each cell holds only what its own block added.
- `likely` on `More` is not needed either: a format that learns more asks for a new cell, which names its own likely needs.
- What the change would still give: DuckDB would save about 60 lines and one weighed value per block. Parquet, Vortex and Lance ask for more at most once in the readers so far (footer longer than the first read, a dictionary found late), so they would gain nothing and every parser and codec would take one more argument.

## Limits

- A row group cut by the end of a block is parsed again from its start. If one row group spans many small blocks (over about 1,600 columns with 16 KiB blocks), this repeats in proportion to the blocks it spans.
- A catalog of several blocks still takes one round trip for each. Nothing says how long it is.
- The metadata of one column in one row group is still parsed again when it crosses a block, which happens once or twice.
- The hosts in `compare` and in the differential test resolve the opening cell themselves and ignore `likely`. They get the linear parse but not the fewer round trips.
