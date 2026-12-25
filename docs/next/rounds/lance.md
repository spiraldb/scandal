# Lance files on the new engine

Crate: `crates/scandal-next-lance`, about 960 lines. It reads files of versions 2.1 and 2.2 with primitive, decimal, temporal, boolean, string, binary and fixed-size vector columns, with nulls, projection and filters. Nothing in it is async, and it uses neither Tokio nor Lance's schedulers. No core type or line of `scandal-next` was changed.

## What matters in the format

`lance-encoding` 14.0.3 writes version 2.2 by default. 2.3 is marked unstable.

| Version | Pages | Here |
|---|---|---|
| 2.0 | An older tree of array encodings | Error when a column is read |
| 2.1, 2.2 | Mini-block, full-zip, constant, blob. 2.2 adds inline constants, larger chunks and compressed levels | All but blob |
| 2.3 | The same behind another envelope, and a sparse layout that the writer chose for a nullable column | Error when a column is read |

## What is reusable

Public, synchronous and usable on a buffer:

- `EncodedBatch::try_from_mini_lance`: column metadata to typed page layouts. It takes a whole file, so one message is wrapped in an empty file. `scandal-lance-file` does the same.
- `DefaultDecompressionStrategy`: creates every decompressor for a chunk, a value or a block. This covers bit-packing, RLE, FSST, byte stream split, dictionary items, LZ4, Zstd, packed structs and vectors. This is most of the hard code, and none of it was rewritten.
- `ControlWordParser`, `DataBlock`, `DataBlockBuilder`.
- `RepDefUnraveler` and `CompositeRepDefUnraveler`: levels to list offsets and validity. Not used yet. They look sufficient for lists and structs.

Tied to its I/O trait, futures or Tokio, or private:

- `MiniBlockScheduler`, `FullZipScheduler` and the constant and null page schedulers. Their constructors and the page traits are private, and loading is a `BoxFuture` over `EncodingsIo`.
- `decoder.rs`: batch scheduling, which spawns Tokio tasks.
- `array_encoding`, which is all of version 2.0, is a private module.

Lance is on Arrow 58 and this workspace on Arrow 60. Values cross as shared bytes, without a copy and without the C interface. Only the schema uses the C interface, through `scandal_lance_file::arrow_schema`, which was split out of `schema_dtype`.

## What was rewritten, and what would be

Lines without tests. Those for work not done are estimates.

| Part | Lance | Here |
|---|---|---|
| Footer, column metadata | | 215 |
| Mini-block: chunk index, chunk framing, row selection | 1600 | 221 |
| Full-zip, fixed and variable width | 1280 | 158 |
| Constant and null pages | 1670 | 121 |
| Pages of a column, conversion to arrays | | 240 |
| Lists and structs, on Lance's unravelers | | 400 to 600, estimate |
| Blob pages | 550 | 150, estimate, after a change to the core |
| Version 2.0 | about 6200 | 1200 to 1800, estimate |
| Sparse pages of 2.3 | about 4500 | Not estimated. Wait until it is stable |

## How it maps

- File: a cell over the last 64 KB. It asks for more if the column offsets or the schema are not in it.
- Column: an unopened plan whose cell reads that column's metadata, from the footer read if it is there.
- Mini-block page: a leaf over the value buffer, with the chunk index and the dictionary as cells. `refine` needs only the index and gives one leaf per run of chunks of at least 16 KB. Only chunks with a selected row are decompressed.
- Full-zip page, fixed width: a concat of runs, by arithmetic, without an index.
- Full-zip page, variable width: a leaf that needs no index to be read whole. `refine` reads the index.
- Constant page: a leaf without bytes, or with levels only.
- Evidence: dictionaries and constants are `Values`, so a page is skipped if its dictionary has no match. The files hold no zone maps, so there is nothing else: a zone index is defined in the format's messages, but neither `lance-file` nor `lance-encoding` mentions it in its code.

## Tests

- `differential`: random types, encodings, page sizes and compression, against the rows written. 2000 files and 8000 queries passed, 568 of which opened no leaf. All page kinds that 2.1 and 2.2 write for flat columns occurred, including indexed full-zip pages (about 5700). Vectors with null elements were fixed after that sweep, and 300 more files passed on the final code.
- `vectors`: 2 and 200 elements, with and without null vectors.
- `compare`: rows equal to those of the current reader and to those written, for 11 queries on 2.1 and 2.2 files of 20,000 rows in 5 pages per column.

Lance's own `FileReader` was not run by itself. The current reader decodes with Lance's scheduler and decoder but does its own coalescing. The tests of `scandal-lance-file` were not run after `arrow_schema` was split out, but `compare` uses that crate. No instruction counts or times were taken, and nothing was run on real datasets.

## Reads and bytes against the current reader

`cargo test -p scandal-next-lance --test compare -- --nocapture`. Reads / KB, everything included, version 2.1, 34 MB file. The link estimates are 100 us at 3 GB/s and 30 ms at 1 GB/s. The new engine ran on a simulated clock that charges one latency per wave.

| Query | Current | New, 100 us | New, 30 ms |
|---|---|---|---|
| All rows, id and text | 186 / 529 | 10 / 537 | 10 / 537 |
| All rows, long strings | 11 / 13618 | 6 / 13539 | 6 / 13539 |
| One row, text | 28 / 100 | 10 / 537 | 10 / 537 |
| One row, long string | 28 / 113 | 7 / 2858 | 11 / 13574 |
| One row, vector | 27 / 98 | 8 / 834 | 8 / 20098 |
| First 200 rows, text and long string | 31 / 241 | 7 / 2762 | 10 / 14013 |
| 1 row in 1000, text | 72 / 177 | 6 / 566 | 6 / 566 |
| 1 row in 1000, long string and vector | 96 / 227 | 39 / 13999 | 8 / 33678 |
| A dictionary value in some pages | 36 / 81 | 12 / 78 | 12 / 78 |
| A dictionary value that is nowhere | 31 / 74 | 16 / 142 | 11 / 64 |
| One row with a dictionary value | 36 / 81 | 14 / 73 | 12 / 165 |

Full scans take fewer reads for about the same bytes, and dictionary filters fewer reads for between 0.8 and 2 times the bytes. Selective queries on wide columns read far too much, up to 200 times as many bytes. The causes are the first two points below.

## What does not fit

1. **Refinement is decided before the filter has run.** `Column::descend` chooses between a whole leaf and its refinement while a region is cut, from evidence alone. A format without zone maps has none, so for `id = 12345` it assumed that all 4000 rows of each page would be kept, with an expected saving of 0 bytes, and read a whole page of 2.7 MB for one string. The index and one run would be 32 KB. This was seen by printing the inputs of the rule. The choice for output columns that wait for the filter should be made again with the rows that survived. With the 30 ms link the whole page would still be right, since it costs less than another round trip. The plan types already say enough for that; it is a change to the scan. It hits every format whose pages are large and have no zone maps.
2. **Speculation is by column, not by run.** With the 30 ms link, one vector out of 20,000 read all 20 MB. The rule allows it, since a round trip is worth 30 MB there and half of the rows are expected to pass before a filter has run.
3. **Part of an index.** To find one row, Lance reads two entries of the full-zip index, 16 bytes. A cell reads the index of the whole page: 16 KB for these pages of 4000 rows. The position of an entry follows from the row, so blocks of rows with their own part of the index would do, as unopened children. But a node has one shape and one refinement, so it could not also be a leaf over the whole page that needs no index. Neighbouring blocks also share one entry, which breaks the rule that a byte is named once. Reading the whole index is acceptable unless pages have very many rows.
4. **Blobs.** The page holds a position and a size for each row, and the values are elsewhere. What to read depends on decoded values of the surviving rows. `open` may ask for more but does not know which rows survive. `decode` knows and may not ask. This needs either `decode` returning `Step`, or a second leaf stage that is given the selection. It is the only structure found that the types cannot express without reading everything.
5. **Lists.** A row may continue in the next chunk. A run of chunks can only end where the index says that no row continues, and a page without such a place cannot be refined. That fits the types.
6. **Structs.** From 2.1 a struct has no column. Its nulls are in the levels of each of its leaves, so `s IS NULL` has to read some child, and reading two children decodes the same validity twice. `Shape::Struct` has no place for validity yet.
