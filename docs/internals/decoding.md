# Decoding

Most file readers decompress a page into one buffer, decode every value to plain form in a second, filter the survivors into a third, and convert them to the host's layout in a fourth. When a filter keeps few rows, most of that work builds values only to discard them.

In ScanDAL, a decoded page may stay encoded, selection happens during decoding where the encoding allows it, and output buffers come from the host's allocator. Output-only columns wait until every stretch touching a page has finished filtering, so the decoder knows the surviving rows up front and skips empty pages. Nested columns do the same in element space ([Lists and UNNEST](lists.md)).

## Decoded pages stay encoded

Decoding a page produces a [Vortex](https://github.com/vortex-data/vortex) array in the encoding the file used, not plain values. A Vortex file yields its stored arrays directly, and a Parquet dictionary column yields a dictionary array whose entries are decoded once per row group and shared across its pages.

Filters, functions, aggregates, and host export run on those encodings regardless of which format produced them ([Staying encoded](encoded.md)). For an unfiltered grouped count over Parquet dictionary pages, the reader never writes out a column of codes. It adds the length of each run to a counter and unpacks the remaining codes a few at a time.

## Decoding with the selection

Because we know the surviving rows up front, we pass consecutive pages that share a decoder in one call with their selection masks. The Parquet reader can then write the survivors of several pages into one buffer.

On a Parquet dictionary code page, a sparse selection skips untouched RLE runs by header and unpacks only bit-packed blocks that hold a survivor. When most blocks would be touched anyway, we unpack the span and filter the codes.

For most non-null numbers, dates and decimals, exporting to an Arrow host expands plain and dictionary pages in one pass. We allocate one buffer for the survivors and write plain values or looked-up dictionary entries straight into it. Columns with nulls use general conversion because they need a validity bitmap and carry placeholder codes that must not be looked up. Variable-length and nested types do too, because they lack a fixed stride.

## Host memory and borrowing

We allocate decompressed pages, unpacked codes, and output buffers through the host's allocator rather than a private pool. Because those buffers are reference-counted in the host's memory system, a batch can borrow values from a read or a decompressed page whenever the stored layout matches. An aligned Vortex segment, or an unfiltered Parquet `PLAIN` page of aligned non-null values, can become an output array without a copy.

Borrowing trades copies for retention. A batch can outlive the worker that produced it, so its backing page is released only when the host drops the last reference ([Memory](memory.md)). A small slice of surviving rows can therefore keep a much larger page alive. When a filter leaves few rows, we copy the survivors whenever that frees more backing memory than the copy uses.

## Limits

Parquet delta, byte-stream-split, and other encodings outside our page decoder fall back to `parquet-rs`, which decodes plain values before applying the selection. When an outside decoder allocates its own buffers, we pass them on unchanged and count their capacity against the scan budget ([Memory](memory.md)). When a stretch splits across several batches, they share their prepared pages, so a page stays alive until the host drops the last batch referencing it.

Source: [`decode/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode), [`destination/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/destination), [`coverage.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs).
