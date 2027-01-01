# Decoding

Decompressing a page into one buffer, decoding every value to plain form in a second, filtering survivors into a third, and converting them to the host's layout in a fourth builds most values only to discard them when a filter is selective.

In ScanDAL, a decoded page stays encoded, selection happens during decoding where allowed, and output buffers come from the host's allocator. Output-only columns wait until every stretch touching a page has finished filtering, so the decoder knows surviving rows up front and skips empty pages. Nested columns do the same in element space ([Lists and UNNEST](lists.md)).

## Decoded pages stay encoded

A compressed page first decompresses into an encoded [Vortex](https://github.com/vortex-data/vortex) array of the same type and length. Filters, functions, aggregates, and host export run their kernels on that encoded array before anything asks for canonical plain values ([Staying encoded](encoded.md)).

A Vortex file yields its stored arrays directly, and a Parquet dictionary column yields a dictionary array whose entries are decoded once per row group and shared across pages. Only a consumer with no kernel for the encoding expands the array to canonical form.

## Decoding with the selection

Because we know surviving rows up front, we pass consecutive pages sharing a decoder in one call with their selection masks, letting the Parquet reader write survivors of several pages into one buffer.

On a Parquet dictionary code page, a sparse selection skips untouched RLE runs by header and unpacks only bit-packed blocks holding a survivor. When most blocks would be touched anyway, we unpack the span and filter the codes.

For most non-null numbers, dates, and decimals, Arrow export expands plain and dictionary pages in one pass, allocating one buffer for survivors and writing plain values or looked-up dictionary entries straight into it. Columns with nulls use general conversion because they need a validity bitmap and carry placeholder codes that must not be looked up. Variable-length and nested types do too, because they lack a fixed stride.

## Host memory and borrowing

We allocate decompressed pages, unpacked codes, and output buffers through the host's allocator rather than a private pool. Because those buffers are reference-counted, a batch can borrow values from a read or decompressed page whenever the stored layout matches. An aligned Vortex segment, or an unfiltered Parquet `PLAIN` page of aligned non-null values, becomes an output array without a copy.

Borrowing trades copies for retention. A batch can outlive the worker that produced it, and batches split from one stretch share prepared pages, so a backing page stays alive until the host drops the last batch referencing it. When fewer than half a stretch's rows survive, or on a Top-N or explicit row-set scan, we compare each column of a single-batch output with its detached size and copy survivors whenever detaching frees more backing memory than it allocates. Dictionaries with at least one surviving row per entry stay encoded and detach only their codes and entry buffers. See [Memory](memory.md) for who pays for each buffer and when its charge ends.

## Limits

Parquet delta, byte-stream-split, and other encodings outside our page decoder fall back to `parquet-rs`, which decodes plain values before applying the selection. When an outside decoder allocates its own buffers, we pass them on unchanged and count their capacity against the scan budget ([Memory](memory.md)).

Source: [`decode/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode), [`destination/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/destination), [`coverage.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs).
