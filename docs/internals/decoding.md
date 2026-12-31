# Decoding

Once bytes reach memory, turning them into values takes CPU time and memory bandwidth. Decompression, decoding, filtering, dictionary expansion and layout conversion can each copy values on their way to the *host*, the query engine or program ScanDAL runs inside. ScanDAL decodes columns in *pages*, the smallest pieces a format decodes alone (Parquet's term; other formats have their own). We wait for filters across misaligned pages before decoding columns used only for output, write selected values straight into host memory, and repeat late materialization inside nested lists. Decoding here means producing an array in memory, which can still be compressed: [Staying encoded](encoded.md) describes how filters, functions and aggregates work on dictionaries and runs.

## Misaligned pages

Consider a Parquet table `orders` filtered on `status = 'refunded'` while projecting `customer` and `amount`. To hide a round trip, ScanDAL may fetch `customer` and `amount` pages alongside `status` ([I/O scheduling](io.md)), yet decoding them still waits for the filter so empty pages need no decompression. When a format sizes pages by encoded bytes, columns have different boundaries: in a 1,000,000-row group, `status` may hold 20,000 rows per page while `customer` holds 14,000 and `amount` holds 30,000.

We divide each file into *stretches*, ranges of rows filtered together, aligned to the pages of whichever paged filter column has the fewest pages (or the column with the fewest pages if none is paged). A projected page therefore often straddles several stretches.

If each stretch decoded every page it touched, a straddling page would decode once per stretch. Instead, each page needed only for projection counts its rows in stretches still filtering. Each stretch subtracts its overlap on completion, and the last to finish decides whether to decode. If no overlapping stretch kept a row on that page, we skip the page; otherwise they share one decode over the union of surviving rows and slice their own shares into output.

![Pages of three columns over 40,000 rows, with the rows that pass the filter](../assets/misaligned-pages-light.svg#only-light)
![Pages of three columns over 40,000 rows, with the rows that pass the filter](../assets/misaligned-pages-dark.svg#only-dark)

*Figure 1. The filter on `status` keeps three groups of rows. The second page of `customer` waits for both stretches and is decoded once, for the rows that either of them kept. The last page of `customer` and the last page of `amount` are never decoded.*

## Writing into host memory

Rows leave the scan in *batches* that can outlive the *workers* (host threads running the scan) producing them. We allocate stitched reads, decompressed pages, dictionary codes and output values through the session allocator. A batch can therefore borrow aligned Parquet `PLAIN` values directly from a read or a decompressed page. The last reference determines when the allocator can reuse the storage ([Memory and caching](memory.md)).

Writing straight into host memory can also remove the temporary code array on dense dictionary pages. When the consumer accepts deferred decoding, each piece of a run of projected Parquet dictionary pages can keep its encoded form. Each piece must start at a page boundary, have no nulls and keep at least one row in 32. In that case, the Parquet reader leaves the codes bit-packed or run-length encoded alongside each page's selection bitmap. When assembling output or exporting to Arrow, ScanDAL can allocate one host buffer across compatible adjacent plain and dictionary pages and unpack those codes straight into it: selection, bounds checking, dictionary lookup and Arrow decimal widening happen in one pass. Hosts that prefer dictionary vectors unpack bounds-checked codes into host memory on demand.

Plain pages can skip an intermediate buffer too. Non-nullable Parquet `PLAIN` pages compressed with Zstd where every row survives can inflate straight into host-allocated output for byte arrays and, on little-endian machines, 4- and 8-byte fixed values.

## Lists as a second row space

A list column with separately addressable elements spans two row spaces: parent rows holding offsets (and lengths, for Arrow list views), and element rows in their own pages with their own statistics when available. Decoding starts in parent space. For surviving parents, we decode the start and end offsets of each slice, or its start and length for a list view. These give us the element positions. Queries needing only list length or nullability finish here without reading element pages.

Parquet has no offsets. It stores a repetition and a definition level beside each leaf value, and the reader has to derive the lists from them. We read every leaf of a nested column as if it were a flat column, with the same page decoders, and turn the levels into offsets and validity for each enclosing list. When the page index records how many lists start on each page, a page can be read and decoded on its own. Without it, or when a list continues on the next page, the column is decoded in order.

When elements are needed, late materialization repeats in element space. Pushed-down element filters check element page statistics first to prune unread pages. When the only output is `list_contains` against a non-null literal on an unfiltered, non-nullable top-level list of non-nullable integers, we scan remaining element pages in order and skip a parent's remaining elements after the first matching page. For `UNNEST` on a list of structs with separately readable fields and a pushed-down element filter, we decode filtered fields first and other projected fields only for surviving elements. With ordinary list offsets (which keep distinct elements in delivery order) and no later filter that can drop a row, we can stop at a `LIMIT` ([Aggregates and UNNEST](aggregates.md)).

## Limitations

Waiting for every overlapping stretch to finish filtering can delay a stretch whose trailing projected page crosses into its neighbour; we accept that wait to share the decode. Single-pass dictionary expansion requires non-null entries and codes, so pages with nulls use the ordinary decode path. Direct Zstd inflation applies only to non-nullable `PLAIN` pages where every row survives. With a custom host allocator, ScanDAL copies buffers from third-party decoders without an allocator hook into host memory.

Source: [`coverage.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs), [`dict_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_filter.rs), [`destination/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/destination), [`decode/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode).
