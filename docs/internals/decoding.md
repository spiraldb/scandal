# Decoding

Once bytes reach memory, turning them into values takes CPU time and memory bandwidth. Decompression, decoding, filtering, dictionary expansion and layout conversion can each copy values on their way to the *host*, the query engine or program ScanDAL runs inside. ScanDAL decodes columns in *pages*, the smallest pieces a format decodes alone (Parquet's term; other formats have their own). We wait for filters across misaligned pages before decoding projected columns, write selected values straight into host memory, and repeat late materialization inside nested lists. Decoding here means producing an array in memory, which can still be compressed: [Staying encoded](encoded.md) describes how filters, functions and aggregates work on dictionaries and runs.

## Misaligned pages

Consider a Parquet table `orders` filtered on `status = 'refunded'` while projecting `customer` and `amount`. To hide a round trip, ScanDAL may fetch `customer` and `amount` pages alongside `status` ([I/O scheduling](io.md)), yet decoding them still waits for the filter so empty pages need no decompression. When a format sizes pages by encoded bytes, columns have different boundaries: in a 1,000,000-row group, `status` may hold 20,000 rows per page while `customer` holds 14,000 and `amount` holds 30,000.

We divide each file into *stretches*, ranges of rows filtered together, aligned to the pages of whichever paged filter column has the fewest pages (or the column with the fewest pages if none is paged). A projected page therefore often straddles several stretches.

If each stretch decoded every page it touched, a straddling page would decode once per stretch. Instead, each page needed only for projection counts its rows in stretches still filtering. Each stretch subtracts its overlap on completion, and the last to finish decides whether to decode. If no overlapping stretch kept a row, we skip the page; otherwise they share one decode over the union of surviving rows and slice their own shares into output.

<!-- FIGURE misaligned-pages: Three row tracks over 0..40,000: status stretches [0..20,000) and [20,000..40,000) with surviving rows marked; customer pages [0..14,000), [14,000..28,000), and [28,000..40,000) showing page 1 waiting for both stretches before a single union decode; amount pages [0..30,000) and [30,000..40,000). Caption: A page needed only for projection waits for every overlapping stretch to finish filtering, then supplies one decoded result for the union of surviving rows. -->

## Writing into host memory

Rows leave the scan in *batches* that can outlive the *workers* (host threads running the scan) producing them. When the host supplies its own allocator, our decoders allocate output buffers from it directly, so the host accounts for memory at allocation and adopts compatible buffers without copying ([Memory and caching](memory.md)).

Writing straight into host memory also removes the temporary code array on dense dictionary pages. When a run of projected Parquet dictionary pages has no nulls, starts at each page boundary and keeps at least one row in 32, the Parquet reader leaves the codes bit-packed or run-length encoded alongside each page's selection bitmap. When assembling output or exporting to Arrow, ScanDAL allocates one host buffer across compatible adjacent plain and dictionary pages and unpacks those codes straight into it: selection, bounds checking, dictionary lookup and Arrow decimal widening happen in one pass. Hosts that prefer dictionary vectors unpack bounds-checked codes into host memory on demand.

Plain pages can skip an intermediate buffer too. Non-nullable Parquet `PLAIN` pages compressed with Zstd where every row survives inflate straight into host-allocated output for byte arrays and, on little-endian machines, 4- and 8-byte fixed values.

## Lists as a second row space

A list column with separately addressable elements spans two row spaces: parent rows holding offsets (and lengths, for Arrow list views), and element rows in their own pages with their own statistics when available. Decoding starts in parent space. For surviving parents, we decode only the start and end offsets needed for each parent's slice (plus lengths for list views) and resolve them to element positions. Queries needing only list length or nullability finish here without reading element pages.

When elements are needed, late materialization repeats in element space. Pushed-down element filters check element page statistics first to prune unread pages. When a query only tests `list_contains` against a non-null literal on a non-null list of non-null integers, we scan remaining element pages in order and skip a parent's remaining elements after the first matching page. For `UNNEST` on a list of structs with a pushed-down element filter, we decode filtered fields first and other projected fields only for surviving elements. With ordinary list offsets (which keep distinct elements in delivery order) and no later filter that can drop a row, we stop at a `LIMIT` ([Aggregates and UNNEST](aggregates.md)).

## Limitations

Waiting for every overlapping stretch to finish filtering can delay a stretch whose trailing projected page crosses into its neighbour; we accept that wait to share the decode. Single-pass dictionary expansion requires non-null entries and codes, so pages with nulls use the ordinary decode path. Direct Zstd inflation applies only to non-nullable `PLAIN` pages where every row survives. With a custom host allocator, ScanDAL copies buffers from third-party decoders without an allocator hook into host memory.

Source: [`coverage.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs), [`dict_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_filter.rs), [`destination/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/destination), [`decode/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode).
