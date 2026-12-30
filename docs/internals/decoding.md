# Decoding

Once pages reach memory, a scan stops waiting on storage and spends its time on the CPU and memory bus. A plain reader copies every surviving value through several buffers on its way to the host engine: decompression, decoding, filtering, dictionary expansion and layout conversion. We remove most of those copies. Decoding waits for filters across misaligned pages, stays in dictionary codes while they pay, writes selected values straight into host memory, and repeats late materialization inside nested lists.

## Misaligned pages

When a query filters `orders` on `status = 'refunded'` and projects `customer` and `amount`, [I/O scheduling](io.md) may fetch the projected pages alongside `status` to hide a round trip. Decoding still waits for the filter, so a page with no surviving rows is dropped without being decompressed. Because formats size pages by encoded bytes, columns in a 1,000,000-row group rarely share page boundaries: `status` may hold 20,000 rows per page while `customer` holds 14,000 and `amount` holds 30,000. We divide each file into *stretches* along the pages of whichever filter column has the fewest, or whichever column has the fewest without a filter. A projected page therefore often straddles two or more stretches.

If each stretch decoded every page it touched, a straddling page would be decoded once per neighbour. Instead, each projected page counts how many of its rows belong to stretches still running filters. Each settling stretch subtracts its overlap, and only the stretch that reaches zero acts on the page. If no overlapping stretch kept a row, the compressed bytes are dropped untouched. Otherwise, one worker decodes the page once for the union of surviving rows across those stretches, and each stretch slices its share when assembling output.

<!-- FIGURE misaligned-pages: Three row tracks over 0..40,000: status stretches [0..20,000) and [20,000..40,000) with surviving rows marked; customer pages [0..14,000), [14,000..28,000), and [28,000..40,000) showing page 1 waiting for both stretches before a single union decode; amount pages [0..30,000) and [30,000..40,000). Caption: A projected page waits for every overlapping stretch to settle, then decodes once for the union of surviving rows. -->

## Staying in dictionary codes

A dictionary column stores its distinct values once in an entry table and represents each row as a small integer code. For an infallible single-column filter such as `status = 'refunded'`, we test the entry table instead of the rows and cache the pass mask across every page that shares the dictionary. When all valid entries agree, and nulls agree if codes can be null, judging the dictionary yields `in` or `out` in the [evidence lattice](evidence.md) and skips the code pages.

When the dictionary leaves a page undecided, the scan must inspect the codes. With *c* codes (or surviving rows) and *e* entries, `c = e` is the point where staying in dictionary form stops paying. Above it, entries repeat across rows, so filtering, grouping and compacting in code space touch *e* entries instead of *c* values. Below it, fewer than one surviving row corresponds to each entry. Keeping the dictionary then pins unused values larger than the output, and indexing a table of size *e* costs more than working on the *c* rows directly.

| Operation | When `c >= e` | When `c < e` |
| --- | --- | --- |
| Filter codes | expand pass mask to a byte table | probe the packed bitset |
| Group by code | index a direct array by code | use a batch-sized hash table |
| Compact survivors | keep the dictionary and detach slices | gather values and drop the table |

*Table 1. Dictionary paths for a slice of c codes (or surviving rows) and e entries.*

Table 1 applies that single crossover to three costs. Expanding the pass bitset into one byte per entry pays off once enough codes probe it to recover the expansion. Indexing a direct array beats hashing while the array is no larger than the batch. Dropping the dictionary at compaction keeps a sparse filter from pinning a large string table in batches that outlive the scan.

## Unused dictionary entries

A row-group dictionary is shared across many pages, and an earlier filter may leave only a few rows alive. Entries that no surviving row references are invisible to the query and must never raise an error or change the result. If a dictionary holds `0` alongside positive integers, testing `12 / x > 2` on the entry table would divide by zero even when no live row holds `0`. We therefore skip entry-table evaluation whenever a filter can fail, and push a projection onto dictionary entries only when every operation in it is infallible and safe for null codes.

Unused entries restrict proofs and grouping in the same way. A single unreferenced entry that disagrees with the rest leaves the dictionary's verdict as `maybe`. That answer is safe, and where a page carries min/max statistics we tighten it by checking only entries within those bounds when sorting the dictionary costs less than probing the page's codes. Likewise, `DISTINCT` and `GROUP BY` return the entry table directly only when every entry is proven to be referenced and no null or out-of-bounds code can add a group.

## Writing into host memory

Decoded batches outlive the workers that produce them and are freed later on host threads. If ScanDAL allocated output buffers on its own heap, the host would either copy every batch at the boundary or lose accounting over memory it holds. Instead, the host attaches its allocator to the scan session, and our decoders allocate output buffers from it directly. Memory enters host accounting at allocation and reaches the engine without a copy ([Memory and caching](memory.md)).

Writing straight into host memory also removes the temporary code array on dense dictionary pages. When enough rows survive on an all-present Parquet dictionary page that skipping bit-packed blocks no longer pays, the reader leaves the codes compressed and returns the index bytes with the selection mask as a deferred stream. At compaction or Arrow export, ScanDAL allocates one typed host buffer across adjacent plain and dictionary pages and drives the stream into it. Selection, bounds checking, dictionary lookup and widening into the host's type all happen in a single write. Hosts that prefer dictionary vectors instead unpack checked codes into host memory on demand.

Plain pages can avoid an intermediate buffer as well. For 4- and 8-byte fixed values and byte arrays, required, all-selected Parquet `PLAIN` pages compressed with Zstd inflate straight into host-allocated output storage rather than through a separate uncompressed page buffer.

## Lists as a second row space

A list column spans two row spaces: parent rows holding offsets (and lengths, for list views), and element rows holding child values in their own pages with their own statistics. Decoding starts in parent space. For surviving parents, we decode only the bounding offsets needed to locate each parent's slice, along with lengths for list views, and resolve them to element positions. Queries that ask only for a list's length or nullability finish here without reading any element page.

When elements are needed, late materialization runs a second time in the element space. Element predicates first check element zone statistics to prune pages before reading them. Membership tests such as `list_contains` scan the remaining pages in order and retire a parent's remaining elements on its first match, leaving later pages unread once every parent has a witness. For `UNNEST` with an element filter, we decode the filtered fields page by page, stop early under a `LIMIT` on monotone offsets, and decode other projected fields only for surviving elements ([Aggregates and UNNEST](aggregates.md)).

## Limitations

Waiting for every overlapping stretch to settle can delay a stretch whose trailing projected page crosses into its neighbour; we accept that brief wait so no projected page is decoded twice. Direct single-pass writing into host buffers requires all-valid entries and codes, so nullable pages use the ordinary decode path. Direct Zstd inflation applies only to required, all-selected `PLAIN` pages, and third-party decoders without an allocator hook copy their output once into host memory.

Source: [`coverage.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs), [`dict_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_filter.rs), [`destination/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/destination), [`decode/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode).
