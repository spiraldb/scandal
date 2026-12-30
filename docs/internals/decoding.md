# Decoding

Once a page reaches memory, decoding it takes CPU time and memory bandwidth. Decompression, decoding, filtering, dictionary expansion and layout conversion can each copy values on their way to the host engine. We defer projection until filters across misaligned pages settle, stay in dictionary codes while they pay, write selected values straight into host memory, and repeat late materialization inside nested lists.

## Misaligned pages

When a query filters `orders` on `status = 'refunded'` and projects `customer` and `amount`, [I/O scheduling](io.md) may fetch the projected pages alongside `status` to hide a round trip. Decoding `customer` and `amount` still waits for the filter, so a page with no surviving rows needs no decompression. When a format sizes pages by encoded bytes, columns can have different page boundaries. In a 1,000,000-row group, `status` may hold 20,000 rows per page while `customer` holds 14,000 and `amount` holds 30,000. We start with *stretches* along the pages of the filter column with the fewest pages of its own. If no filter column has its own pages, we choose the column with the fewest pages. A projected page therefore often straddles two or more stretches.

If each stretch decoded every page it touched, a straddling page would be decoded once per stretch. Instead, each page needed only for projection counts how many of its rows belong to stretches still running filters. Each settling stretch subtracts its overlap, and the last to settle decides whether to request a decode. If no overlapping stretch kept a row on the page, we skip it. Otherwise, the stretches share one decoded result for the union of their surviving rows, and each slices its share when assembling output.

<!-- FIGURE misaligned-pages: Three row tracks over 0..40,000: status stretches [0..20,000) and [20,000..40,000) with surviving rows marked; customer pages [0..14,000), [14,000..28,000), and [28,000..40,000) showing page 1 waiting for both stretches before a single union decode; amount pages [0..30,000) and [30,000..40,000). Caption: A page needed only for projection waits for every overlapping stretch to settle, then supplies one decoded result for the union of surviving rows. -->

## Staying in dictionary codes

A dictionary column stores values in an entry table and represents each row as an integer code. For an infallible single-column filter such as `status = 'refunded'`, we can test the entry table and cache the pass mask across pages that share the dictionary. When all valid entries and any possible nulls agree, judging the dictionary yields `in` or `out` in the [evidence lattice](evidence.md). An `out` verdict before we request the codes lets us skip those pages.

When the dictionary leaves a page undecided, we can test its codes. With *c* codes (or surviving rows) and *e* entries, `c = e` is the point where a table indexed by code has one entry per row. Below it, keeping the dictionary pins unused values.

| Operation | When `c >= e` | When `c < e` |
| --- | --- | --- |
| Probe a pass mask by table lookup | expand pass mask to a byte table | probe the packed bitset |
| Group by code | index a direct array by code | use a batch-sized hash table |
| Compact a primitive page used by a filter | keep the dictionary and filter codes | gather values and drop the table |

*Table 1. Dictionary paths for a slice of c codes (or surviving rows) and e entries.*

Table 1 applies that single crossover to three costs. When a single entry passes or fails, we can compare codes directly against its index. Otherwise, expanding the pass bitset into one byte per entry pays off once enough codes probe it to recover the expansion. Grouping by code uses a direct array while the dictionary is no larger than the batch. For sparse dictionary output, we replace a field only if compaction reduces its backing capacity.

## Unused dictionary entries

A row-group dictionary can span many pages, and an earlier filter may leave only a few rows alive. Evaluating an expression on an entry that no surviving row references must never raise an error or change the result. If a dictionary holds `0` alongside positive integers, testing `12 / x > 2` on the entry table would divide by zero even when no live row holds `0`. We therefore skip entry-table evaluation whenever a filter can fail, and push a projection onto dictionary entries only when every operation in it is infallible and safe for null codes.

Unused entries restrict proofs and grouping in the same way. A single unreferenced entry that disagrees with the rest can leave the dictionary's verdict as `maybe`. That answer is safe, and where a page carries min/max statistics we can tighten it by checking entries within those bounds. We sort eligible dictionaries when the estimated cost is at most that of probing the page's codes. Likewise, a single-key `DISTINCT` or `GROUP BY` without aggregates can use the entry table directly for partial groups when every entry is proven to be referenced and the codes are non-null and in bounds.

## Writing into host memory

Decoded batches can outlive the workers that produce them. When the host attaches its allocator to the scan session, our decoders allocate output buffers from it directly. The host can account for memory at allocation and adopt compatible buffers without a copy ([Memory and caching](memory.md)).

Writing straight into host memory can also remove the temporary code array on dense dictionary pages. When the consumer accepts deferred output and each piece of a run of dictionary-encoded Parquet data pages starts at the page boundary, is all-present and has a dense selection, the reader leaves the codes bit-packed or run-length encoded and returns the index bytes with the selection masks as a deferred stream. At compaction or Arrow export, ScanDAL can allocate one typed host buffer across compatible adjacent plain and dictionary pages and drive the stream into it. Selection, bounds checking, dictionary lookup and any decimal widening for Arrow happen in a single pass. Hosts that prefer dictionary vectors instead unpack checked codes into host memory on demand.

Plain pages can avoid an intermediate buffer as well. Required, all-selected Parquet `PLAIN` pages compressed with Zstd can inflate straight into host-allocated output storage for byte arrays and, on little-endian machines, 4- and 8-byte fixed values.

## Lists as a second row space

A list column with separately addressable elements spans two row spaces: parent rows holding offsets (and lengths, for list views), and element rows holding child values in their own pages with their own statistics when available. Decoding starts in parent space. For surviving parents, we decode only the bounding offsets needed to locate each parent's slice, along with lengths for list views, and resolve them to element positions. Queries that ask only for a list's length or nullability finish here without reading any element page.

When elements are needed, late materialization runs a second time in the element space. Pushed-down element predicates first check available element zone statistics to prune pages before reading them. When a `list_contains` projection with a non-null literal is the sole use of a non-null list of non-null integers, we scan the remaining pages in order and retire a parent's remaining elements after the first page with a match. For `UNNEST` with a pushed-down element filter, we decode the filtered fields first and other projected fields only for surviving elements. With ordinary offsets and no later test that can discard a hit, we can stop at a `LIMIT` ([Aggregates and UNNEST](aggregates.md)).

## Limitations

Waiting for every overlapping stretch to settle can delay a stretch whose trailing projected page crosses into its neighbour. We accept that wait so neighbours can share the decoded page. Direct single-pass dictionary expansion requires all-valid entries and codes, so pages with nulls use the ordinary decode path. Direct Zstd inflation applies only to required, all-selected `PLAIN` pages. With a custom host allocator, ScanDAL copies output buffers from third-party decoders without an allocator hook into host memory.

Source: [`coverage.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs), [`dict_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_filter.rs), [`destination/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/destination), [`decode/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode).
