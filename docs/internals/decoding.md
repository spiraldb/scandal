# Decoding

Once compressed pages reach memory, scan time shifts from storage waits to CPU and memory bandwidth. A typical reader touches every surviving value several times on its way to the host's output vector. ScanDAL avoids most of those writes by decoding projected columns only where rows survive, operating directly on dictionary codes and compressed arrays when it can, and writing surviving values straight into buffers owned by the host's allocator.

## Late materialization across misaligned pages

Take the running `orders` query on Parquet:

```sql
SELECT customer, amount
FROM orders
WHERE day = DATE '2026-03-14' AND status = 'refunded'
```

As [I/O scheduling](io.md) explains, `customer` and `amount` may ride with `status` on object storage to hide a round trip, yet decoding still waits for `status` to settle. Empty pages drop their compressed bytes untouched.

Misaligned page boundaries complicate per-page late materialization. Parquet sizes pages by encoded byte budget, so columns in one 1,000,000-row group rarely align: `status` might fit 20,000 rows per page while `customer` fits 14,000 and `amount` fits 30,000. ScanDAL splits the row group into decision intervals called stretches, following whichever filter column has the fewest pages (or whichever column has the fewest in an unfiltered scan). Here each stretch matches a 20,000-row page of `status`, so pages of `customer` and `amount` straddle stretch boundaries.

Decoding a straddling page when the first stretch settled would force a second decompression and decode when its neighbour settled. Instead, each projected page starts with an atomic countdown equal to its row count. Each settling stretch subtracts its overlap from every projected page it touches; only the stretch driving a countdown to zero triggers decoding, proving every overlapping stretch has finished filtering.

If no overlapping stretch kept rows in that page, ScanDAL drops its bytes without queuing a decode. Otherwise one worker decodes the page once for the union of surviving rows across those stretches, and each stretch slices its portion when assembling batches. A stretch with a straddling trailing page pays a brief wait for its neighbour's filter, in exchange for decoding every projected page at most once.

<!-- FIGURE misaligned-pages: Three tracks over rows 0..40,000. Top (status, stretches): [0..20,000) and [20,000..40,000) with highlighted survivors. Middle (customer): pages [0..14,000), [14,000..28,000), [28,000..40,000); page 1 straddles both stretches, waits for its countdown to reach zero, decodes once for their union of survivors, and hands each stretch its slice. Bottom (amount): pages [0..30,000) and [30,000..40,000), with page 0 straddling both stretches. Caption: Misaligned pages wait for every overlapping stretch to settle, then decode once for the union of surviving rows. -->

## Dictionaries: one test per entry, with a catch

A dictionary column separates distinct entries from integer codes. On `status = 'refunded'`, ScanDAL tests the entry table before reading code pages. If `'refunded'` is absent and nulls fail, every page using that dictionary gets verdict `out` and skips its codes completely. When some entries pass and some fail, the per-entry pass mask is cached on the shared dictionary for every data page in the row group.

Filtering codes then avoids string work altogether. In [`dict_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_filter.rs), ScanDAL picks the lookup from the mask and slice size:

- When one entry passes (`status = 'refunded'`) or one fails, it compares each code directly against that integer.
- When the slice has fewer codes than entries, it probes the packed bitset directly.
- Otherwise it expands the bitset a 64-bit word at a time into a byte table so each lookup is a single byte load.

Null codes have no entry, so ScanDAL tests one null scalar and ORs the code validity bitmap in when null passes.

Unused entries are the catch. One Parquet dictionary serves an entire row group, and earlier filters drop rows pointing to particular codes. Entries that no surviving row uses can mislead in two ways:

- On a fallible filter such as `12 / x > 2`, an unused `0` entry would divide by zero and fail a valid query. ScanDAL skips entry-table evaluation whenever a filter can fail, and pushes projections onto entries only when every operator is infallible (and strict when codes can be null). Out-of-bounds codes under null rows are likewise legal in Parquet; bounds checking tests the buffer in bulk and inspects validity only if an outlier appears.
- Testing all entries gives a sound verdict only when every entry agrees (`out` if none pass, `in` if all pass and codes are valid). A dissenting unused entry turns `in` or `out` into `maybe`, which stays sound and can often be tightened against a page's min/max bounds. Distinct keys are stricter: `DISTINCT` and `GROUP BY` never return dictionary entries directly unless the array proves every entry is referenced and codes are valid and in bounds.

For grouping, codes already serve as compact group IDs. In [`dictionary.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by/dictionary.rs), when the dictionary is no larger than the batch, ScanDAL accumulates into an array indexed directly by code with no hashing (reserving a trailing slot for nulls); when larger, it uses a hash map sized to the batch. Only codes that occurred are materialized. Single-column expressions over dictionary values also run once on the entry table: size-reducing functions such as `byte_length` or struct field access push into the dictionary during grouping, and projection caches evaluated entry expressions across batches sharing the dictionary.

Expanding wins once codes stop repeating. When a filter leaves fewer surviving rows than entries, keeping the dictionary retains unused values larger than the output. During preparation and survivor compaction, ScanDAL preserves a dictionary only with at least one surviving row per entry; below that ratio it gathers survivors and drops the table. Likewise, an unshared dictionary array filters row by row when it has more entries than rows.

## Decoding straight into the destination

A conventional reader copies surviving rows through five buffers: decompressed bytes, a full code array, a filtered code array, gathered values, and a widened copy for the host. ScanDAL collapses those writes by letting the engine own the typed output buffer. Through [`Destination`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/destination/mod.rs), the engine allocates one buffer sized to surviving rows from the host's allocator, and the format streams runs or small unpacked blocks into it.

On all-present Parquet dictionary pages with at least one survivor per 32-code unpack block, the codec allocates no `u32` code array. It returns a packed-index array holding the raw hybrid-RLE bytes, selection mask, and stream decoder. (Below one survivor in 32, a forward cursor skips untouched bit-pack blocks.)

Binding entries to that packed array still gathers nothing. At compaction or Arrow export, the column writer checks every fragment up front so a late null or unsupported type falls back before decoding. It then allocates one buffer across adjacent plain, expanded-dictionary, and packed pages and streams runs (`repeat`) and 256-code stack blocks (`indices`) into `Destination`. Selection, bounds checks, dictionary lookup, and widening (such as Parquet `i32` or `i64` decimals into Arrow `Decimal128`) all happen in that single write. Consumers that want dictionary vectors, such as DuckDB, unpack checked codes on demand.

For suitable Parquet pages, decompression itself writes straight into destination memory. Using Zstd's `WriteBuf` interface in [`inflate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/pages/vortex_page/decode/inflate.rs), the decoder inflates into the column's spare capacity, or for byte arrays into the host-allocated data buffer referenced by `BinaryView` descriptors. Six conditions must hold:

- Zstd compression (for `DataPageV2`, compressed with zero nulls, zero level bytes, and matching row and value counts);
- a required column (`max_def_level == 0`);
- `PLAIN` encoding;
- every row in the page selected;
- no request to keep raw page bytes for a string-byte kernel;
- 4-byte or 8-byte fixed-width layout on a little-endian host, or a byte array.

Otherwise decoding takes the normal page buffer path.

## Host-supplied allocators

Hosts attach their allocator to the scan session via `MemorySessionExt::with_allocator`. Every buffer that can reach the host comes from `ctx.allocator()`, while small private scratch may use the process allocator.

This lets hosts enforce memory policy and adopt batches without copying. DuckDB wraps `duckdb_malloc` and `duckdb_free` (falling back to exact-layout system allocations above pointer alignment) inside a sharded buffer pool caching idle 128 KiB to 2 MiB buffers up to 32 MiB. Both idle pool changes and live scan memory report to DuckDB's memory manager. Because output batches outlive scan workers and are freed on host threads, host allocation removes a boundary copy, and recycling large buffers avoids OS page-zeroing faults between pages. Third-party decoders without an allocator hook pass through `import_array`, copying only when a custom allocator is installed. See [Memory, caching, and cancellation](memory.md).

## Lists live in two row spaces

A list column spans two row spaces: parent rows holding offsets (and sizes for list views), and element rows holding child values with their own pages, nested fields, and statistics.

Reading starts in the parent space. For surviving parents, ScanDAL decodes only the bounding offsets: `[a, b]` for each parent run `[a, b)` on monotone offsets, or just the selected parents for list views. Those bounds resolve into the selected element positions; queries checking only list length or nullability stop here without reading elements.

Element predicates push into the element space in two shapes, both starting with element zone proofs in [`elements.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/elements.rs):

- Membership tests (`list_contains` and boolean `list_transform` lambdas) scan remaining element pages one by one. Because one match settles its parent true, each hit drops all remaining elements of that parent from the live set, skipping later pages for decided parents. Hits map back to one boolean per parent by testing overlap with each parent's span.
- `UNNEST` with an element filter needs every match. ScanDAL repeats late materialization in the element space: it decodes only filter fields, evaluates page by page (stopping early on a `LIMIT` for monotone offsets), decodes remaining projected fields only for surviving elements, and compacts parent offsets around them. Empty parents drop out, or emit a null element under null-preserving policies; see [Aggregates and UNNEST](aggregates.md).

## Keeping compressed arrays encoded

Flattening every column discards compression that downstream operators can keep. A Vortex flat chunk deserializes directly into its compressed array tree (such as FastLanes BitPacked, ALP, FSST, RunEnd, or Dict). In [`flat.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/flat.rs), ScanDAL slices and filters that array while still compressed.

Keeping that form requires every encoding in the tree to slice cheaply. Tree encodings such as BitPacked, RunEnd, Dict, and ALP stay encoded after filtering; frame-compressed layouts such as `ZstdBuffers` canonicalize once.

Encoded columns survive projection (evaluating expressions over dictionary or run-end values once and sharing the result across slices) and survivor compaction, which detaches backing slices in encoded form when a small selection would pin a larger read buffer. At export, DuckDB maps `Constant`, `Sequence`, `RunEnd`, `RLE`, and `Dict` onto its constant and dictionary vectors without flattening, while DataFusion and Polars expand into flat Arrow buffers.

## Vector instructions and whole-query CPU time

Wide vector gathers look fast in isolation: an AVX-512 gather over a dictionary bitset can beat scalar code in a microbenchmark. Whole queries can move the other way. On CPUs that drop core clock frequency during heavy 512-bit execution, a burst of AVX-512 gathers slows the decompression, hashing, aggregation, and export that follow, costing more CPU time across the query than the gather saved.

ScanDAL therefore judges decode kernels by whole-query CPU time and uses no AVX-512 instructions today. Its `x86_64` vector code stays at 256-bit AVX2 for Parquet bit-packed code unpacking (widths 1 through 24, unpacking 8 `u32` codes per iteration while tracking the maximum code for bounds checks), paired with NEON on `aarch64` and a portable unpacker for wider widths and tails. Dictionary code filtering stays in portable Rust using the comparisons, bitset probes, and byte-table lookups above.
