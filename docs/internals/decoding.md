# Decoding

Once compressed pages reach memory, scan time shifts from storage to CPU and memory bandwidth. A conventional reader writes each surviving value several times between compressed bytes and host memory. We avoid most of those writes by decoding misaligned pages once for their surviving rows, keeping values in dictionary codes until expanding pays, and writing selected values straight into host memory. Nested lists apply late materialization a second time inside the element space.

## Late materialization across misaligned pages

When scanning `orders` for `status = 'refunded'`, [I/O scheduling](io.md) may fetch `customer` and `amount` alongside `status` to hide a round trip, yet decoding waits for `status` so empty pages drop compressed. Because formats size pages by encoded bytes, columns in a 1,000,000-row group rarely align: `status` may hold 20,000 rows per page while `customer` holds 14,000 and `amount` 30,000. We partition each file into *stretches* along whichever filter column has the fewest pages (or whichever column has the fewest without a filter), so projected pages straddle stretch boundaries.

Each projected page holds an atomic counter initialized to its row count, from which every settling stretch subtracts its overlap. Only the stretch reaching zero acts: if no overlapping stretch kept a row, we drop the compressed bytes; otherwise one worker decodes the page once for the union of surviving rows, and each stretch slices its share at assembly. In our staggered-pages test, a 37-row table pairs three filter pages (`[0..11)`, `[11..24)`, `[24..37)`) with four projected pages (`[0..7)`, `[7..17)`, `[17..27)`, `[27..37)`) under `a < 19`. Zone statistics settle the first stretch `in` and the third `out`, so across 1 to 32 workers only four of the seven pages are read, each once.

<!-- FIGURE misaligned-pages: Three row tracks over 0..40,000: status stretches [0..20,000) and [20,000..40,000) with survivors; customer pages [0..14,000), [14,000..28,000), [28,000..40,000) with page 1's counter dropping 14,000 -> 8,000 -> 0 for one union decode; amount pages [0..30,000) and [30,000..40,000). Caption: Misaligned projected pages wait for every overlapping stretch to settle, then decode once for the union of surviving rows. -->

## Dictionaries and unused entries

A dictionary column separates distinct entries from integer codes. For an infallible single-column filter, we test the entry table once per conjunct and cache the pass mask across every page sharing the dictionary (verified over 4,096 zones and 16 slices). When all valid entries agree (and nulls agree when codes can be null), the dictionary yields `in` or `out` in the [evidence lattice](evidence.md) and skips code pages. Otherwise the ratio of codes *c* to entries *e* sets the filtering, grouping, and compaction path (Table 1). Null codes have no entry, so filtering tests one null scalar and ORs in the validity bitmap when null passes.

| Operation | Condition | Path |
| --- | --- | --- |
| Filter codes | 1 hit or 1 miss, `ceil(e / 64) <= c` | integer compare |
| Filter codes | `c < e` | packed bitset probe |
| Filter codes | `c >= e` | word-expanded byte table |
| Group by code | `e <= c` | direct-indexed array (`e + 1` slots) |
| Group by code | `e > c` | batch-sized hash map |
| Compact survivors | `c >= e` | keep dictionary, detach slices |
| Compact survivors | `c < e` | gather survivors, drop table |

*Table 1. Dictionary choices by slice codes (or surviving rows) c and entries e.*

Every threshold pivots on `c = e`: below one surviving row per entry, keeping the dictionary pins unused values larger than the output. Unused entries in a row-group dictionary also restrict what we may evaluate or prove. An unused zero under `12 / x > 2` would fail a valid query, so fallible filters skip entry evaluation, and size-reducing projections such as `byte_length` push onto entries only when infallible (and strict for nullable codes). `DISTINCT` and `GROUP BY` emit dictionary entries directly only when every entry is proven referenced with valid, in-bounds codes. A dissenting unused entry turns a verdict to `maybe`, which stays sound and can be tightened against page min/max bounds when sorting entries costs less than probing codes.

## Decoding into the host's destination

The engine allocates a typed output buffer from the host's allocator (`MemorySessionExt::with_allocator`) and passes it to the format via [`Destination`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/destination/mod.rs). Because output batches outlive workers and are freed on host threads, host allocation removes a boundary copy and keeps output under host memory accounting ([Memory and caching](memory.md)).

On all-present Parquet dictionary pages with *s* survivors in a prefix of *n* rows, a forward cursor skips untouched 32-code unpack blocks when `s < ceil(n / 32)`. At or above `ceil(n / 32)`, a projected column allocates no `u32` code array and returns a packed-index stream holding the hybrid-RLE bytes and selection mask. At compaction or Arrow export, a column writer checks every fragment up front so a late null falls back before decoding starts, allocates one buffer across adjacent plain and dictionary pages, and streams runs and 256-code stack blocks into `Destination`. Selection, bounds checks, dictionary lookup, and decimal widening (Parquet `i32` or `i64` to Arrow `Decimal128`) happen in one write; hosts wanting dictionary vectors, such as DuckDB, unpack checked codes on demand.

On suitable Parquet `PLAIN` pages, Zstd inflates straight into destination memory via `WriteBuf`, skipping the temporary page buffer: Zstd compression (for `DataPageV2`, compressed with zero nulls, zero level bytes, and matching counts), a required column, `PLAIN` encoding, all rows selected, no raw-byte string kernel, and 4- or 8-byte little-endian fixed values or byte arrays (inflating into `BinaryView` storage).

## Lists in two row spaces

A list column spans two row spaces: parent rows holding offsets (plus sizes for list views) and element rows holding child values with their own pages and statistics. For surviving parents, we decode only bounding offsets (`[a, b]` per run `[a, b)` on monotone offsets, or selected parents on list views) and resolve them to element positions; length and nullability queries stop without reading elements.

Element predicates repeat late materialization inside the element space, starting with element zone proofs. Membership tests (`list_contains` and boolean `list_transform` lambdas) scan element pages in order and drop a parent's remaining elements on the first witness; in our test, a hit on the first page leaves the second unread. `UNNEST` with an element filter decodes filter fields page by page (stopping early under a `LIMIT` on monotone offsets) and remaining projected fields only for surviving elements ([Aggregates and UNNEST](aggregates.md)).

## Limitations

Waiting for overlapping stretches pauses a stretch whose trailing projected page crosses into its neighbour, trading a brief wait for decoding each page at most once. Direct writing through `Destination` requires all-valid entries and codes, so nullable pages use the ordinary Vortex or Arrow path; direct Zstd inflation handles only required, all-selected `PLAIN` pages, and third-party decoders without an allocator hook copy once under a custom host allocator. Finally, our kernels use no AVX-512 instructions: wide 512-bit gathers can throttle core clocks and slow the code that runs after them, so we judge kernels by whole-query CPU time. Today `x86_64` bit-pack unpacking uses 256-bit AVX2 (widths 1 through 24, 8 codes per iteration with inline max-code tracking), alongside NEON on `aarch64` and portable Rust for wider widths and dictionary code filtering.

Source: [`decode/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode), [`destination/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/destination), [`dict_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_filter.rs), [`dict_projection.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_projection.rs), [`arrow.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/arrow.rs), [`inflate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/pages/vortex_page/decode/inflate.rs), [`hybrid_codes.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/pages/hybrid_codes.rs), [`elements.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/elements.rs).
