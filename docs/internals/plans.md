# Plans

A reader behind `next_batch()` hides byte ranges, indexes, and encoding boundaries behind one opaque pull, leaving the query engine unable to merge reads across columns or weigh optional metadata against scanning data directly. In ScanDAL, a format implements [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) to describe a file as an immutable tree, a *plan*, without doing I/O or seeing the query. The tree names rows, columns, byte spans, and value facts alongside synchronous decoders ([`Codec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)) that turn landed bytes into arrays, exposing unfinished work before any read starts.

## Encodings and masks as tree nodes

We expose dictionaries, null flags, list offsets, and deletion vectors as nodes in the plan tree so the same pruning and scheduling machinery applies to them before decoding. A dictionary node splits a column into integer codes and a values subplan. On `orders` filtered by `status = 'refunded'`, ScanDAL can fetch `status`'s dictionary page alone and test the predicate once per entry: if `'refunded'` is absent, the row group drops with zero code pages read; otherwise filtering tests integer codes and output can stay dictionary-encoded ([decoding](decoding.md)).

A deletion node pairs a row plan with a lazy boolean mask carrying its own statistics; a manifest reporting zero deletes settles the check as `in` without reading the mask ([the evidence lattice](evidence.md)). Formats storing null flags apart from values, such as Vortex and Lance, wrap a non-nullable child in a validity node. In our validity contract test, a four-row column with 32 value bytes at offset 0 and 1 flag byte at offset 8000 answers both `COUNT(a)` and `COUNT(*) WHERE a IS NULL` by reading only offset 8000, for scalars and structs alike. A list node separates offsets (plus optional sizes for list views) from an elements subplan in its own row space, reading only element pages reached by surviving rows.

Row plans ([`Plan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)) and column plans (`ColumnPlan`) are distinct types: only row plans carry deletes, and only column plans carry validity, dictionaries, and lists. Struct fields sit behind lazy callbacks so unprojected columns like `note` never build nodes. Below is one 1,000,000-row Parquet row group of `orders` under a delete mask, with dashed edges for refinements and unvisited fields:

```mermaid
flowchart TD
    D["Deletes (1,000,000 rows)"] --> DM["deleted: Leaf (mask + count stats)"]
    D --> RG["Struct: orders row group (group stats)"]
    RG --> DAY["day: Packed chunk (page stats)"]
    DAY -. "refine (offset index)" .-> DAYP["Concat: 50 pages (20,000 rows)"]
    RG --> ST["status: Dict (page stats + Bloom filter)"]
    ST --> STV["values: dictionary cell"]
    ST --> STC["codes: Packed data pages"]
    ST -. "refine (offset index)" .-> STP["Concat: 50 Dict pages (shared values)"]
    RG --> CA["customer, amount: Packed chunks (+ refine)"]
    RG -. "lazy, unvisited" .-> NOTE["note"]
```

## Cells, dependencies, and deferred layout

Every deferred parse or metadata object is a [`Cell`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs): a stateless recipe naming its inputs (byte spans or other cells) and a pure function returning a value with its byte weight, or asking for more inputs. In Parquet, page statistics depend on both the column and offset indexes while page refinement depends on the same offset index, with both spans coming from the footer cell. Opening a Parquet or Vortex file fetches a 65,535-byte tail suffix first and requests the missing prefix only when the trailer reports a larger footer; preceding data bytes in that suffix stay attached to the plan for later reads to borrow. Clones of a cell share one allocation identity within a scan, so a shared offset index or dictionary resolves once on a common ancestor. Deterministic cells can also carry a cache key of object, byte range, and recipe tag for cross-scan reuse ([memory and caching](memory.md)).

Leaving structure unread is normal in the tree: *unopened* nodes carry only a schema, a row ceiling, and a footer cell; *packed* nodes wrap self-describing bytes whose page headers are parsed only if rows survive into them; and *optional refinements* attach a finer layout cell that [the cost model](cost.md) may take or decline. In our Parquet metadata test over a 600,000-row `Int64` column in 50,000-row pages, one plan yields three read patterns. Unfiltered, the scan reads the chunk whole. Selecting two rows (second and last pages) at 0.1 ms latency buys the offset-index refinement and reads only the index and those two pages, leaving intervening pages unread and unconstructed; a warm repeat on a shared value store reads only the selected page. At 30 ms latency, a cold single-row lookup declines the refinement and reads the chunk in one request.

## Sparse row addresses and holes

Dense row numbers across thousands of files would force planning to open every footer before predicates could run. A directory instead assigns each file a `2^40`-row slot in a 64-bit address space (up to 16,777,215 files and `2^40` rows per file). A lazy listing opens only the first and last files for schema and cardinality, leaving the rest unopened; once file *i* opens with 1,000,000 rows, addresses `0..1,000,000` hold records and the rest hold none.

Deletes likewise mask rows without renumbering. Because addresses never shift, partition values and catalog statistics attach to each file's slot before any footer opens, and file statistics stay valid beneath deletes. Delete masks compose by set union in one coordinate space, and saved row positions map directly to a file and offset ([row positions and Gather](positions.md)). Because address spans only bound live rows from above, plans track *density* separately: an opened file without deletes above it is dense, and live-row bounds combine dense extents, manifest counts, and delete-mask bounds.

## Schema evolution as tree mapping

Tables outlive their initial schema ([table formats](../extend/table-format.md)). [`SchemaEvolution`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs) maps a file's plan tree to the target schema before any bytes move. Fields with a field ID match strictly by ID, and ID-less fields match by name (exact or ASCII case-insensitive); reused names never override identity, so dropping field 1 and adding the same name with field 2 resolves field 2 as missing on old files. Missing columns become constant plans yielding `NULL` or an `initial-default`, with a single-value zone table so filters settle without reading the file. Structs, lists, and maps resolve recursively.

Safe widenings (wider integers of compatible signedness, narrower to wider floats, higher decimal precision at the same scale, and adding nullability) avoid rewriting rows outside the reader. Readers with typed builders decode scalar columns directly into the target type; otherwise a wrapper codec casts each decoded run. Adding nullability wraps a non-nullable subplan in an all-true validity node, and mapping a dictionary transforms its entries cell once, leaving code pages untouched. Incompatible types record a deferred error so queries ignoring the column succeed.

Attached facts transform with the tree: zone-table paths remap to physical ordinals, and sort keys re-index or drop when their leading column vanishes. Widening casts `min` and `max` bounds and clears stored `sum` values because the accumulator type changed. Membership filters such as Parquet Bloom filters stay usable by narrowing each literal to the physical type and probing only when casting back round-trips losslessly.

## Limitations

Sharing a cell within a scan depends on which ancestor holds it: held too low, another branch reads it again; held too high, memory stays resident longer than needed. Byte spans use a 32-bit length (4 GiB), so a Parquet chunk above 4 GiB requires an offset-index refinement. Under schema evolution, snapshot-bound sidecar indexes are dropped because their predicates reference the physical schema.

---

Source: [`plan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs), [`plan/inputs.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs), [`plan/schema_evolution.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs), [`plan/project.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/project.rs), [`scandal-parquet/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/file.rs), [`scandal-vortex/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/file.rs).
