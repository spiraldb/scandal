# Plans

Most columnar readers sit behind `next_batch()`. That wall hides everything that has not happened yet. The engine cannot see that a dictionary page could be read ahead of its codes, cannot merge a range from one column with an adjacent range from another, and cannot weigh fetching a page index against reading a whole chunk.

ScanDAL turns that interface inside out. A format implements [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) to describe a file without doing I/O, spawning threads, or holding per-scan state. Given a file's tail, it returns an immutable, reusable plan: a tree naming rows and columns, the byte spans each piece requires, where pieces may be cut, what facts the file carries about its values, and synchronous decoders ([`Codec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)) turning landed bytes into arrays. Because unfinished work sits in the open before data moves, one engine prunes and schedules Parquet, Vortex, Lance, and Arrow IPC alike.

## Structure as a tree

Encodings and row masks usually hide inside a format's decoder, forcing the scan to decode before it can reason. ScanDAL exposes them as nodes in the plan tree ([`Plan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)).

A dictionary node splits a column into integer codes and a values table. Take our `orders` query on a 1,000,000-row Parquet row group with 20,000-row pages:

```sql
SELECT customer, amount
FROM orders
WHERE day = DATE '2026-03-14' AND status = 'refunded'
```

Because `status` is a dictionary node, ScanDAL can fetch its dictionary page alone and test `status = 'refunded'` once per unique entry before touching code pages. If `'refunded'` is absent, the row group drops. Otherwise filtering reduces to matching one integer code on the code stream, and output can stay dictionary-encoded (see [decoding](decoding.md)).

A deletion node pairs a row plan with a boolean `deleted` column plan. Because that mask is an ordinary column plan, it is read lazily and carries its own statistics. When a manifest records zero deleted rows, those statistics settle the delete check as `in` without fetching the delete vector. When deletes exist, the mask runs as a leading filter conjunct that sets deleted rows `out` before later predicates run (see [the evidence lattice](evidence.md)).

Formats that store null flags apart from values, such as Vortex and Lance, wrap a non-nullable child in a validity node whose boolean flags form their own subplan. A predicate like `note IS NULL` then reads only the flags and skips the wide `note` payload. (Parquet packs definition levels into each page and returns nullable leaves directly.) A list node separates `offsets` (plus optional `sizes` for view layouts whose lists may overlap or reorder) from an `elements` subplan in its own row space. Computing list lengths skips elements, and selective queries fetch only the element ranges surviving rows index.

The type system keeps one strict boundary: row plans (`Plan`) and column plans (`ColumnPlan`) are distinct types. A row plan can carry deletes and is never nullable. A column plan and everything below it can carry validity, dictionaries, and lists, and can never carry deletes.

Here is the plan tree for one 1,000,000-row Parquet row group of `orders` beneath a table-level deletion mask. Dashed edges mark optional refinements or lazy children that cost nothing until visited:

```mermaid
flowchart TD
    D["Deletes (1,000,000 rows)"] --> DM["deleted: Leaf (delete mask + count stats)"]
    D --> RG["Struct: orders row group (row-group stats)"]
    RG --> DAY["day: Packed chunk (page stats)"]
    DAY -. "refine (offset index)" .-> DAYP["Concat: 50 pages (20,000 rows each)"]
    RG --> ST["status: Dict (page stats + Bloom filter)"]
    ST --> STV["values: Cell (dictionary page)"]
    ST --> STC["codes: Packed data pages"]
    ST -. "refine (offset index)" .-> STP["Concat: 50 Dict pages (shared values cell)"]
    RG --> CA["customer, amount: Packed chunks (+ page refine)"]
    RG -. "lazy, unvisited" .-> NOTE["note"]
```

Struct fields sit behind lazy callbacks, so an unprojected column like `note` never builds a node. Vortex lowers into the same tree directly: its `Struct`, `Chunked`, `Dict`, `List`, `Zoned`, and `Flat` layouts map almost one-to-one onto ScanDAL's plan nodes.

## Cells and declared dependencies

Nothing in a plan performs I/O. Every deferred parse or metadata object is a [`Cell`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs): a stateless recipe naming its inputs (byte spans on numbered objects, or other cells) and a pure function returning the value and the resident memory weight it adds.

Dependencies chain without special cases in the scheduler. In Parquet, page statistics depend on both the column index and the offset index. Page refinement depends on that same offset index to locate each 20,000-row page. Both spans come from the parsed footer, which came from the file's tail. Each step is a cell pointing at its prerequisites, letting the scheduler coalesce or skip any branch.

A cell need not know every byte it will require up front. Called with its initial inputs, it can request additional spans or cells and run again once they arrive. Parquet and Vortex both open files this way: the first cell requests a 65,535-byte tail suffix, and if the trailer reports a larger footer, the parser requests the missing prefix and parses the combined bytes on the second call. Any data bytes ahead of the footer that arrived in that tail read stay attached to the plan so later reads borrow them without another trip.

Identical cells are made once, however many nodes ask. Within a scan, clones share one allocation identity. A format creates a shared cell once (an offset index shared by page statistics and refinement, or a dictionary shared by fifty pages), hands out clones, and holds it on the common ancestor while descendants need it. Deterministic cells can also carry a key of object, byte range, and recipe tag; once the host pins the object's revision, the value store reuses the result across scans (see [memory and caching](memory.md)).

## Leaving things unknown

Opening thousands of files during planning or parsing every page header before a filter runs wastes round trips and memory.

Unopened nodes represent a subtree whose metadata is unread. Each states a schema, a row ceiling, and a cell yielding the real plan once its footer lands. Until the scheduler visits that file, no bytes move and no child nodes exist. Inside an opened file, row groups and struct fields stay behind lazy callbacks too.

Packed nodes hold raw bytes whose internal layout is self-describing and unparsed. A Parquet column chunk starts as a packed node over its byte range. If a filter drops the row group, those bytes are never read; if rows survive, the chunk splits into pages only when a batch needs values, keeping header parsing and decompression off the critical path until selection settles.

Optional refinements let a coarse node advertise a finer layout the engine may take or decline. A Parquet column chunk exposes the whole chunk as one packed node and attaches a page-by-page layout backed by the offset index. On an unfiltered scan or a small chunk, reading that index adds a round trip for little gain, so the engine declines it and reads the chunk at once. On a selective query over a large row group, [the cost model](cost.md) takes the refinement and fetches only surviving 20,000-row pages. Formats expose every natural boundary they have and leave the choice to the engine.

Inside a leaf, a codec declares whether it can slice directly to an arbitrary row interval or must decode a whole page, and can name independently skippable blocks. Consecutive leaves built from one codec instance decode together in a single run, amortizing buffer allocation across pages.

## Sparse row addresses and holes

Suppose `orders` spans ten thousand daily Parquet files on object storage. Assigning dense sequential row numbers across the table would force the planner to open every footer first just to learn each file's row count, turning planning into a metadata storm before `day = DATE '2026-03-14'` eliminates 9,999 files.

[`Directory`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) avoids opening files by giving each file a fixed sparse slot in a 64-bit address space. A lazy listing opens only the first and last files at bind time to establish the schema and estimate size, leaving the rest unopened. When file `i` opens later and reports 1,000,000 rows, addresses `0..1,000,000` in its slot hold records and the rest hold none.

| Address component | Bit range | Capacity |
| --- | --- | --- |
| File index (`address / 2^40`) | Bits 40..63 | 16,777,215 files |
| Row within file (`address % 2^40`) | Bits 0..39 | 1,099,511,627,776 rows per file |

Deletions follow the same rule: a deletion node excludes rows without renumbering survivors. Leaving holes simplifies three things:

- Partition values and catalog statistics attach directly to each file's fixed slot before any footer is read, and file statistics remain valid beneath deletes because addresses never shift.
- Multiple delete masks compose by set union in one coordinate space, with no translation between physical and logical row numbers.
- Saved row positions for late materialization across a join remain stable addresses mapping straight to a file and row offset (see [row positions and Gather](positions.md)).

The tradeoff is that an address span is only an upper bound on live rows. Plans track density separately: an opened Parquet or Vortex file with no deletes above it is dense, meaning every address holds a live record. Live-row counts and metadata-only `COUNT(*)` combine dense extents, manifest counts, and delete-mask bounds instead of reading address length directly.

## Schema evolution without rewriting data

Tables outlive their first schema (see [table formats](../extend/table-format.md)). Older `orders` files may omit a newer column, store `amount` as `i32` before it widened to `i64`, or use a column name renamed later under an Iceberg field ID. Rewriting decoded batches per format would duplicate work and break predicate pushdown.

[`SchemaEvolution`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs) maps the plan tree to the target schema while leaving stored bytes untouched. A target field with a field ID matches physical columns only by ID; ID-less fields match by name (exact or ASCII case-insensitive). Reused names never override identity: if a table drops field 1 (`region`) and later adds `region` with field 2, an old file carrying ID 1 resolves field 2 as missing. Missing columns become constant plans yielding `NULL` or a configured `initial-default` value, with a single-value zone table so filters on missing columns settle without reading the file. Structs, lists, and maps resolve recursively.

Safe widenings (wider integers of compatible signedness, `f32` to `f64`, higher decimal precision at the same scale, and adding nullability) need no physical rewrite. Formats with typed builders decode scalar columns straight into the target type; otherwise, a wrapper codec casts each decoded run. Adding nullability wraps a non-nullable subplan in an all-true validity node, and mapping a dictionary column transforms the entries cell once instead of casting every row. Incompatible types record a deferred error: queries ignoring that column succeed, while reading it fails cleanly.

Mapping columns without mapping their attached facts would corrupt pruning and aggregates. Projecting a plan transforms every attachment alongside its fields. Zone-table paths remap from logical ordinals to physical ordinals, and sort keys re-index or drop if their column vanished. Widening a column widens `min` and `max` and clears `sum` because the accumulator type changed. Membership filters such as Parquet Bloom filters remain usable after promotion by narrowing each query literal to the physical type and checking that it round-trips losslessly before probing. Sidecar indexes drop because their bound predicates belong to the physical schema.
