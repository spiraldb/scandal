# Format author guide

A format reader describes a file as a typed `Plan` tree and provides pure, synchronous callbacks for parsing metadata and decoding selected rows. ScanDAL owns I/O scheduling, read coalescing, predicate ordering, evidence pricing, concurrency, and memory budgets. A reader never opens files, spawns threads, reads clocks, or schedules reads.

## Start here: how a file maps to a `Plan`

A minimal reader needs only three pieces: a `FileFormat` implementation, a `Cell` that parses the footer into row groups, and a `ColumnPlan::array` per column. Everything else — custom `Codec` cuts, page-index refinements, separate validity, first-class dictionaries, zone maps, membership filters, and cross-scan caching — layers onto the same tree without changing the host or scheduler.

```mermaid
flowchart TD
    Root["Plan::unopened (footer Cell)"] --> Concat["Plan::concat / Plan::groups"]
    Concat --> Group["Plan::group (Struct row group)"]
    Group -.->|"optional"| Del["Plan::deletes (Bool mask)"]
    Group --> C1["ColumnPlan::leaf (Codec + Cuts)"]
    Group --> C2["ColumnPlan::nullable (values + validity)"]
    Group --> C3["ColumnPlan::dict (codes + entries)"]
    Group --> C4["ColumnPlan::list (offsets + elements)"]
    Group --> C5["ColumnPlan::packed + with_refine (page index)"]
    Group -.->|"attached on any node"| Ev["Evidence (Zones, Membership, Sorted, Index)"]
```

This guide walks through the smallest complete reader in the workspace, [`crates/scandal-tablet`](../crates/scandal-tablet), then lists what is required versus optional, how to test a reader, how to register it in hosts and table formats, and how much code each existing reader took.

## Walkthrough: `scandal-tablet`

`scandal-tablet` (four files in [`crates/scandal-tablet/src/`](../crates/scandal-tablet/src)) reads a four-column binary format (`id: i64`, `city: utf8?`, `price: f64`, `tags: list<i32>`) with row groups, page indexes, a custom codec, dictionary encoding, separate validity bitmaps, row-group deletes, and statistics.

### 1. Implement `FileFormat`

A file reader declares its name, extensions and opening recipe. The [tablet reader](../crates/scandal-tablet/src/lib.rs) delegates parsing to a pure function.

```rust
use scandal::format::FileFormat;

#[derive(Debug)]
pub struct Tablet;

impl FileFormat for Tablet {
    fn name(&self) -> &str { "tablet" }
    fn extensions(&self) -> &[&str] { &["tablet"] }
    fn open(&self, tail: Span, _: &VortexSession) -> Cell<Arc<Plan>> {
        open_tail(tail)
    }
}
```

ScanDAL supplies a suffix ending at the file length, typically the last 64 KiB. The host keeps the recipe for the file. Two optional methods describe physical guarantees.

- `alignment()` requests aligned read buffers. Vortex uses `Alignment::new(64)`.
- `dense()` defaults to false. Return true if every address in `0..plan.rows()` exists before table deletes. A table can then use manifest counts without opening the file. The registry checks `plan.is_dense()` when the file opens. A tablet file can contain deletes, so it uses the default.

### 2. Parse the footer lazily with `Cell`

`Cell<T>` describes a pure synchronous parse over byte `Span`s and other `Cell`s. When its inputs arrive, the callback returns `Step::Ready(value, weight)` (where `weight` is the number of newly retained bytes, excluding inputs already charged) or `Step::More(extra)` to request additional inputs and run again with everything collected so far.

`open_tail` in [`crates/scandal-tablet/src/lib.rs`](../crates/scandal-tablet/src/lib.rs) reads the 8-byte trailer from the initial suffix, asks for the missing footer prefix via `Step::More` only if the footer did not fit in `tail`, and lends the already-fetched tail bytes to later reads with `Plan::holding_bytes`:

```rust
fn open_tail(tail: Span) -> Cell<Arc<Plan>> {
    let object = tail.object;
    let len = tail.offset + u64::from(tail.len);
    let file = File { object, len };
    Cell::read((tail, None::<Span>), move |(tail, prefix)| {
        vortex_ensure!(tail.len() >= TRAILER, "missing trailer");
        let end = tail.len() - TRAILER;
        let size = footer_len(&tail[end..])?;
        let offset = (len - TRAILER as u64)
            .checked_sub(size)
            .ok_or_else(|| vortex_err!("invalid footer length"))?;
        let groups = if size <= end as u64 {
            parse_footer(&tail[end - usize::try_from(size)?..end])?
        } else if let Some(prefix) = prefix {
            parse_footer(&[&prefix[..], &tail[..end]].concat())?
        } else {
            return Ok(Step::More(Span {
                object,
                offset,
                len: u32::try_from(size - end as u64)?,
            }));
        };
        let table =
            table(file, &groups)?.holding_bytes(object, len - tail.len() as u64, tail.clone());
        Ok(Step::Ready(Arc::new(table), usize::try_from(size)?))
    })
}
```

For standalone scans (outside `FileFormat::open`), `tablet::plan(object, len)` wraps `open_tail` in `Plan::unopened(u64::MAX, schema(), open_tail(Span::trailer(object, len)))`.

Request signatures (`Requests` in [`crates/scandal/src/plan/inputs.rs`](../crates/scandal/src/plan/inputs.rs)) accept:

- A single `Span`, `Cell<T>`, or `Buffer<Cell<T>>` (either a `Span` read directly or a shared `Cell<T>`).
- Right-nested pairs `(R, S)` and `(Option<R>, S)` (for example `(a, (b, c))`).
- A trailing `Option<R>` (asks for at most one extra item via `Step::More(item)`) or `Vec<R>` (asks for batches via `Step::More(vec)`).
- `Vec<Option<Span>>` in `Cell::read` and `ColumnPlan::array` to preserve positional slots for absent buffers.

### 3. Build row groups and columns

`Plan` is `Plan<true>` (a table of rows; root schema is a non-nullable `DType::Struct`). `ColumnPlan` is `Plan<false>` (a column or nested field). The const generic keeps row-level operations such as `Plan::deletes` and `Plan::with_objects` out of columns at compile time.

`tablet` builds each row group with `Plan::group` and joins them with `Plan::concat` ([`crates/scandal-tablet/src/lib.rs`](../crates/scandal-tablet/src/lib.rs)):

- **Row groups**: `Plan::group(rows, schema, Children::resident(fields))` or `Children::new(|field_ordinal| ...)` for lazy field construction. Use `Plan::groups(dtype, row_ends, get)` when row groups are dense and you want `is_dense()` certified without constructing every group up front. Use `Plan::lazy(dtype, row_ends, get)` for lazy concatenations of groups or pages.
- **Deletes**: `Plan::deletes(Arc::new(group), deleted_flags)` wraps a row plan with a non-null `Bool` column (`true` means deleted). Deletes exclude rows without renumbering physical addresses, so child statistics stay valid in the child's coordinates. When deletes are stored as a position list rather than a dense bitmap, use `Plan::deleting(child, cell_of_row_set)` or `ColumnPlan::selected_flags(rows, |row_set| ...)`.
- **Whole-buffer columns**: `ColumnPlan::array(rows, dtype, requests, |bound| ...)` decodes all `rows` of a leaf once into an `ArrayRef` (used in `tablet` for validity bitmaps, delete bitmaps, dictionary entry pages, and u16 code pages).
- **Custom codecs**: `ColumnPlan::leaf(rows, codec.leaf(part, requests))` separates a one-time `open` step (such as decompression or header parsing) from `decode` over selected rows. Leaves sharing the same `Arc<C>` can be decoded together in one `Run`.
- **Packed page indexes**: `ColumnPlan::packed(rows, dtype, cell_of_column_plan)` defers parsing a page index or chunk header until selection reaches the column. `tablet::File::pages` reads an array of `(row_end, byte_end)` pairs in a `Cell` and returns a `ColumnPlan::concat` of page leaves.
- **Dictionaries**: `ColumnPlan::dict(codes, entries)` exposes integer codes and entry values as separate domains. Null codes and null entries both produce null; out-of-range reached non-null codes fail at decode. When entry count is unknown until read, build entries with `ColumnPlan::read_entries(dtype, input, decode)`.
- **Separate validity**: `ColumnPlan::nullable(values, present_flags)` pairs a non-nullable child with a non-null `Bool` plan (`true` means present). If nulls are interleaved in the same bytes as values, return a nullable array from the leaf instead of wrapping in `ColumnPlan::nullable`.
- **Lists**: `ColumnPlan::list(dtype, offsets, elements, sizes)` takes a non-nullable `DType::List`, non-null integer `offsets`, and `elements` of the element type. Without `sizes`, `offsets` has `rows + 1` monotone entries. With `sizes`, `offsets` and `sizes` each have `rows` entries and lists may overlap or appear in any order. Nullable lists wrap `ColumnPlan::list` inside `ColumnPlan::nullable`.
- **Nested structs**: `ColumnPlan::structure(rows, dtype, fields, validity)` builds a struct field; nullable structs require a non-null `Bool` validity plan (use `scandal::fields::all_valid(rows)` when no struct row is null).

### 4. Implement `Codec` for selective decoding and cuts

`tablet` includes two `Codec` implementations:

- [`crates/scandal-tablet/src/fixed.rs`](../crates/scandal-tablet/src/fixed.rs) (`Fixed<T>`): uncompressed little-endian `i64`/`u32`/`i32` columns. `open` clones the `ByteBuffer` with weight `0` (already charged as the read buffer), `cuts` returns `Cuts::Anywhere`, and `decode` reads only positions where `piece.mask.value(k)` is true.
- [`crates/scandal-tablet/src/price.rs`](../crates/scandal-tablet/src/price.rs) (`PriceDecoder`): pages whose first byte tags raw `f64` or run-length encoded `(u32, f64)` runs. `open` parses the page once and returns its retained `weight`; `cuts` keeps the default `Cuts::Whole`; `decode` walks `run.iter()` and emits selected rows in mask order.

```rust
impl<T: Le> Codec for Fixed<T> {
    type Inputs = Span;
    type Opened = ByteBuffer;

    fn dtype(&self) -> DType {
        DType::Primitive(T::PTYPE, NonNullable)
    }

    fn open(&self, _: u32, bytes: &ByteBuffer) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready(bytes.clone(), 0))
    }

    fn cuts(&self, _: u32, _: Option<&ByteBuffer>) -> Cuts {
        Cuts::Anywhere
    }

    fn decode(&self, run: Run<'_, ByteBuffer>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = Vec::new();
        for piece in run.iter() {
            for (k, row) in piece.rows.clone().enumerate() {
                if piece.mask.value(k) {
                    let at = usize::try_from(row)? * T::WIDTH;
                    out.push(T::read(&piece.opened[at..at + T::WIDTH]));
                }
            }
        }
        Ok(PrimitiveArray::from_iter(out).into_array())
    }
}
```

Two additional `Codec` hooks exist for more complex formats:

- `Codec::block_end(&self, part: u32, row: u64) -> Option<u64>` reports the exclusive end of an independently skippable block inside a leaf (used by Lance mini-blocks in [`crates/scandal-lance-file/src/mini_block.rs`](../crates/scandal-lance-file/src/mini_block.rs) so `Gather` decodes only touched blocks).
- `Run::reads_page_bytes(&self) -> bool` lets a string or binary codec retain page bytes for byte lengths and pattern tests.

A codec opens each input once per run and reports the storage it adds. For a resident sequence with common dependencies, `ColumnPlan::blocks` supplies the first block ordinal and row count and exposes the individual blocks as a lazy refinement. `Run::selected` sizes the output. `Run::blocks` intersects each block with the selection before decoding. For example, Parquet opens references to compressed bytes and parsed headers. It inflates only contributing pages and appends them in order. The engine retains the result across batch cuts and charges its backing buffers. Indexed pages retain separate byte requests and use the same decoder.

#### Writing selected values

A direct writer is optional. Return the selected rows as an ordinary `ArrayRef` from `Codec::decode` and the engine can execute the array and export it. A codec can ignore `Run::projected()`. Use a direct writer when expanding an intermediate array would mean another allocation and a pass to select, gather or convert the values.

* For blocks of values, borrow a typed output buffer with `Destination::new(&mut out, &mask)`. Call `append` with each block in source order and a conversion returning `Some(value)` or `None` for an invalid value. The mask covers the source rows in the piece. Only selected rows invoke the conversion. The destination appends at the end of the buffer, so successive pieces can fill one column. Carry validity separately. A failed conversion is an error, never a null.
* For dictionary indices, expose the entries with `ColumnPlan::dict`. When `run.projected()` and the pieces contain only present indices, the codes codec can return `destination::Packed::encode(decoder, pages, dtype)` with a u32 codes dtype. Each `EncodedPage` holds bytes and a selection mask. Implement `IndexStream::write` to emit exactly the requested source count through `IndexSink::repeat` and `IndexSink::indices`, excluding any padding. The engine can bind a supported all-valid entry table to this array and write selected values at the requested width. A consumer that asks for codes can still get them.
* Keep the ordinary decode for pieces your writer cannot represent. [Parquet](../crates/scandal-parquet/src/chunk.rs) defers all-present page prefixes and handles other slices and missing codes in the codec. Its [hybrid reader](../crates/scandal-parquet/src/pages/hybrid_codes.rs) supplies runs and blocks. The [destination](../crates/scandal/src/gather/destination/mod.rs) owns selection and bounds checks.

Strip compaction and Arrow export share a [column writer](../crates/scandal/src/gather/destination/column.rs). It checks every fragment before reading the first index stream. Plain values, packed indices and filtered dictionary codes fill one buffer in row order. Compaction uses the native storage type. At Arrow export a requested decimal width can be applied during the gather. Shared values needed for comparisons remain addressable.

### 5. Attach evidence

Attach evidence at the node that holds it via `.with_evidence(...)`. `FieldPath` (`&[FieldOrdinal]`) is relative to that node; `&[]` means the node itself. Evidence describes the assembled logical field (not raw dictionary codes and not values beneath a separate `Validity` node). Formats supply evidence data (`ZoneTable`, `Membership`, `Sorted`, `Index`) rather than evaluating predicates directly so SQL three-valued null/NaN, fallibility, dynamic advice, and nullable-ancestor rules stay enforced in one place in the engine.

`tablet` attaches two kinds of evidence ([`crates/scandal-tablet/src/lib.rs`](../crates/scandal-tablet/src/lib.rs)):

1. **Row-group zone maps (`Evidence::Zones`)** on the table root for field `0` (`id`), built from footer min/max values with `ZoneTable::try_new`, `InclusiveUpper`, and `min_exact`/`max_exact` masks:

```rust
let zones = ZoneTable::try_new(
    DType::Primitive(PType::I64, NonNullable),
    Arc::clone(row_ends),
    ZoneColumns {
        min: Some(PrimitiveArray::from_iter(groups.iter().map(|g| g.id_min)).into_array()),
        upper: Some(InclusiveUpper(
            PrimitiveArray::from_iter(groups.iter().map(|g| g.id_max)).into_array(),
        )),
        min_exact: Some(vortex_mask::Mask::new_true(groups.len())),
        max_exact: Some(vortex_mask::Mask::new_true(groups.len())),
        ..Default::default()
    },
    &mut ExecutionCtx::new(scandal::session::new_scan_session()),
)?;
let zones = Cell::ready(zones);
plan.with_evidence(Evidence::Zones(Arc::new(move |path| {
    matches!(path, [field] if field.0 == 0).then(|| zones.clone())
})))
```

2. **Whole-column membership exclusion (`Evidence::Membership`)** on the `city` column, implementing `Membership::excludes` over the dictionary vocabulary and attaching it with `ZoneTable::with_membership`:

```rust
#[derive(Debug)]
struct Vocabulary(HashSet<String>);

impl Membership for Vocabulary {
    fn excludes(&self, query: &MembershipClause) -> bool {
        query.literals.iter().all(|s| {
            s.as_utf8()
                .value()
                .is_some_and(|v| !self.0.contains(v.as_str()))
        })
    }
}
```

Returning `true` from `excludes` proves no matching value exists in that domain; returning `false` proves nothing. Never return `true` if a matching value could be present.

For optional page-index refinement, see [`crates/scandal-toy/src/lib.rs`](../crates/scandal-toy/src/lib.rs), which pairs a coarse `ColumnPlan::packed` stream with `.with_refine(...)` and `.holding(&index)` so ScanDAL fetches the page index only when the cost model predicts refining beats reading the coarse chunk.

## Required vs. optional: what each piece buys

### Required for a working reader

Every reader must provide:

1. A `FileFormat` implementation with a name, extensions without dots and an opening recipe.
2. A non-nullable `DType::Struct` root `Plan` built from `Plan::group`, `Plan::groups`, `Plan::concat`, or `Plan::lazy` (wrapped in `Plan::deletes` if the file has row-level tombstones).
3. A `ColumnPlan` for each field (starting with `ColumnPlan::array` is enough; a custom `Codec` is optional).
4. Adherence to the core invariants:
   - **Pure and synchronous**: callbacks do no I/O, locking across waits, or thread spawning.
   - **Disjoint co-needed inputs**: among inputs that can be needed together (a leaf and the cells it uses), no byte range of an object appears twice. Share bytes through a `Cell`. Alternatives (`with_refine`) may cover the same bytes.
   - **Exact counts, bounds, and allocation safety**: every leaf, concat child, struct field, validity bitmap, and delete column must match its declared row count and `DType`. Because the scan core does not know object lengths, every reader must bounds-check emitted `Span`s against file extent, use checked arithmetic when summing row ends, and avoid pre-allocating `Vec`s directly from untrusted file counts or lengths. Note opposite flag polarities: `ColumnPlan::nullable` treats `true` as present, while `Plan::deletes` treats `true` as deleted.
   - **Sound evidence**: a lower bound may round down and an `InclusiveUpper` may round up, or be omitted; set `min_exact`/`max_exact` only when the bound actually occurs in the zone; `sum` must be exact with no overflow or rounding; `nan_count` must be supplied before float comparisons can be proved true; `Membership::excludes` must never exclude a stored value. Never attach zone evidence inside `ColumnPlan::nullable` or from a `Zoned` layout below `Dict` (those bounds are code bounds). A format answers for its statistics: wrong statistics produce wrong query results.

### Optional features and what each buys

| Optional piece | API | What it buys |
| --- | --- | --- |
| Retain trailer bytes | `Plan::holding_bytes` | Avoids re-reading payload or index bytes already delivered in the initial footer suffix. |
| Scope shared cells | `Plan::holding`, `Plan::holding_column` | Keeps shared metadata (page indexes, dictionaries, shared blocks) alive across sibling users without re-reading or re-parsing. |
| Cross-scan cache keys | `Cell::keyed`, `Cell::keyed_range`, `Cell::derived` | Lets `values::Store` reuse parsed footers, column metadata, dictionaries, and derived zone tables across scans of the same object revision. |
| Dense row promise | `FileFormat::dense()`, `Plan::groups` | Lets tables and `COUNT(*)` answer from metadata without opening data pages or files. |
| Buffer alignment | `FileFormat::alignment()` | Requests aligned read buffers from hosts to avoid copies when zero-copy decoding requires alignment. |
| Direct output | `Destination`, `Run::projected`, `IndexStream` | Appends selected values or defers dictionary expansion until the output width is known. |
| Custom `Codec` + cuts | `Codec`, `Cuts::Anywhere`, `Codec::block_end` | Shares opened inputs and decoded results across batches, fuses adjacent leaves into one `Run`, and lets `Gather` select individual blocks. |
| Coarse/fine refinement | `ColumnPlan::packed`, `Plan::with_refine` | Exposes a coarse chunk and an optional finer page grid; ScanDAL fetches the index only when its price beats reading the coarse chunk (for example skipping the index on high-latency links when the whole chunk is cheap). |
| First-class dictionaries | `ColumnPlan::dict`, `ColumnPlan::read_entries` | Evaluates predicates on the entry table first, pushes filters into codes, and skips reading codes or values when entries rule out all rows. |
| Separate validity | `ColumnPlan::nullable` | Evaluates `IS NULL` / `IS NOT NULL` and null-only checks without reading value pages. |
| Separate list offsets/elements | `ColumnPlan::list` | Answers list-length checks without reading elements, pushes element predicates down, and reads only needed element ranges for selective queries and `UNNEST`. |
| Row-level deletes | `Plan::deletes`, `Plan::deleting`, `ColumnPlan::selected_flags` | Excludes deleted rows without renumbering addresses or invalidating child statistics; `selected_flags` avoids reading delete pages outside requested rows. |
| Zone statistics | `Evidence::Zones`, `ZoneTable`, `Cell::zones` | Prunes groups/pages, proves filters true without reading data, answers exact `MIN`/`MAX`/`COUNT`/`SUM` from metadata, and supplies cardinality/distinctness facts to host planners. |
| Membership exclusion | `Evidence::Membership`, `Membership` | Rules out whole chunks or files for equality and `IN` predicates using Bloom filters, dictionaries, or hash buckets without decoding values. |
| Sort order | `Evidence::Sorted`, `Evidence::FieldOrder` | Enables binary/sorted search for `IN` lists and tighter range pruning. |
| Secondary/candidate index | `Evidence::Index`, `Index`, `Candidates` | Supplies snapshot-verified candidate or exact row sets for specific bound predicates. |
| Table-format bindings | `Plan::with_field_ids`, `Plan::with_physical_columns`, `Children::typed` | Lets Iceberg and Delta Lake bind by field ID, lets Lance tables bind by physical column index, and lets a reader decode directly into a promoted target type. |

## How to test a reader

1. **Structural and statistics audit (`scandal::audit`)**: enable the `audit` feature on `scandal` in `[dev-dependencies]` and call `scandal::audit::file(open_cell, &bytes, &session)` or `scandal::audit::audit(&plan, &[(0, &bytes)], &session)`. The audit eagerly walks every node and checks:
   - no cycles in cells or plans,
   - disjoint byte spans among co-needed inputs,
   - `holding_bytes` matches the underlying object bytes,
   - every `with_refine` plan produces the exact same rows, addresses, and deletes as its coarse alternative,
   - every `ZoneTable` matches the decoded column's min, upper bound, `min_exact`/`max_exact` attainment, `null_count`, `nan_count`, and `sum`.

   Compare the returned `ArrayRef` against an independent reference reader or the rows written to the fixture. Note that `audit` decodes full leaves with an all-true mask and does not test `Evidence::Membership`, `Evidence::Sorted`/`FieldOrder`, `Evidence::Index`, or partial row masks—test those with real scans.

2. **Serial scan tests with read accounting**: drive `Scan::open` through a minimal single-thread host loop (`worker.step(|| 0)`, `scan.next_read(0)`, `read.complete(...)`) as in [`crates/scandal-tablet/tests/common.rs`](../crates/scandal-tablet/tests/common.rs) and [`crates/scandal-tablet/tests/tablet.rs`](../crates/scandal-tablet/tests/tablet.rs). Check both output rows and `scan.stats()` (or recorded read spans) across different `LinkEstimate` profiles—for example verifying that a filtered query skips pruned groups, `COUNT(*)` reads only the footer, and a dictionary miss never reads projected columns.

3. **Differential selectivity, list, and aggregate tests (in-tree helpers)**: workspace format crates include shared harnesses from `crates/scandal/tests/support/` via `#[path = ...]`:
   - [`shares.rs`](../crates/scandal/tests/support/shares.rs): tests `0%`, `0.1%`, `50%`, `99.9%`, and `100%` filter selectivities combined with `Query::rows` selections (exercising partial masks, cuts, and row addresses), plus `lists()` for list projection and `UNNEST` with null/empty parents.
   - [`image.rs`](../crates/scandal/tests/support/image.rs): runs multi-worker scans across link estimates and simulated read latencies.
   - [`aggregate.rs`](../crates/scandal/tests/support/aggregate.rs) and [`extremes.rs`](../crates/scandal/tests/support/extremes.rs): check zone-answered aggregates and attained extrema against brute-force results.

4. **Host and table integration tests**: verify registration with `Formats::file` in DataFusion ([`crates/scandal-datafusion/tests/tablet.rs`](../crates/scandal-datafusion/tests/tablet.rs)), DuckDB ([`crates/scandal-duckdb/tests/table_scan_multi_file/extension.rs`](../crates/scandal-duckdb/tests/table_scan_multi_file/extension.rs)), Iceberg ([`crates/scandal-iceberg/tests/snapshot/mixed.rs`](../crates/scandal-iceberg/tests/snapshot/mixed.rs)), and Lance tables ([`crates/scandal-lance-table/tests/table.rs`](../crates/scandal-lance-table/tests/table.rs)).

## Register a reader in hosts

The application passes one registry to both adapters. This example enables DuckDB and Parquet files and Iceberg tables backed by Parquet.

```rust
use scandal::format::Formats;
use scandal_parquet::Parquet;
use scandal_duckdb_format::DuckDb;
use scandal_iceberg::Iceberg;

let formats = Formats::new().file(Parquet).file(DuckDb).table(Iceberg);
scandal_datafusion::register_table_functions(&ctx, formats.clone())?;
db.register_formats(session, formats)?;
```

For the complete distribution use `scandal_formats::defaults()`. An executable can extend it with `.file(scandal_tablet::Tablet)`. Each adapter validates names, extensions, option declarations and SQL collisions before installing functions. File names and extensions match without regard to ASCII case.

Each entry gets `scandal_<name>`. When a file and a table share a name, the table keeps it and the file gets `_file`. For example, registering both Lance readers gives `scandal_lance` and `scandal_lance_file`. DuckDB reserves the `scandal_take_` and `scandal_revision_` prefixes.

In DataFusion, directory listings skip relative path components starting with `.` or `_`. Every other file matching the listing or glob must have a recognized extension in `Formats`, and a format-specific function selects files of its own format. Explicit file paths are checked directly. DuckDB uses its native glob expansion with the reader's first registered extension as a hint.

### File options and prerequisites

A file reader declares typed `options()` and can return a reader holding the selected values from `bind(options)`. Returning `None` keeps the registered reader. `Formats::of` skips readers with required arguments. For example, `scandal_duckdb(path, table)` binds a catalog name. Its reader returns `false` from `trailer()` because it reads a header. Its `check(path)` requests the sizes of the possible write-ahead logs through `Lookup`. Each file must pass this check before its catalog opens.

## Table formats and column identities

Implement [`TableFormat`](../crates/scandal/src/format.rs) for the catalog or snapshot layout. Declare each SQL option with an `OptionSpec` giving its name, type and whether it is required. Required arguments follow the path. DuckDB exposes optional arguments by name. DataFusion accepts a single optional literal matching the first compatible type, or name and value pairs.

1. In `open`, request the metadata needed to pin a schema and revision. Return `Lookup::Ready(Arc<dyn Table>)` when the table is bound.
2. Use [`Lookup`](../crates/scandal/src/lookup.rs) for path dependencies. `list` receives direct children with their full paths and any available sizes, modification times in Unix milliseconds and opaque revisions. `sizes` receives optional lengths in request order. `whole` builds a cell from the length of one object and permits a single GET. `read` binds a cell to a vector of paths indexed by `Span::object`. Use `whole_with_link` when parsing needs the estimate for the resolved object. Use `read_immutable` only when the path itself identifies immutable contents. The continuation returns the next lookup.
3. Implement `Table::dtype` and `count` with the facts available at bind. Use `Cardinality::Exact`, `Cardinality::Estimate` or `None`. If `plan(None)` returns `Ready`, the plan is complete. Otherwise the host defers its requests until `plan(filter)` can prune them. For a complete plan, return a `ReadyTable` containing the plan and its count.
4. Resolve file readers through `formats.named(name)` or `formats.of(path)`. Keep one opening cell per file. Use `Plan::with_objects` on the root to associate consecutive object numbers starting at zero with paths and revisions.

### Delta Lake

Register `scandal_delta::Delta` and the file reader named `parquet` in the same list.

```rust
let formats = scandal::format::Formats::new()
    .file(scandal_parquet::Parquet)
    .table(scandal_delta::Delta);
formats.validate()?;
```

Open the table root. Omit options for the latest snapshot, or pass one of
`version` (unsigned) and `timestamp` (Unix milliseconds). When in-commit
timestamps are enabled, the enablement version and timestamp separate
the two clocks. Earlier commits use file modification times adjusted to
increase by at least one millisecond per version. With the feature disabled,
all commits use adjusted modification times. Timestamp travel requires
a contiguous history of original commits and the relevant file times.

ScanDAL selects the newest complete checkpoint. A `_last_checkpoint` hint
can distinguish equivalent checkpoints. Classic and multipart checkpoints
load alongside the log tail. A UUID checkpoint supplies sidecar paths,
so its sidecars load alongside the tail. Compacted JSON intervals can
replace the commits they cover in replay. All checkpoint and data Parquet files use the
registered reader. Checkpoint projection skips tombstones and transaction
records and uses footer null counts to skip absent actions in each row group.

Active files occupy directory slots in log path order. A row address is the
slot number times `Directory::STRIDE` plus the physical row in the file.
Replacing a deletion vector changes visibility while preserving file offsets.
Inline Z85 vectors and file ranges supply delete masks. With `numRecords` and
vector cardinalities, `COUNT(*)` needs neither data footers nor vector bytes.

Partition constants and file statistics use physical column names.
An omitted nullable partition key reads as null. Typed checkpoint values
retain their physical units until conversion to the table schema.
Directory evidence bounds live values, including with `tightBounds=false`.
Wide null counts prove only all-null or no-null. Truncated string and timestamp
bounds support exclusion without claiming that an extremum occurs.
Struct fields map by physical name or Parquet field ID at every depth, including
inside array elements and map keys and values. File statistics follow the
physical name of each component. Dots inside a name are literal.
Added nullable columns read as null. Supported promotions include wider signed
integers, float to double, and decimal precision increases at fixed scale.
Unsupported reader features and unsupported declared type changes fail at open by name.

Both SQL hosts expose `scandal_delta('table')`. To pin version 42, use
`scandal_delta('table', 'version', 42)` in DataFusion or
`scandal_delta('table', version=42)` in DuckDB. In Polars use `scandal.scan_delta("table", version=42)`.
See the [snapshot tests](../crates/scandal-delta/tests/snapshot.rs)
for an example of driving the lookup directly and checking row counts
without opening data files.

### Iceberg

Iceberg looks up each data file by the manifest's `file_format` name (case-insensitive), including paths with no extension. Position deletes use the registered reader named by the delete manifest. The table validates and decodes v3 Puffin deletion vectors (header and CRC-32), rejects equality-delete manifests with an error, validates v3 row-lineage metadata (`first_row_id`/`next_row_id`), and defers manifest-list and manifest reads to `Table::plan(filter)` so query predicates can prune manifests before data or delete files open. Manifest metrics, partition values, and deletes address the snapshot's fields and physical positions.

A file reader that stores logical field IDs for Iceberg or Delta Lake attaches them with `Plan::with_field_ids(Vec<FieldIds>)`. Each `FieldIds` has an optional `id` and recursive `children` in file order. A list has one element child and a map has a key and a value. Physical wrappers around repeated values carry no logical identity.

Build a target bottom up with `TargetField::structure`, `list` and `map`, or derive a tree from a known type with `TargetField::new`. Assign `physical_name`, `field_id` and `initial_default` at the relevant node. Call `SchemaEvolution::bind_file` with root partition constants in ordinal order, or `bind_with` to resolve aliases scoped by parent ID. The plan can bind an unopened file whose schema is already known.

- Positive Iceberg field IDs in the file take precedence.
- A field without an embedded ID uses the table property `schema.name-mapping.default` if present.
- Without that mapping, matching by current field name is allowed only when retained schemas have consecutive IDs from zero, every ID through `last-column-id` is accounted for, and names and IDs stayed paired. Otherwise supply `schema.name-mapping.default` so renames or reused IDs cannot bind old data to an unrelated column.
- Each struct binds its children independently. List elements, map keys and map values keep their IDs and roles. Missing fields use their initial default or null when nullable. A non-null identity partition value supplies any omitted enclosing structs. Required fields without a default must exist in a present parent.

### Lance tables

Lance tables select each fragment file by extension and use the registered Lance reader for extensionless paths. Array deletion files require the Arrow IPC reader. The table decodes Roaring bitmaps. The manifest supplies field identities, physical column indexes, and row alignment.

Physical column indexes default to top-level field ordinals. A reader with different indexes attaches `Plan::with_physical_columns`, using `None` for a field spanning several columns. `PhysicalPath::bind` visits each stored scalar, packed struct or repeated value. `Plan::with_physical_fields` binds the target type, enclosing ordinals and nullability, and physical columns in target order. Its `PhysicalPath` supplies values and ancestor flags from the same stream. Native Lance IDs stay in the manifest binding. A missing nullable field contributes nulls. Struct children in sibling files share fragment row coordinates. Repeated fields bind all contributing files together so their leaf pages can be aligned on the same parent rows. Deletes in any file hide those positions across the fragment, including for count-only queries.

### Lance structural files

Lance 2.1 and 2.2 store repetition and definition levels with each leaf. ScanDAL uses the repetition index to locate all mini-blocks touching a selected row, including continuations. A full-zip page exposes individual rows. Within the intersection of sibling pages, each path supplies validity and list offsets in the same row range. Structs and lists use `ColumnPlan::structure` and `ColumnPlan::list`. Maps use their key and value entry struct. Fixed-size lists of structs group a fixed number of child slots per parent. Lance 2.2 supports both of these layouts.

For a nullable struct, `ColumnPlan::struct_flags` declares equivalent validity sources by relative descendant path. A filter or projection such as `s.a.b` can use the levels from `b` for both enclosing structs. The page containing a constant may have separate level streams without any value bytes. Flat binary columns also support `BlobLayout`, reading each non-empty payload from its descriptor offset and length.

### Format-specific reader notes

- **Parquet (`scandal-parquet`):** Lowers a column chunk to `ColumnPlan::dict` only when `page_encoding_stats` (or `encodings`) proves 100% dictionary pages with no plain fallback; attaches split-block Bloom filters as `Evidence::Membership`; decodes nested Dremel structures and shredded `arrow.parquet.variant` via `ShreddedPack`; routes `DELTA_*`, `BYTE_STREAM_SPLIT`, and `INT96` through dedicated/Arrow decoders. Because `parquet-rs` 60.2 drops `false` `is_min_value_exact`/`is_max_value_exact` bits on fixed types, exactness flags are re-read from footer bytes (`precision.rs`); old Arrow C++ (`parquet-cpp version`) FLBA decimal min/max bounds are ignored while keeping null counts. Invalid dictionary codes under null rows are legal—validate codes in bulk and re-check only non-null lanes on failure. When footers omit `distinct_count`, string cardinality inference cross-checks compressed payload and dictionary sizes and declines ambiguous cases rather than extrapolating from raw bits-per-value.
- **Vortex (`scandal-vortex`):** Vortex's lazy layout and lazy struct type retain the deserializing `VortexSession`, so `values::Store` caches only the resolved postscript plus raw schema/layout FlatBuffers and reconstructs lazy views at bind time. Children under nullable Vortex structs are unmasked, so nested metadata aggregates qualify only along chains of required parents (unlike Parquet, where definition levels preserve nullable-ancestor leaf stats).
- **DuckDB files (`scandal-duckdb-format`):** Rejects any `.duckdb` file with a companion `.wal` sidecar (even empty; only `NotFound` counts as absent) because ScanDAL reads checkpointed snapshots and does not replay WALs. Row-group delete positions always use `vector_idx * 2048`.
- **Arrow IPC (`scandal-arrow`):** `FieldNode` null counts are withheld as exact evidence when dictionary nulls or extension semantics can introduce logical nulls.

## Row counts

`Plan::rows()` gives the address space, including gaps between files.
`Plan::count(session)` gives the physical record count or its ceiling and
inclusive bounds on live rows. The count is exact when the bounds meet.

Use `Count::new(rows).file(format)` for a manifest entry. Each
`.deleting(min, max)` adds the size bounds of one mask. A deletion vector
has a declared size. A position file can repeat positions or cover other
files, so its row count supplies only an upper bound. A file that can
hide rows may exclude any number of positions until opened.

`Plan::deletes` combines resident masks by position. With unresolved
masks, the union covers at least the largest known minimum and at most
the sum of the maxima, capped by the physical rows. A lazy directory
supplies one `Count` per file through `Plan::with_counts`. An unfiltered
`COUNT(*)` uses exact totals directly and resolves visibility only for
files whose bounds differ.

## Combine sources

Concatenate same-schema `Arc<Plan>` values from different sources into one scan (for example an Iceberg snapshot, in-memory resident columns, and host-served byte buffers):

```rust
let plan = Plan::concat(dtype, vec![snapshot, resident, host_bytes])?;
let scan = Scan::open(Arc::new(plan), query, config)?;
```

Each part has the same schema and may itself be a concatenation. Addresses span each preceding part's full address space, including gaps in a `Directory`. Catalog evidence and sort order apply within the part that declares them. One filter, aggregate, limit, or Top-N applies across the combined input (the host orders Top-N winners for display), and duplicate rows are preserved.

Use `Plan::with_objects` to map local object numbers to `Object { name, revision }` pairs on a file or directory node. A declaration shadows the same object number in an ancestor while leaving other host pins available. Equal names with equal nonempty revisions identify shareable bytes across scans; an empty revision stays private to its declaration. Resident columns (`ColumnPlan::resident` / `ColumnPlan::constant`) need no reads. See [`crates/scandal-iceberg/tests/snapshot/mixed.rs`](../crates/scandal-iceberg/tests/snapshot/mixed.rs) for an end-to-end combined scan and `Gather` over its addresses.

## Size of existing readers

Lines of Rust excluding tests, blank lines, and comments (measured over each crate's `src/`):

| Reader crate | Reader lines | Decoding and dependencies |
| --- | ---: | --- |
| [`scandal-toy`](../crates/scandal-toy) | 602 | JSON footer, page indexes and sidecar deletes |
| [`scandal-tablet`](../crates/scandal-tablet) | 555 | Binary footer, dictionary, membership, lists, validity and zones |
| [`scandal-arrow`](../crates/scandal-arrow) | 702 | `arrow-ipc`, `vortex-arrow`, `lz4_flex`, `zstd` |
| [`scandal-vortex`](../crates/scandal-vortex) | 1,439 | `vortex-file`, `vortex-layout`, `vortex-array` |
| [`scandal-iceberg`](../crates/scandal-iceberg) | 3,103 | Manifest records in `apache-avro`, delete vectors in `roaring` |
| [`scandal-duckdb-format`](../crates/scandal-duckdb-format) | 7,350 | Catalog and segment decoders in the reader, compression in `zstd` |
| [`scandal-lance-table`](../crates/scandal-lance-table) | 771 | Manifests in `lance-table`, deletions via `roaring` and the registered Arrow reader |
| [`scandal-lance-file`](../crates/scandal-lance-file) | 2,861 | Protobuf and decompression in `lance-file` and `lance-encoding` |
| [`scandal-parquet`](../crates/scandal-parquet) | 14,674 | Page decompression and Arrow fallback in `parquet` |
| [`scandal-delta`](../crates/scandal-delta) | 2,068 | Log and checkpoint replay with `serde_json`, Arrow scalar parsing, shared Roaring64 decoding and the registered Parquet reader |
