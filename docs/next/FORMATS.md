# File readers and table sources

## Register a reader

A reader crate submits one static description. The name is the spelling a
manifest can use. Extensions omit the dot. Both lookups ignore ASCII case.

```rust
use scandal_next::format::{Format, register};

register! {
    Format::new("tablet", &["tablet"], |tail, _, _| open_tail(tail))
}
```

The callback takes a suffix `Span`, a borrowed `VortexSession` and a table
name (empty for ordinary files). It returns a `Cell<Arc<Plan>>`. The end
of the suffix is the file length. Use cells to express prerequisites and
return a plan with the physical schema and row count. Scandal decides which
optional work to do, read sizes and concurrency. A reader needing aligned
buffers sets `alignment` with struct update syntax. A database reader sets
`database` to supply sidecar paths and check their lengths. Set
`dense: true` only when the file has no holes or internal deletes. This
lets a table prove row counts from its own manifest and delete counts.

When the file carries field identities or uses nonordinal column addresses,
attach one `FileField { id, column }` per root with `Plan::with_file_fields`.
An absent ID leaves identity to the table. An absent column means there is
no single flat storage index for that field. Without this metadata, fragment
column indexes address top-level ordinals.

## Link the host

Link the reader into the host binary, for example with
`use scandal_next_tablet as _;`. The `scandal-next-formats` crate links the
shipped readers and validates SQL names. There is no mutable registry.
`Format::all()`, `Format::named(name)` and `Format::of(path)` expose the same
readers to other hosts. Duplicate names and ambiguous extensions fail lookup.

* DataFusion calls `scandal_next_datafusion::register_table_functions(&ctx)?`
  on a multi-thread Tokio runtime. `NextTable::open(paths).await?` accepts
  local files and `NextTable::open_in` uses session object stores.
* DuckDB calls `DatabaseRef::register_next_formats(session)?` in the Rust
  adapter. The bundled extension does this in `scandal_duckdb::initialize`.
  A new reader must be linked into that extension or the embedding Rust
  binary. SQL and separately loaded extensions cannot add callbacks to its
  inventory.

Both SQL hosts expose `next_tablet('events.tablet')` when linked with Tablet.
The usual name is `next_<format>`. The snapshot functions own `next_lance`
and `next_iceberg`, so file readers with these names get a `_file` suffix.
Database files take the table name as a second argument. DataFusion file
discovery needs a registered extension. DuckDB uses the first extension as
a glob hint.

## Bind a table

Iceberg uses `Format::data` with each manifest entry's format name, even when
the path has no extension. Table data files must open without a database
table argument. Position delete files use Parquet. Puffin deletion vectors
retain their own addressing. Metrics, partition values and deletes refer to
the snapshot's fields and physical positions.

Embedded IDs must be positive Iceberg field IDs. Native IDs in a different
namespace are unsafe, including zero-based Lance IDs. For a root without an
ID, an explicit `schema.name-mapping.default` supplies aliases. Without that
property only exact current names are available. An unknown or visibly
reused name fails binding. **After a rename, current names alone are unsafe.**
If schema history is incomplete, an old name reused for another field can
look like an exact match. Supply IDs or a complete name mapping. Root IDs
cannot establish changed child identities, so ID-less nested fields and
nested evolution visible in schema history fail binding.

Lance fragments use each data path's extension, with native Lance for
extensionless paths. The manifest supplies field IDs, physical column
indexes and row alignment across files. A fragment column must be available
as a flat column over the same physical rows. Deletes in any fragment file
hide the same positions in its siblings, including for count-only queries.

## Combine sources

```rust
let plan = Plan::concat(dtype, vec![snapshot, resident, host_bytes])?;
let scan = Scan::open(Arc::new(plan), query, config)?;
```

Each part has the same schema. Attach local object numbers to stable names
and revisions with `Plan::with_objects`. The host can serve a requested span
from any byte service. Pin a live source for the scan. Resident columns
can use ready values and need no reads. One filter, aggregate, limit or
Top-N applies across the concatenation. The host orders the Top-N winners
for display. Rows retain duplicates. See
`crates/scandal-next-iceberg/tests/snapshot/mixed.rs` for the complete host
and the union comparison.
