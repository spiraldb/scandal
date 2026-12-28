# File readers and table sources

## Describe a file reader

Export a single description from the reader crate. For a reader with a
function `open_tail(Span) -> Cell<Arc<Plan>>`, the declaration is

```rust
use scandal_next::format::Format;

pub const FORMAT: Format = Format::new("tablet", &["tablet"], |tail, _| open_tail(tail));
```

The callback receives the initial suffix `Span` and a borrowed
`VortexSession`. The suffix ends at the file length. Read the supplied
span through a cell, ask for missing prerequisites through `Step::More`
and describe the physical schema and positions in the returned plan.
Use `Plan::holding_bytes` to keep payload bytes from the suffix available
to later reads. Scandal decides which optional evidence to fetch, how
large reads should be and how many to run at once.

Use `.aligned(alignment)` for a buffer alignment requirement.
Use `.dense()` only if every physical position is present before table
deletes. A table may then answer a count without opening the file.
`Format::open` checks this promise against the plan whenever it opens a file.

File fields match their top-level ordinals by default. A reader that
uses different storage indexes supplies `Plan::with_physical_columns`,
one optional index per field. An absent index means the field cannot
be addressed as one flat column. A reader that carries Iceberg IDs
supplies `Plan::with_iceberg_ids`. Each `IcebergField` has an optional
root ID and the descendant IDs in schema preorder, including list
elements and map keys and values. Native Lance IDs belong to Lance.

## Select readers in a host

Both SQL hosts export `defaults()` and `Formats`. The default list contains
Arrow IPC, Lance, Parquet and Vortex. Add a reader in the embedding program
or build a complete list with `Formats::new([reader::FORMAT, ...])?`.

```rust
let formats = scandal_next_formats::defaults().with(scandal_next_tablet::FORMAT)?;
scandal_next_datafusion::register_table_functions_with(&ctx, formats.clone())?;
db.register_next_formats_with(session, formats)?;
```

Each immutable list validates names and extensions at construction.
Extensions omit the dot. `formats.named(name)` and `formats.of(path)`
ignore ASCII case. Use `formats.all()` to enumerate readers and
`formats.max_alignment()` for a table that may contain any of them.

* DataFusion uses a multi-thread Tokio runtime. The default entry point is
  `register_table_functions(&ctx)`. Direct callers can supply the list to
  `NextTable::open_in_with_formats`, `iceberg_with_formats` and
  `lance_with_formats`.
* DuckDB's Rust adapter provides `DatabaseRef::register_next_formats(session)`
  for the defaults. The embedding program or extension selects readers when
  it registers functions. SQL and independently loaded extensions cannot
  add Rust callbacks to that list.

The usual SQL name is `next_<format>`, such as `next_tablet('events.tablet')`.
The table functions `next_lance`, `next_iceberg` and `next_duckdb` reserve
their names. File functions with those names receive a `_file` suffix.
DuckDB also reserves the `next_take_` and `next_revision_` prefixes.
`next_duckdb(path, table)` opens a database table and checks its WAL
separately from single-table file readers.

DataFusion directory listings skip relative path components beginning
with a dot or underscore. Every other file matching the requested listing
or glob must have a recognized extension. A format-specific function
then selects files of its own format. An explicit file path is checked
directly. DuckDB uses its native glob expansion and the first registered
extension as a hint.

## Bind a table

Both adapters pass their list to the table readers. Direct callers can use
`scandal_next_iceberg::plan_with_formats` and
`scandal_next_lance_table::Table::with_formats`. The convenience calls
`plan` and `Table::new` select Parquet and Lance respectively.

Iceberg looks up each data file by the manifest's format name, including
paths with no extension. Position delete files use Parquet. Puffin
deletion vectors retain their own addressing. Metrics, partition values
and deletes use the snapshot's fields and physical positions.

Positive Iceberg field IDs in the file take precedence. A field without an
ID uses the table property `schema.name-mapping.default` if present.
Without it, exact current names are safe only when retained schemas have
consecutive IDs from zero, every ID through `last-column-id` is accounted
for and the names and IDs have stayed paired. A rename or reuse can
otherwise attach old data to an unrelated column. Supply the mapping
when that history is incomplete or ambiguous. Nested fields require
matching embedded descendant IDs in schema order. A mismatch fails
binding when the file opens.

Lance selects each fragment file by extension, using Lance for paths
without one. The manifest supplies field identities, physical column
indexes and row alignment. A fragment column must be available as one
flat column over the same physical rows. Deletes in any fragment file
hide those positions in its siblings, including for count-only queries.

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

```rust
let plan = Plan::concat(dtype, vec![snapshot, resident, host_bytes])?;
let scan = Scan::open(Arc::new(plan), query, config)?;
```

Each part has the same schema. Parts may themselves be concatenations.
Addresses include each preceding part's full address space, including
gaps in a `Directory`. Catalog evidence and sort order apply within the
part declaring them. One filter, aggregate, limit or Top-N applies to
the combined input. The host orders Top-N winners for display. Rows
retain duplicates.

Use `Plan::with_objects` to give local numbers names and revisions.
A declaration shadows the same number in a parent and leaves other
host pins available. Equal names with equal nonempty revisions identify
shareable bytes. Each unversioned handle stays private to its declaration.
The host pins live sources for the scan and can serve spans from any
byte service. Resident columns need no reads. See
`crates/scandal-next-iceberg/tests/snapshot/mixed.rs` for a combined
scan and a gather using its row addresses.
