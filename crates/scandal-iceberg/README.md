# Read-only Iceberg v3

Enable the `iceberg` feature of `scandal-datafusion`. Pass the object-store key of an
immutable table metadata JSON file and a store rooted at its bucket or filesystem root.

```rust
use scandal_datafusion::{ScandalTableConfig, ScandalTableProvider, SnapshotSelector};

let table = ScandalTableProvider::try_from_iceberg_metadata(
    store,
    "warehouse/events/metadata/v3.metadata.json",
    SnapshotSelector::Current,
    ScandalTableConfig::new(),
).await?;
```

Use `SnapshotSelector::Id(id)` or `SnapshotSelector::Ref(name)` for time travel.
Branches use the current schema. Tags and explicit snapshot IDs use the snapshot
schema. A provider pins one snapshot. Register a new provider to refresh it.

Registration reads table metadata, the manifest list and the listed Avro manifests.
The configured lazy footer concurrency bounds simultaneous manifest reads. Manifest
counts and column metrics can eliminate files before fetching any Parquet footer
or Puffin deletion vector. All object URIs must share one store authority.
Iceberg data and delete paths must stay immutable.

Bucket locations use the literal object key after the authority. Spaces,
Unicode and partition escapes such as `p=a%2Fb` are preserved. Local `file:/`
and `file:///` URIs decode percent escapes once, with one exception. A literal
`%2F` or `%2f` in a partition name stays in that directory name. Use `/` for
directory separators. In a file URI, use `%20` for a space and `%2520` for
a literal `%20`. Store-relative paths without a URI scheme are literal keys.

For another host, use `metadata::TableMetadata::parse`, `select`,
`SelectedSnapshot::manifests`, `Manifest::decode` and `ResolvedSnapshot::resolve`.
The `lowering` feature provides Arrow schemas, Scandal schema evolution and
manifest column bounds. The host supplies all object bytes.

## Row lineage

Use `ScandalTableProvider::try_from_iceberg_metadata_with_lineage` with the same
arguments to expose two additional nullable Int64 columns, `_row_id` and
`_last_updated_sequence_number`. For a file with a first row ID, stored non-null
values take precedence. Missing or null values inherit the first row ID plus the
original file position and the file's data sequence number, respectively.
Pruning and deletion vectors preserve those positions. Files without a first
row ID return null for both fields, even if the physical columns exist.

## Scope

- Parquet files need field IDs. Top-level IDs support renames, reordering, name
  reuse, safe widening, and missing columns with initial defaults or nulls.
  A newly added struct accepts only `{}` as a non-null initial default and
  inherits each child field’s own initial default. Lists and maps support
  empty defaults. Existing containers require unchanged nested structure and IDs.
- Primitive types include decimal up to precision 38, date, time and microsecond
  or nanosecond timestamps. UUID uses Arrow's UUID extension. Fixed-width data
  is exposed as binary with the top-level width checked against the footer.
  Unknown columns are nullable and contain only nulls.
- Variant uses the Arrow Parquet variant extension. Geometry and geography
  expose WKB bytes with the Iceberg type string in field metadata. The reader
  does not interpret coordinates or transform reference systems.
- The reader handles Puffin deletion vector ranges. Equality deletes, legacy
  positional delete files, encrypted objects, and non-Parquet data files are
  unsupported by the metadata entry point.
- Catalog lookup, writes and snapshot maintenance belong to the caller.
