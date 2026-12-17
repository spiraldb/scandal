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

For another host, use `metadata::TableMetadata::parse`, `select`,
`SelectedSnapshot::manifests`, `Manifest::decode` and `ResolvedSnapshot::resolve`.
The `lowering` feature provides Arrow schemas, Scandal schema evolution and
manifest column bounds. The host supplies all object bytes.

## Scope

- Parquet files need field IDs. Top-level IDs support renames, reordering, name
  reuse, safe widening, and missing columns with scalar initial defaults or nulls.
  Structs, lists and maps require unchanged nested structure and IDs. Nested
  evolution and complex initial defaults are unsupported.
- Primitive types include decimal up to precision 38, date, time and microsecond
  or nanosecond timestamps. Fixed and UUID values use binary storage.
- The reader handles Puffin deletion vector ranges. Equality deletes, legacy
  positional delete files, encrypted objects, and non-Parquet data files are
  unsupported by the metadata entry point.
- Catalog lookup, writes and snapshot maintenance belong to the caller.
