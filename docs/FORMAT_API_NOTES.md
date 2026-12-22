# Format API follow-ups from the Iceberg reader

These are design questions for later work. The examples describe what an adapter author has to get right today. The proposed changes are independent of the Iceberg file format.

## Make incorrect results harder to express

### Choose how fields match once

[SchemaEvolution::resolve_mappings](../crates/scandal/src/plan/combinators/schema_evolution.rs) falls back to names when no physical IDs exist. With even one ID, a target with an unmatched ID can become a missing field. A dropped field and a new field with its old name can consequently read the old values or synthesize nulls depending on the other columns in the file.

[ExpansionRequest::expand_table_file](../crates/scandal/src/format/request/file.rs) also resolves by name. The reader has to combine embedded IDs and [explicit aliases](../crates/scandal-iceberg/src/metadata/mapping.rs), check for missing IDs and apply [FileSchemaPolicy::project_with_field_ids](../crates/scandal/src/format/directory/mod.rs) before using it. A table can carry the right schema and still take the wrong resolution path.

Let the table declare a matching policy once. Support strict IDs, names, and explicit name mappings for older files. Bind that policy to an opened file before translating predicates, projections or evidence. Test dropped and reused names with no IDs, partial IDs, duplicates and reordered fields.

### Keep missing fields distinct from null values

An identity partition can supply a missing source field. A stored null stays null. A row lineage field has different semantics because a stored null inherits the file default. An unknown field must ignore a stored value altogether. These cases produce different answers from the same physical array.

The mixed-file regression also exposed a pruning hazard. A stored upper bound of zero eliminated both files under `region > 0` even though the manifest supplied regions 11 and 22. The reader now drops those bounds. Let the schema mapping declare which values it replaces and which statistics it invalidates in one place. Exercise missing, present-null and present-non-null values with the same predicate.

### Preserve child identities and physical types

[LazyNode::field_ids](../crates/scandal/src/plan/traits.rs) describes root columns. Two structs can have the same root ID, names and types while a child has been dropped and recreated. The [Parquet adapter](../crates/scandal-parquet/src/format/mod.rs) checks nested identities separately and rejects changes it cannot project. Expose an identity tree alongside the physical schema, including list elements and map keys and values. Resolve it recursively and mask defaults under null parents.

[Parquet conversion](../crates/scandal-parquet/src/metadata.rs) can map fixed-width bytes to binary while a UUID of the same width becomes an extension type. The [table schema conversion](../crates/scandal-iceberg/src/lowering.rs) must agree on both the logical type and the storage constraints that survive conversion. Preserve width and extension annotations in the physical descriptor. Test plain fixed bytes of length 16 next to a UUID and a missing UUID with a default.

### Distinguish file positions from output positions

[FieldMapping::RowId](../crates/scandal/src/plan/combinators.rs) adds its base to positions in the current leaf. Passing the same file base to two row groups repeats IDs. A prefix sum of surviving groups also gives the wrong answer after pruning. If the first group has 100 rows and the scan opens a window starting at 7 in the second group, its first file position is 107, even if no earlier row survived.

Expose a file-relative origin and extent on each physical window. Keep that coordinate system through splits, masks and deletes. A format should be able to request a position expression without separately implementing [row group prefix sums](../crates/scandal-parquet/src/metadata.rs) and [window offsets](../crates/scandal-parquet/src/chunk/fields.rs).

### Declare what a computed field reads and what it proves

Stored row IDs override generated IDs. Null stored IDs inherit a value. The mapping must request the stored column for filters and projection, yet its raw null count, min, max and membership index cannot describe the filled values. An all-null physical column can produce a different non-null result on every row.

Today this decision spans [mask translation and field lowering](../crates/scandal/src/plan/combinators.rs), [projection evidence](../crates/scandal/src/plan/combinators/projection.rs), and manifest statistics. Give each mapping one declaration of physical dependencies, coordinate requirements and valid evidence. Default transformed fields to unknown evidence. Test an inherited value outside the physical min/max in both a predicate and a projection.

[FillNulls](../crates/scandal/src/plan/combinators/lineage.rs) also needs a flat leaf to get decoded values. A dictionary's codes are unsuitable for filling missing values. Allow a typed expression over a child plan so wrappers can preserve dictionary planning, read previews and decode context without forwarding leaf methods by hand.

### Validate deletes in the original domain

[DeleteSource::fetch_deleted](../crates/scandal-iceberg/src/data_file/deletes.rs) returns an intersection with surviving rows. If a three-row file has a delete at position 9, validating that intersection sees an empty set. Check the full decoded vector against its file extent and declared cardinality before caching or intersecting. Keep whole-vector validation separate from selection-specific work.

[IcebergDataFile](../crates/scandal-iceberg/src/data_file/mod.rs) has an exact physical row count even when live count is unknown. [IcebergTable](../crates/scandal-iceberg/src/table.rs) must separately decide whether COUNT(*) can use that number. Give physical extent, visible count and estimates distinct types. Test a pruned first group, a delete in a later group and a metadata-only count against the same file.

## Make unnecessary reads visible

### Keep the choice of reader in the host

[FileFormat::name](../crates/scandal/src/format/mod.rs) is diagnostic. A file extension is a hint. Neither provides a stable mapping from a table's manifest value to a configured reader. The same Parquet reader may need different field validation for two tables. A format registry keyed only by extension or display name can silently reuse the wrong settings.

The [Iceberg host](../crates/scandal-datafusion/src/provider/iceberg/metadata.rs) resolves the manifest's format against the selected schema. Keep that choice separate from opening a file. Give other table adapters a reusable way to bind a configured reader for the lifetime of a snapshot, with clear errors for unknown formats. Test a mixed snapshot whose file suffixes disagree with the manifest and a pruned file whose footer is unavailable.

### Separate object identity, size and reuse

[ScandalObjectEntry::with_size](../crates/scandal-datafusion-adapter/src/provider/object.rs) alone still allows a registration HEAD. An immutable file also needs a revision or a trusted immutable token. A known length cannot establish immutability. Provide constructors for immutable snapshot objects and mutable paths that make the expected validation I/O explicit. Test registration against a store where only metadata objects exist.

[IcebergDataFile::inner](../crates/scandal-iceberg/src/data_file/mod.rs) must bind the object on every scheduler, including cache hits. Only restartable metadata may survive a scan. Separate reusable physical metadata from scheduler-bound handles in the return type of open. Include the table projection in the identity of cached projected nodes, or cache only physical metadata.

### Keep sidecars attached to their owner

[Provider registration](../crates/scandal-datafusion/src/provider/iceberg.rs) now keeps each resolved format and schema binding with its entry. It still aligns entries, object specs and optional deletion sidecars by order. The sidecar iterator advances only on files with deletes. Sorting or filtering one list independently can attach a valid blob to the wrong file.

Use a single per-file binding with typed references to its data and sidecar objects. Keep raw manifest references separate from store keys. For example, decoding a literal %2F in an object key can change the partition path. Exercise interleaved files with and without deletes, shared Puffin objects, distinct byte ranges and escaped partition names.

### Let the planner see manifest prerequisites

[Snapshot registration](../crates/scandal-datafusion/src/provider/iceberg/metadata.rs) fetches every listed manifest before receiving the query. The footer concurrency setting also controls manifest fetches. File pruning can save data and delete reads but cannot save those manifest reads.

Expose the selected manifest list as a partition source with partition summaries, spec IDs and required delete dependencies. Let Scandal schedule independent manifest work after predicate binding. Never infer that a skipped or failed delete manifest means zero deletes. Measure registration, first batch, manifest requests, footer requests and deletion-vector bytes separately on a partitioned table with multiple specs.

### Separate pruning bounds from exact answers

[Manifest bounds](../crates/scandal-iceberg/src/data_file/bounds.rs) may be truncated, missing or encoded before a type promotion. A lower bound can exclude files without ever occurring in the data. A delete can remove the only occurrence of a physical minimum. A boolean argument to a statistics constructor is easy to misread here.

Provide named constructors for conservative bounds and exact extrema, and explicit rules for which facts survive row removal and casts. Test truncated strings, promoted integers, nulls, NaNs and a deleted minimum against a full scan.
