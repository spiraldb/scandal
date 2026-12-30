# Add a table format

A table format turns a table location into a [plan](../internals/plans.md) whose children are data files, without doing I/O or depending on any file-format crate. You implement [`TableFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) and [`Table`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) in a crate that depends only on `scandal`, and the host drives every listing, metadata read, and scan. This walkthrough follows [`scandal-lance-table`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/lib.rs), the smallest table format in the repository, and quotes [`scandal-delta`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/plan.rs) and [`scandal-iceberg`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/format.rs) where they show manifest statistics, schema evolution, or deferred manifest reads.

## Resolve a snapshot

```rust
fn manifest(size: u64, version: u64) -> VortexResult<Cell<Manifest>> {
    let span = Span {
        object: 0,
        offset: 0,
        len: size.try_into()?,
    };
    Ok(Cell::read(span, move |bytes| {
        Ok(Step::Ready(Table::manifest(bytes, version)?, bytes.len()))
    })
    .keyed_range::<Lance>(span, 0))
}

#[derive(Debug)]
pub struct Lance;

impl TableFormat for Lance {
    fn name(&self) -> &str {
        "lance"
    }

    fn options(&self) -> &[OptionSpec] {
        &[OptionSpec {
            name: "version",
            kind: Argument::Unsigned,
            required: false,
        }]
    }

    fn open(
        &self,
        at: &str,
        options: &Options,
        formats: &Formats,
        session: &VortexSession,
        link: LinkEstimate,
    ) -> VortexResult<Lookup<Arc<dyn Bound>>> {
        vortex_ensure!(options.keys().all(|k| k == "version"), "expected version");
        let version = options
            .get("version")
            .map(|v| v.parse())
            .transpose()
            .map_err(|_| vortex_err!("invalid Lance version"))?;
        let root = at.trim_end_matches('/').to_owned();
        let session = session.clone();
        let formats = formats.clone();
        Ok(Lookup::list(format!("{root}/_versions"), move |paths| {
            let (version, path) = select(paths.into_iter().map(|entry| entry.path), version)?;
            Ok(Lookup::whole(
                path,
                move |size| manifest(size, version),
                move |manifest| Self::bind(root, manifest, formats, session, link),
            ))
        }))
    }
}
```

`TableFormat::open` returns a [`Lookup`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/lookup.rs), a chain of questions the host answers synchronously or asynchronously: `Lookup::list` lists immediate children under a prefix, `Lookup::whole` fetches one file whose size may be unknown and parses it through a [`Cell`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) (a lazy parse recipe), `Lookup::sizes` fetches byte lengths for paths missing from the manifest, and `Lookup::read` (or `Lookup::read_immutable`) runs one `Cell` over a fixed list of paths.

In `Lance::bind`, you keep the byte sizes already recorded in the manifest and call `Lookup::sizes` only for paths that lack one, such as deletion files. Tagging the manifest cell with `Cell::keyed_range` lets later scans reuse the decoded manifest from the shared value store ([memory and caching](../internals/memory.md)). If you issue I/O directly inside `open`, your format bypasses host credentials and caching; if you request sizes for files whose length the manifest already gives, bind pays an extra round trip per file.

## List the files with row counts and statistics

Opening every file footer at bind time scales linearly with file count before any filter can prune files. Build a lazy concatenation and attach per-file row counts through [`Count`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/count.rs):

```rust
let mut count = rows.map_or_else(|| Count::unknown(limit), Count::new);
for file in &f.files {
    // ...
    let reader = data_format(&formats, &file.path)?;
    count = count.file(reader.as_ref());
    // ...
}
if let Some(file) = &f.deletion_file {
    // ...
    count = count.deleting(deleted.unwrap_or(0), deleted.unwrap_or(limit));
}
counts.push(count);
end += if compact { limit } else { Directory::STRIDE };
ends.push(end);
// ...
let plan = Plan::lazy(dtype.clone(), ends.into(), move |i| { /* ... */ })?;
let plan = plan.with_counts(counts)?.with_objects(objects)?;
```

Each file gets a row range ending at `ends[i]`, or a `Directory::STRIDE` (`2^40`-row) slot via [`Directory::lazy`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) when row counts vary or are unknown. `Count::new(rows)` records the manifest's physical row count, `.file(reader.as_ref())` drops the lower bound to zero when the file format can hide rows internally (`!reader.dense()`), and `.deleting(min, max)` subtracts the deletion mask's inclusive size range.

Lance manifests carry no column bounds. When a manifest stores column min/max bounds, null counts, or partition values, expose them on the directory node via `Plan::with_field_zones` and a [`ZoneTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) aligned to `Directory::row_ends(n)`, as Delta does:

```rust
let ends = Directory::row_ends(n);

let mut zones = BTreeMap::new();
for (path, column) in &schema.columns {
    if !files.iter().any(|file| file.metrics.available(column)) {
        continue;
    }
    let ends = Arc::clone(&ends);
    let session = session.clone();
    let key = path.clone();
    zones.insert(
        path.clone(),
        Cell::zones(metrics.clone(), move |(schema, files)| {
            let zones = files
                .iter()
                .map(|f| f.metrics.zone(schema, &key))
                .collect::<Vec<_>>();
            ZoneTable::from_zones(
                schema.columns[&key].dtype.clone(),
                Arc::clone(&ends),
                &zones,
                &mut ExecutionCtx::new(session.clone()),
            )
        }),
    );
}
Ok(Arc::new(
    directory.with_field_zones(move |path| zones.get(path).cloned()),
))
```

Wrapping each column's zone table in `Cell::zones` builds it only when a query references that column, turning manifest facts into [evidence](../internals/evidence.md) before opening any data footer. Omit `with_counts`, and unfiltered `COUNT(*)` or planner estimates must open footers; omit `with_field_zones`, and selective queries must open every data file to read bounds the manifest already held.

## Name the file format of each file

```rust
struct Data {
    reader: Arc<dyn FileFormat>,
    tail: Span,
    footer: OnceLock<Cell<Arc<Plan>>>,
}

impl Data {
    fn footer(&self, session: &VortexSession) -> Cell<Arc<Plan>> {
        self.footer
            .get_or_init(|| self.reader.open(self.tail, session))
            .clone()
    }
}

fn data_format(formats: &Formats, path: &str) -> VortexResult<Arc<dyn FileFormat>> {
    let path = FilePath::new(path);
    if path.extension().is_none() {
        formats.named("lance")
    } else {
        formats
            .of(path)
            .ok_or_else(|| vortex_err!("unregistered Lance data file {}", path.display()))
    }
}
```

`open` receives the host's [`Formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) registry. Look up each file's reader by extension (`formats.of(path)`) or by manifest format name, as Iceberg does with `formats.named(&data.file_format)`. Both skip file formats that require extra options. Open the file with `reader.open(Span::first(number, len, file_count, link), session)`, where `Span::first` uses the host's `LinkEstimate` to fetch either a 65,535-byte trailer or the full file in one round trip.

Because every [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) produces the same `Cell<Arc<Plan>>`, any registered [file format](file-format.md) works inside any table format. Metadata files use the same registry: Lance reads Arrow IPC deletion files through `formats.named("arrow")?`, and Delta reads Parquet checkpoints through `formats.named("parquet")?`. Hard-coding a file-format crate locks your table to one storage format; omitting `OnceLock` and calling `reader.open` per column gives the scheduler separate footer cells and opens the same file repeatedly.

## Attach deletes

```rust
let offsets = match file.file_type {
    DeletionFileType::Bitmap => Cell::read(span, |bytes| {
        set(RoaringBitmap::deserialize_from(&bytes[..])?)
    }),
    DeletionFileType::Array => { /* decode row_id through formats.named("arrow")? */ }
};
```

```rust
let deletes = fragment
    .deletion_file
    .as_ref()
    .map(|file| -> VortexResult<_> {
        let set = files.deletes[&fragment.id].clone();
        ColumnPlan::checked_flags(rows, set, file.num_deleted_rows.map(|n| n as u64), session)
    })
    .transpose()?;
// ...
let plan = match deletes {
    Some(flags) => Plan::deletes(Arc::new(plan), Arc::new(flags))?,
    None => plan,
};
if visibility.is_empty() {
    return Ok(plan);
}
let plan = Arc::new(plan);
let refine = Cell::read(visibility, move |files| {
    let mut group = Arc::clone(&plan);
    for file in files {
        group = group.with_file_deletes(&file)?;
    }
    Ok(Step::Ready(group, 0))
});
Ok(Plan::unopened(rows, dtype.clone(), refine))
```

Decode each delete file into a `Cell<RowSet>` of 0-based physical row positions local to its file or fragment, then wrap it with [`ColumnPlan::checked_flags`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs). `checked_flags` verifies on decode that every position is below `rows` and matches the manifest's delete count if declared; it also attaches a resident boolean zone table so ScanDAL skips reading the delete file when zero rows or all rows are deleted.

Attach the mask with `Plan::deletes`, or `Plan::deletes_over_exact` over an unopened `Plan::file` whose exact row count comes from the manifest (as Delta and Iceberg do). Deletes mask rows without renumbering, keeping underlying file statistics valid. When a fragment spans multiple files and any reader has `!reader.dense()`, fold each non-dense file through `Plan::with_file_deletes` so a file-local tombstone hides that row across sibling files even when the tombstone's file is unprojected. Leaving out `checked_flags` lets out-of-range offsets or stale counts corrupt results silently; leaving out `with_file_deletes` leaks tombstoned rows from sibling files.

## Map the table's schema onto each file's

Build one [`SchemaEvolution`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs) from `TargetField` definitions and apply it when each footer opens, as Delta does:

```rust
if stored != name {
    target.physical_name = Some(stored.into());
}
if self.mode == "id" {
    let id = meta["delta.columnMapping.id"]
        .as_u64()
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(|| vortex_err!("invalid Delta field ID for {name}"))?;
    vortex_ensure!(self.ids.insert(id), "duplicate Delta field id {id}");
    target.field_id = Some(id);
}
```

```rust
pub fn bind(&self, file: &Arc<Plan>, metrics: &Metrics) -> VortexResult<Arc<Plan>> {
    self.table.bind_file(file, Names::Exact, &metrics.constants)
}
```

Before calling `bind_file` (or `bind_with`, which Iceberg uses for name-mapping fallback), verify `file.rows() == rows` whenever the manifest supplied a row count. `SchemaEvolution` matches fields by ID first and name second, inserts constant plans for missing and partition columns, promotes widened types, and remaps attached zones and sort orders ([plans](../internals/plans.md)).

Formats like Lance, where one fragment spreads columns across several files by storage index, bind fields lazily in `Children::new` via `file.physical_column(column, &ty)` (and `Plan::physical_field` for nested fields) and call `plan.holding(&footer)` on the fragment group so every column shares one footer scope. Omit schema mapping, and older files fail after renames, widenings, or added columns; omit the footer row-count check, and a stale manifest causes out-of-bounds reads or wrong aggregates.

## Pin revisions

```rust
let mut objects = vec![];
let mut pin = |path: &str| -> VortexResult<Span> {
    let (number, len) = object(path)?;
    vortex_ensure!(len > 0, "missing length for {path}");
    objects.push((number, immutable(format!("{root}/{path}").into_bytes())));
    Ok(Span::first(number, len, file_count, link))
};
```

```rust
fn immutable(name: Vec<u8>) -> Object {
    Object {
        name,
        revision: b"lance-table-immutable".to_vec(),
    }
}
```

Every `Span` names a file by `u32` object number. Attach those numbers to [`Object`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs) values on the root directory with `plan.with_objects(objects)?`, numbered consecutively from `0`. Validate every manifest path with [`TableLocation`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/location.rs) (`TableLocation::relative` or `TableLocation::resolve`) first so traversal (`..`), NUL bytes, and cross-authority URIs fail before storage is touched.

A nonempty `revision` declares that `(name, revision)` permanently identifies the same bytes across scans, enabling cross-scan caching in the value store and stable saved row positions ([memory and caching](../internals/memory.md)). Write-once data and delete files can share a constant marker such as `b"lance-table-immutable"`; leave `revision` empty (`vec![]`) for any mutable file. Gaps in object numbers fail `Plan::table_paths` at bind time, and a fixed revision on an overwritten file serves stale cached metadata to later scans.

## Report counts to the planner

```rust
pub trait Table: Send + Sync {
    fn dtype(&self) -> &DType;
    /// Only facts known before the filter and any scan-time lookups.
    fn count(&self) -> Option<Cardinality>;
    /// Ready for no filter means the complete plan is available at bind.
    /// Hosts leave any other request untouched until predicates are bound.
    fn plan(&self, filter: Option<&BoundExpression>) -> VortexResult<Lookup<Arc<Plan>>>;
}
```

If `open` already resolved every file (as Lance and Delta do), return [`ReadyTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) with `count: plan.cardinality(session)`. `Plan::cardinality` sums the attached `Count` entries into `Cardinality::Exact(n)` when all counts are exact with no unresolved deletes, `Cardinality::Estimate(upper)` when delete bounds narrow the range, or `None` when unknown ([planner estimates](../internals/estimates.md)).

When a snapshot can contain thousands of manifests, stop `open` at the table metadata file and defer manifest reading until predicates are bound, as Iceberg does:

```rust
impl Table for Snapshot {
    fn dtype(&self) -> &DType {
        &self.metadata.dtype
    }
    fn count(&self) -> Option<Cardinality> {
        if self.metadata.list.is_none() {
            Some(Cardinality::Exact(0))
        } else {
            self.metadata.estimated_rows().map(Cardinality::Estimate)
        }
    }
    fn plan(&self, filter: Option<&BoundExpression>) -> VortexResult<Lookup<Arc<Plan>>> {
        let Some(path) = self.metadata.list.clone() else {
            return Ok(Lookup::Ready(Arc::new(Plan::concat(
                self.dtype().clone(),
                vec![],
            )?)));
        };
        // ...
        Ok(Lookup::whole_with_link(
            path,
            move |size, link| {
                metadata.manifests_with_link(size, filter.as_ref(), &session, link, formats)
            },
            |listing| {
                Ok(Lookup::read_immutable(
                    listing.paths.clone(),
                    listing.directory.clone(),
                    |plan| Ok(Lookup::Ready(Arc::unwrap_or_clone(plan))),
                ))
            },
        ))
    }
}
```

Hosts probe `table.plan(None)` at bind time: `Lookup::Ready` binds immediately, whereas a pending `Lookup` waits until the host binds predicates and calls `table.plan(Some(filter))`. Reporting `Cardinality::Exact` from an unverified summary such as Iceberg's `total-records - total-position-deletes` (where deletes can repeat or target removed files) gives hosts a false upper bound and can yield wrong plans or aggregates.

## Register it

```rust
pub fn defaults() -> Formats {
    static DEFAULTS: LazyLock<Formats> = LazyLock::new(|| {
        Formats::new()
            .file(scandal_arrow::Arrow)
            .file(scandal_lance_file::Lance)
            .file(scandal_parquet::Parquet)
            .file(scandal_vortex::Vortex)
            .table(scandal_delta::Delta)
            .table(scandal_iceberg::Iceberg)
            .table(scandal_lance_table::Lance)
            .file(scandal_duckdb_format::DuckDb)
    });
    DEFAULTS.clone()
}
```

Register your format with `Formats::table` and pass `Formats` to the host adapter ([embed it in an engine](engine.md)). `Formats::validate` enforces unique, non-empty ASCII case-insensitive names and unique option names. `Formats::functions` exposes `scandal_<name>` in DataFusion and DuckDB; when a table format and a file format share a name, the table format keeps `scandal_<name>` and the file format becomes `scandal_<name>_file`. DuckDB reserves `position` and `revision` as table options and rejects formats that declare them.

## Optional parts and responsibilities

Add these only when your format uses them:

- Time travel and ref selection via `TableFormat::options` (`OptionSpec` and `Argument::String`, `Integer`, or `Unsigned`), validated by the host before `open`.
- Manifest-level pruning inside `Table::plan(filter)` using `Conditions::compile` against partition summaries ([`scandal-iceberg/src/open.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/open.rs)).
- Partition values and transforms, supplied to `SchemaEvolution::bind_file` or `SchemaEvolution::set_missing_default` and mirrored into `Plan::with_field_zones`.
- Cross-file position delete indexes using `ColumnPlan::selected_flags` (so a delete file decodes only pages overlapping surviving rows) and `Plan::holding` on the directory ([`scandal-iceberg/src/deletes.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/deletes.rs)).
- Multi-file fragments and file-local tombstones via `Plan::physical_column`, `Plan::physical_field`, and `Plan::with_file_deletes`.
- Cross-scan metadata caching via `Cell::keyed_range` or `Cell::keyed` and `Lookup::read_immutable`.

Every table format answers for these invariants, which ScanDAL does not double-check:

- Keep I/O, clock reads, and thread spawns out of the crate; express all reads through `Lookup` and `Cell`.
- Depend only on `scandal`, never on concrete file-format crates or host adapters.
- Validate manifest paths through `TableLocation` and number objects `0..n` without gaps in `Plan::with_objects`.
- Verify opened footer row counts and deletion counts against manifest claims.
- Answer for manifest statistics. ScanDAL trusts every `ZoneTable` you attach without checking file data, so wrong bounds or null counts produce wrong query results. Fail closed on ambiguous metrics: Iceberg skips bounds on spatial `geometry` and `geography` columns and drops null and NaN counts whose sum exceeds `row_count`; Delta widens parsed JSON double bounds to enclose original `f32` values after type widening.
- Verify the implementation with snapshot tests and the randomized scan generators in [testing](testing.md).
