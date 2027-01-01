# Add a table format

Implement `TableFormat` to add a table format to ScanDAL. Its `open` method names the metadata files to read and builds a [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table.") over the table's data files.

You write no file decoders, I/O, or threads. Registered file formats read the data files, and the [host](../reference/glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") executes every listing and byte read. `Mini` attaches bounds for each file when it builds the plan. `ReadyTable` returns that plan for any filter. During execution, ScanDAL uses the bounds to skip files. A deferred table can also use the filter in `Table::plan` to skip whole manifests ([Return a ready or deferred table](../reference/table-format-api.md#return-a-ready-or-deferred-table)). In every case, the host keeps the bound filter on `Query::filter` so ScanDAL evaluates it against surviving rows.

The tutorial crate lives in [`examples/table-format`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format) and pairs a small format called `mini` with a local host across four binaries (`files`, `bounds`, `deletes`, `evolution`). Run the first from a clone of the repository:

```sh
cargo run -p tutorial-table-format --bin files
```

The command prints a full scan, then this filtered scan:

```text
=== filter day = 20260314 ===
reported count: Some(Exact(6))
read manifest.json: 1 read(s), 252 bytes
read part-0.parquet: 1 read(s), 1029 bytes
read part-1.parquet: 1 read(s), 1029 bytes
  (20260314i64, "dan", 15i64)
  (20260314i64, "eva", 30i64)
  (20260314i64, "fay", 50i64)
```

`reported count` is `Some(Exact(6))` from the manifest alone, before any Parquet file opens. Because the manifest gives no bounds on `day`, ScanDAL reads both Parquet files to find the three matches in `part-1.parquet`.

A `mini` table is a directory holding Parquet files and `manifest.json`:

```json
{
  "columns": [
    { "name": "day", "type": "i64" },
    { "name": "customer", "type": "utf8" },
    { "name": "amount", "type": "i64" }
  ],
  "files": [
    { "path": "part-0.parquet", "rows": 3 },
    { "path": "part-1.parquet", "rows": 3 }
  ]
}
```

[`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/lib.rs#L20-L68) defines `Manifest` and turns `columns` into a non-nullable Vortex `DType::Struct`. Column order defines zero-based field ordinals, and a trailing `?` marks a column nullable.

## How the host opens a table

Instead of running an `async fn`, a table format returns a `Lookup` describing what storage question to ask next so the host drives I/O with its own runtime, credentials, and caches. Opening a table takes up to two lookup chains: `TableFormat::open` resolves snapshot identity and schema into a `Table`, and `Table::plan` resolves the files needed for this query into a `Plan`. Because `Mini` returns a `ReadyTable`, its `plan` returns `Lookup::Ready` immediately with no second wait.

In [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/host.rs):

```rust
let (table, _) = Mini
    .open(
        at,
        &Options::default(),
        &formats,
        &session,
        LinkEstimate::LOCAL_DISK,
    )?
    .run(&host)?;

let bound = filter.map(|f| f.bind(table.dtype())).transpose()?;
let (plan, _) = table.plan(bound.as_ref())?.run(&host)?;
let paths = plan.table_paths()?;
let nfields = plan.dtype().as_struct_fields().nfields();
let query = Query {
    rows: None,
    filter: bound,
    emit: FieldPath::project(
        plan.dtype(),
        (0..nfields).map(|i| FieldOrdinal(i).into()).collect(),
    )?,
    ordered: true,
    wanted: Wanted::All,
};
```

## Read the manifest

In [`table.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/table.rs):

```rust
#[derive(Debug)]
pub struct Mini;

impl TableFormat for Mini {
    fn name(&self) -> &str {
        "mini"
    }

    fn open(
        &self,
        at: &str,
        options: &Options,
        formats: &Formats,
        session: &VortexSession,
        link: LinkEstimate,
    ) -> VortexResult<Lookup<Arc<dyn Table>>> {
        vortex_ensure!(options.is_empty(), "mini takes no options");
        let root = at.trim_end_matches('/').to_owned();
        let (formats, session) = (formats.clone(), session.clone());
        Ok(Lookup::whole(
            format!("{root}/manifest.json"),
            |size| {
                let span = Span {
                    object: 0,
                    offset: 0,
                    len: size.try_into()?,
                };
                Ok(Cell::read(span, |bytes| {
                    let manifest: Manifest = serde_json::from_slice(bytes)
                        .map_err(|e| vortex_err!("bad manifest: {e}"))?;
                    Ok(Step::Ready(manifest, bytes.len()))
                }))
            },
            move |manifest| bind(root, manifest, formats, session, link),
        ))
    }
}
```

Direct callers can bypass adapter option validation, so `Mini` rejects any unexpected `Options` itself. `Lookup::whole` fetches a small file in one `GET` before its length is known and passes the discovered size to the first closure. That closure returns a [cell](../reference/glossary.md#cell "A part of a plan that may still have to be read. Until then it names the bytes it needs and the function that turns them into a value.") addressing object `0`, and `Step::Ready(manifest, bytes.len())` supplies the cache weight. The second closure receives `Arc<Manifest>` and returns the next `Lookup` step.

## Build a lazy plan over files

In [`table.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/table.rs):

```rust
fn resolve_path(root: &str, rel: &str) -> VortexResult<String> {
    vortex_ensure!(TableLocation::relative(rel), "bad path {rel}");
    TableLocation::resolve(root, rel)
}

fn bind(
    root: String,
    manifest: Arc<Manifest>,
    formats: Formats,
    session: VortexSession,
    link: LinkEstimate,
) -> VortexResult<Lookup<Arc<dyn Table>>> {
    // Data files come first so each manifest index is also its object number.
    let paths = manifest
        .files
        .iter()
        .map(|f| &f.path)
        // ...
        .map(|path| resolve_path(&root, path))
        .collect::<VortexResult<Vec<_>>>()?;
    Ok(Lookup::sizes(paths.clone(), move |sizes| {
        let plan = build_plan(&manifest, &paths, &sizes, &formats, &session, link)?;
        let count = plan.cardinality(&session);
        Ok(Lookup::Ready(Arc::new(ReadyTable {
            plan: Arc::new(plan),
            count,
        }) as Arc<dyn Table>))
    }))
}
```

`TableLocation::relative` rejects traversal or URI schemes before `TableLocation::resolve` joins each path to `root`. `Lookup::sizes` requests every file length in one host call, returning `Option<u64>` in request order. Once sizes arrive, `bind` builds the plan and wraps it and `plan.cardinality(&session)` in `ReadyTable`.

In [`table.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/table.rs):

```rust
for (i, path) in paths.iter().enumerate() {
    objects.push((
        u32::try_from(i)?,
        Object {
            name: path.as_bytes().to_vec(),
            revision: Vec::new(),
        },
    ));
}
let size = |i: usize| sizes[i].ok_or_else(|| vortex_err!("missing file {}", paths[i]));
for (i, entry) in manifest.files.iter().enumerate() {
    let path = &paths[i];
    let reader = formats
        .of(Path::new(path))
        .ok_or_else(|| vortex_err!("unregistered format for {path}"))?;
    let tail = Span::first(u32::try_from(i)?, size(i)?, file_count, link);
    let mut count = Count::new(entry.rows).file(reader.as_ref());
    // ...
    counts.push(count);
    // Row addresses stay physical even when the live count drops.
    end = end
        .checked_add(entry.rows)
        .ok_or_else(|| vortex_err!("row count overflow"))?;
    ends.push(end);
    files.push((reader, tail, entry.rows, deletes));
}
```

Number every file contiguously from `0` in `objects` so spans can address them by `u32`, and leave `Object::revision` empty unless `(name, revision)` permanently names immutable bytes ([Cache metadata and hold shared cells](../reference/table-format-api.md#cache-metadata-and-hold-shared-cells)). `formats.of` resolves a registered `FileFormat` by extension with no dependency on `scandal-parquet`, and `Span::first` chooses a trailer suffix or whole-file read from `file_count` and `link`. `Count::new(entry.rows).file(reader.as_ref())` keeps live-row bounds exact for dense formats like Parquet and drops the lower bound to zero for sparse formats.

In [`table.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/table.rs):

```rust
let evolution = Arc::new(SchemaEvolution::new(dtype.clone())?);
let ends: Arc<[u64]> = ends.into();
let child_dtype = dtype.clone();
let open_session = session.clone();
let plan = Plan::lazy(dtype.clone(), Arc::clone(&ends), move |i| {
    let (reader, tail, rows, deletes) = &files[i];
    let input = reader.open(*tail, &open_session);
    let footer = bind_footer(input, *rows, Arc::clone(&evolution));
    let file = Arc::new(Plan::file(
        *rows,
        child_dtype.clone(),
        footer,
        reader.as_ref(),
    ));
    match deletes {
        Some(deletes) => deletes.apply(file, &open_session),
        None => Ok(file),
    }
})?;
let plan = plan.with_counts(counts)?.with_objects(objects)?;
Ok(attach_day_zones(plan, manifest, ends, &dtype, session))
```

`Plan::lazy` assigns compact cumulative `ends` when every file's row count is known, unlike fixed-stride `Directory::lazy` ([Number objects and lay out file slots](../reference/table-format-api.md#number-objects-and-lay-out-file-slots)). Keep the three integer spaces separate: with `ends = [3, 6]`, `part-1.parquet` is object `1`, `"eva"` is its file-local row `1`, and her root table position is `4` (`3 + 1`, [Random access](../internals/positions.md)).

`Plan::file` wraps an unopened file with its exact row count, table `DType`, and footer cell. The closure runs only when a scan visits that child, so files ruled out by filters, `LIMIT`, or metadata counts never open. `with_counts` lets `plan.cardinality(&session)` answer before any child builds, and `with_objects` lets the host map object numbers back to paths through `plan.table_paths()`.

## Skip files with manifest bounds

Attach per-file [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") when your manifest stores bounds or partition values so ScanDAL skips non-matching files before opening footers. The `bounds` fixture adds `min_day` and `max_day` to each file entry in `manifest.json`.

In [`bounds.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/bounds.rs):

```rust
pub(crate) fn attach_day_zones(
    plan: Plan,
    manifest: &Arc<Manifest>,
    ends: Arc<[u64]>,
    dtype: &DType,
    session: &VortexSession,
) -> Plan {
    // ...
    let session = session.clone();
    let zones = Cell::zones(Cell::ready(Arc::clone(manifest)), move |m| {
        let bounds: Vec<Zone> = m
            .files
            .iter()
            .map(|f| Zone {
                min: f.min_day.map(Scalar::from),
                upper: f.max_day.map(|v| InclusiveUpper(Scalar::from(v))),
                ..Zone::default()
            })
            .collect();
        ZoneTable::from_zones(
            day_type.clone(),
            Arc::clone(&ends),
            &bounds,
            &mut ExecutionCtx::new(session.clone()),
        )
    });
    plan.with_field_zones(move |path| (path == [FieldOrdinal(ordinal)]).then(|| zones.clone()))
}
```

Each `Zone` aligns to the same `ends` array as `Plan::lazy`, and `InclusiveUpper` promises that every non-null, non-NaN value in that file is at most the bound. Widen truncated upper bounds upward or omit them. `Cell::zones` defers building the `ZoneTable` until a query filters on `day`.

```sh
cargo run -p tutorial-table-format --bin bounds
```

```text
=== filter day = 20260314 ===
reported count: Some(Exact(6))
read manifest.json: 1 read(s), 336 bytes
read part-1.parquet: 1 read(s), 1029 bytes
  (20260314i64, "dan", 15i64)
  (20260314i64, "eva", 30i64)
  (20260314i64, "fay", 50i64)
```

Because `part-0.parquet` has `max_day: 20260313`, ScanDAL rules it out at the table root and skips its 1,029-byte read. `LocalHost` still stats `part-0.parquet` during `Lookup::sizes`, but its footer never opens.

## Exclude deleted rows

Attach delete masks when a format removes rows through sidecars rather than rewriting data files. ScanDAL excludes deleted rows without renumbering, keeping file statistics aligned ([Plans](../internals/plans.md)).

The `deletes` fixture adds `"deletes": { "path": "part-1.del", "count": 1 }` to `part-1.parquet` in `manifest.json` and writes `1` into `part-1.del`, naming `"eva"`'s file-local row in `part-1.parquet`. `bind` appends delete paths after data files in `table.rs` so `Lookup::sizes` and `with_objects` number them starting at `file_count`:

```rust
// Data files come first so each manifest index is also its object number.
let paths = manifest
    .files
    .iter()
    .map(|f| &f.path)
    .chain(
        manifest
            .files
            .iter()
            .filter_map(|f| f.deletes.as_ref().map(|d| &d.path)),
    )
    .map(|path| resolve_path(&root, path))
    .collect::<VortexResult<Vec<_>>>()?;
```

```rust
let mut next_delete = file_count;
// ...
let deletes = entry
    .deletes
    .as_ref()
    .map(|spec| {
        let object = next_delete;
        next_delete += 1;
        Deletes::new(object, size(object)?, spec.count)
    })
    .transpose()?;
if let Some(deletes) = &deletes {
    count = deletes.live_count(entry.rows, count)?;
}
```

Passing `Some(self.count)` to `ColumnPlan::checked_flags` builds a resident `ZoneTable` from the manifest count, and ScanDAL validates the parsed `RowSet` length and bounds only when the mask actually loads. Count distinct positions because `RowSet::from_indices` deduplicates duplicate entries. If the manifest count is not guaranteed exact, pass `None` to `checked_flags` and bound live rows with `count.deleting(0, rows)` in `live_count`, keeping physical `ends` unchanged.

| Manifest delete count | Files ScanDAL may skip | `RowSet` checked? | Risk of a wrong count |
| --- | --- | --- | --- |
| `0` | Delete file | No | Keeps deleted rows |
| `0 < k < rows` | Neither | Yes, on load | Fails scan on mismatch |
| `rows` | Delete file and data file | No | Drops live rows |

In [`deletes.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/deletes.rs):

```rust
pub fn live_count(&self, rows: u64, count: Count) -> VortexResult<Count> {
    vortex_ensure!(self.count <= rows, "delete count exceeds rows");
    Ok(count.deleting(self.count, self.count))
}

pub fn apply(&self, file: Arc<Plan>, session: &VortexSession) -> VortexResult<Arc<Plan>> {
    let flags = ColumnPlan::checked_flags(
        file.rows(),
        delete_positions(self.span),
        Some(self.count),
        session,
    )?;
    Ok(Arc::new(Plan::deletes_over_exact(file, Arc::new(flags))?))
}
```

A delete mask is a non-nullable boolean `ColumnPlan` where `true` marks a deleted row. `Plan::deletes_over_exact` attaches it to an unopened `Plan::file` with a known physical row count. Because `ends` still advances by `entry.rows`, deleting `"eva"` at file row `1` removes table position `4` and leaves `"fay"` at table position `5`. `count.deleting(self.count, self.count)` narrows `part-1.parquet` to 2 live rows and the table total to exact `5` before any file opens.

```sh
cargo run -p tutorial-table-format --bin deletes
```

```text
=== filter day = 20260314 ===
reported count: Some(Exact(5))
read manifest.json: 1 read(s), 419 bytes
read part-1.del: 1 read(s), 2 bytes
read part-1.parquet: 1 read(s), 1029 bytes
  (20260314i64, "dan", 15i64)
  (20260314i64, "fay", 50i64)
```

## Bind a column added later

Use `SchemaEvolution` when newer files carry columns absent from older files. In the `evolution` fixture, `manifest.json` adds a nullable `note` column (`utf8?`) that only `part-1.parquet` writes.

In [`evolution.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/evolution.rs):

```rust
pub(crate) fn bind_footer(
    input: Cell<Arc<Plan>>,
    expected: u64,
    table: Arc<SchemaEvolution>,
) -> Cell<Arc<Plan>> {
    Cell::read(input, move |file| {
        vortex_ensure!(file.rows() == expected, "row count mismatch");
        // Binding here preserves lazy opening and lets predicates see missing fields as null.
        let bound = table.bind_file(&file, Names::Exact, &[])?;
        Ok(Step::Ready(bound, 0))
    })
}
```

Binding runs inside the footer cell because `Plan::file` promises the table `DType` up front. `table.bind_file` matches columns by exact name with `Names::Exact` and turns a missing nullable column like `note` into a constant `NULL` subplan. A missing required column fails binding unless you configure an initial default.

```sh
cargo run -p tutorial-table-format --bin evolution
```

```text
=== full scan ===
reported count: Some(Exact(5))
read manifest.json: 1 read(s), 460 bytes
read part-0.parquet: 1 read(s), 1029 bytes
read part-1.del: 1 read(s), 2 bytes
read part-1.parquet: 1 read(s), 1319 bytes
  (20260313i64, "ada", 10i64, null)
  (20260313i64, "ben", 25i64, null)
  (20260313i64, "cid", 40i64, null)
  (20260314i64, "dan", 15i64, "rush")
  (20260314i64, "fay", 50i64, "vip")

=== filter note = "vip" ===
  (20260314i64, "fay", 50i64, "vip")
```

In the full scan, `part-0.parquet` produces `null` for `note`. Unlike the `day` filter in `bounds`, this filtered scan tests only `note = "vip"`, so manifest bounds on `day` do not reject `part-0.parquet`. ScanDAL opens `part-0.parquet`'s footer and runs `bind_footer` to learn that `note` is absent and synthesize `NULL`.

## What your format promises

ScanDAL trusts manifest statistics and delete counts without rechecking them against file data. Keep your format crate free of I/O, clocks, threads, and direct file-format dependencies. The tutorial crate depends on `scandal-parquet` only because it bundles the local host and fixtures in one package.

Check your format against an independent visible-row and position oracle as shown for `Mini` in [Check table positions and trusted delete counts](testing.md#check-table-positions-and-trusted-delete-counts), and call `scandal::audit::audit(&plan, &objects, &session)` with the `audit` feature enabled. Add your crate to `.github/scripts/format-dependencies.sh` to confirm no file-format crate enters its dependency tree. See [Table format reference](../reference/table-format-api.md) for the full contract.

## Register it with an engine

In [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/host.rs):

```rust
let formats = Formats::new().file(scandal_parquet::Parquet).table(Mini);
formats.validate()?;
```

Register your table format alongside the file formats its data files use. `Formats::validate` rejects empty or duplicate names within file formats and within table formats, ignoring ASCII case. `Formats::functions` returns lowercase stems such as `mini`.

- In [DataFusion](../engines/datafusion.md), `scandal_datafusion::register_table_functions(&ctx, formats)` registers `scandal_mini('<path>')` and `STORED AS SCANDAL_MINI`. Calling the SQL table function requires a multi-thread Tokio runtime.
- In [DuckDB](../engines/duckdb.md), `db.register_formats(session, formats)` registers `scandal_mini('<path>')`.
- Polars Rust accepts a configured `Formats` registry, while the Python package ships fixed `scan_*` entry points and adds no `scandal_mini` for a new Rust format.

To wire `Formats` into your own host, see [Embed it in an engine](engine.md).
