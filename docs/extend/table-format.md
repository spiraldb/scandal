# Add a table format

Implement `TableFormat` to add a table format to ScanDAL. The trait requires two methods: `name` and `open`. Its `open` method names the metadata files to read and builds a [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table.") over the table's data files.

You write no file decoders, I/O, threads, or pruning. Registered file formats read the data files. The [host](../reference/glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") executes every listing and byte read. ScanDAL decides which files and bytes each query needs.

The tutorial crate lives in [`examples/table-format`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format). It pairs a small format called `mini` with a local host and test fixtures. Its four binaries (`files`, `bounds`, `deletes`, `evolution`) run `mini` on manifests with more metadata at each step. Run the first from a clone of the repository:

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

`reported count` is `Some(Exact(6))` from the manifest alone, before any Parquet file opens. The filter matches three rows in `part-1.parquet`, yet ScanDAL reads both Parquet files because the manifest gives it no bounds on `day`.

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

[`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/lib.rs#L20-L68) defines the `Manifest` structs and the `schema` helper that turns `columns` into a Vortex `DType`. `DType` is Vortex's logical data type, and a table's type is a non-nullable struct. Column order in `manifest.json` defines the zero-based field ordinals. A trailing `?` marks a column nullable.

## How the host opens a table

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

The host runs `Mini.open` through `Lookup::run` to get a `Table`, an open snapshot. It binds any filter against `table.dtype()` and runs `table.plan` to get a `Plan`.

`Mini` returns a `ReadyTable`, whose `plan` method ignores the planning filter because its plan is already complete. The host still passes `bound` into `Query`, so ScanDAL evaluates the filter against the plan during the scan.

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

`Options` is a `BTreeMap<String, String>`. Direct callers can bypass adapter validation, so `Mini` rejects any entries itself.

`Lookup` describes what storage question to ask next instead of running an `async fn`. Keeping I/O out of the format lets the host run reads with its own runtime, credentials, and caches. `Lookup::whole` asks for a small file before its length is known, which permits a single GET on object storage.

`Lookup::whole` takes two closures. The first receives the file size and returns a [cell](../reference/glossary.md#cell "A part of a plan that may still have to be read. Until then it holds the bytes it needs and the function that turns them into a value.") describing how to parse the bytes. Inside `Lookup::whole`, object `0` in `Span` refers to the requested file. `Step::Ready(manifest, bytes.len())` finishes the cell and estimates retained memory from the JSON length. The second closure receives `Arc<Manifest>` and returns the next `Lookup` step.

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

`Mini` requires relative paths in its manifest. `TableLocation::relative` checks that rule before `TableLocation::resolve` joins each path to `root`.

`Lookup::sizes` requests every file length in one host call and returns `Option<u64>` entries in request order. The host decides how to perform that I/O. In this tutorial, `LocalHost` stats every path, including `part-0.parquet`, and logs only byte reads. Once sizes arrive, `bind` builds the plan and wraps it and `plan.cardinality(&session)` in `ReadyTable`.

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

The elided lines set up optional per-file deletes. Without delete metadata, `deletes` is `None`. `Mini` fails if any entry in `sizes` is `None`.

Number every file contiguously from `0` in `objects` so spans can address them by `u32`. Leave `Object::revision` empty to isolate a cached handle to this scan. Set a non-empty `revision` only when `(name, revision)` permanently names immutable bytes across scans.

Next, decide what to fetch when a file opens. `formats.of` picks a registered `FileFormat` by extension and skips readers that require options, so `mini` needs no dependency on `scandal-parquet`. `Span::first` picks a trailer suffix or the whole file from `file_count` and `link`.

`Count::new(entry.rows)` records the file's known physical length and starts with live-row bounds equal to it. Calling `.file(reader.as_ref())` keeps those bounds exact because Parquet reports `dense()` as true. A sparse file format drops the lower bound to zero.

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

`Plan::lazy` joins files using exclusive cumulative `ends`. With `[3, 6]`, the table assigns `0..3` to `part-0.parquet` and `3..6` to `part-1.parquet`. Each file keeps its own zero-based positions `0..3`, so `"eva"` in `part-1.parquet` is file position `1` and table position `4`.

`Plan::file` wraps an unopened file with its exact row count, promised table `DType`, and footer cell. The closure runs only when a scan visits that child, so files ruled out by filters, `LIMIT`, or metadata counts never open. `bind_footer` checks the file's row count against the manifest and aligns its schema through `SchemaEvolution`.

`with_counts` lets `plan.cardinality(&session)` answer before any child is built. `with_objects` lets the host map object numbers back to paths through `plan.table_paths()`.

## Skip files with manifest bounds

Attach table-level [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") when your manifest stores per-file bounds or partition values and queries filter on them. ScanDAL can then skip files without opening their footers. The `bounds` fixture adds `min_day` and `max_day` to each file entry in `manifest.json`.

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

The elided lines return `plan` unchanged if no bounds are present, or look up `"day"`'s `ordinal` and `day_type` in `dtype`.

`bounds` builds one `Zone` per file in manifest order. `InclusiveUpper` promises that every non-null, non-NaN value in the file is at most that bound. If a format truncates upper bounds, widen them upward or omit them. `ZoneTable::from_zones` aligns those zones to the same `ends` array that `Plan::lazy` uses.

`Cell::zones` defers building the `ZoneTable` until the scan needs `day` bounds. `Plan::with_field_zones` binds those zones to `[FieldOrdinal(ordinal)]`.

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

In `manifest.json`, `part-0.parquet` has `max_day: 20260313`, which is below `20260314`. ScanDAL rules out `part-0.parquet` at the table root, so its 1029-byte read disappears. `LocalHost` still stats `part-0.parquet` during `Lookup::sizes`, but its footer never opens.

## Exclude deleted rows

Attach delete masks when your format removes rows with position delete files or deletion vectors instead of rewriting data files. ScanDAL excludes deleted rows without renumbering, so file statistics remain valid ([Plans](../internals/plans.md)).

The `deletes` fixture adds `"deletes": { "path": "part-1.del", "count": 1 }` to `part-1.parquet`'s entry in `manifest.json`, never inside the Parquet file. It writes `part-1.del` containing `1`, which is `"eva"`'s file-local position in `part-1.parquet`.

In [`table.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/table.rs):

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

In [`table.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/table.rs):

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

`bind` appends delete paths after data files so `Lookup::sizes` and `with_objects` cover both. `build_plan` starts `next_delete` at `file_count` so each delete file receives its matching object number.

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

`delete_positions` reads the delete file into a `RowSet` with `RowSet::from_indices`. `RowSet` is ScanDAL's compact set of zero-based `u64` positions. A delete mask is a non-nullable boolean `ColumnPlan` where `true` marks a deleted row and `false` marks a live row. `Plan::deletes_over_exact` attaches that mask to an unopened `Plan::file` with a known physical row count.

Because `ends` still advances by `entry.rows`, row addresses never shift. Deleting `"eva"` at file position `1` removes table position `4` and leaves `"fay"` at file position `2` and table position `5`.

`count.deleting(self.count, self.count)` narrows the live-row bounds on `Count` before any file opens. Because Parquet is dense and `part-1.parquet` has one delete mask, six minus one remains exact `5`. A sparse file or overlapping masks can leave only a live-row range.

Passing `Some(self.count)` to `ColumnPlan::checked_flags` attaches a resident `ZoneTable` built from the manifest count. A zero count lets ScanDAL skip the delete file. A count equal to `file.rows()` lets it skip both the delete file and the data file. ScanDAL checks the parsed `RowSet` length and bounds only if the mask loads, so the manifest count must be trustworthy. Count distinct positions because `RowSet::from_indices` deduplicates them.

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

`reported count` drops to `Some(Exact(5))` and `"eva"` is excluded. `part-0.parquet` stays unopened.

## Bind a column added later

Use `SchemaEvolution` when newer files carry columns that older files in the same table lack. `Mini` already wraps every footer with `bind_footer`. In the `evolution` fixture, `manifest.json` adds a nullable `note` column (`utf8?`), while only `part-1.parquet` writes it.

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

Binding runs inside the footer cell because `Plan::file` promises the table's `DType` up front. ScanDAL rejects an opened file plan whose schema disagrees with that promise.

`table.bind_file` matches columns by exact name with `Names::Exact` and passes `&[]` because `mini` supplies no per-file constants. A missing nullable column like `note` becomes a constant `NULL` subplan. A missing non-nullable column fails unless you configure an initial default.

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

In the full scan, `part-0.parquet` produces `null` for `note`. In the filtered scan, only `"fay"` matches `note = "vip"`. Manifest bounds on `day` reject `part-0.parquet` before it opens. For `note`, ScanDAL learns the column is absent only after reading `part-0.parquet`'s footer and running `bind_footer`.

## What your format promises

ScanDAL trusts what a table format declares and does not recheck manifest statistics against file data. Keep your format crate free of I/O, clocks, threads, and direct file-format dependencies. The tutorial crate depends on `scandal-parquet` only because it bundles the local host and fixtures in one package.

Run two checks on your format ([Test a format or an engine](testing.md)):

- Enable `scandal`'s `audit` feature and call `scandal::audit::audit(&plan, &objects, &session)` with the numbered object bytes to check plan invariants and visible rows.
- Add your standalone format crate to `.github/scripts/format-dependencies.sh` and run it to confirm no file-format crates enter its dependency tree.

See the [table format reference](../reference/table-format-api.md) for the full contract and optional capabilities.

## Register it with an engine

In [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/table-format/src/host.rs):

```rust
let formats = Formats::new().file(scandal_parquet::Parquet).table(Mini);
formats.validate()?;
```

Register your table format with `Formats::table` alongside the file formats its data files use. `Formats::validate` rejects empty or duplicate names within file formats and within table formats, ignoring ASCII case. `Formats::functions` returns lowercase stems such as `mini`, and each engine adapter prepends `scandal_`.

In [DataFusion](../engines/datafusion.md), call `scandal_datafusion::register_table_functions(&ctx, formats)`. This exposes `scandal_mini('<path>')` as a SQL table function and `STORED AS SCANDAL_MINI` for external tables. Calling the SQL table function requires a multi-thread Tokio runtime.

In [DuckDB](../engines/duckdb.md), call `db.register_formats(session, formats)`. This registers `scandal_mini('<path>')`. To wire `Formats` into your own host, see [Embed it in an engine](engine.md).
