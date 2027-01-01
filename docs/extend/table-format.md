# Add a table format

A table format turns a table location into a [plan](../internals/plans.md), the tree ScanDAL uses to describe rows, columns, and byte ranges, without I/O or file-format dependencies. You describe metadata reads and data files; the host (the query engine or program running ScanDAL) performs every listing and read, while ScanDAL handles pruning, scheduling, and decoding.

Build a small table format called `mini` backed by `manifest.json` over two Parquet files of an `orders` table. Keep `mini.rs` depending only on `scandal`, `serde`, `serde_json`, and the Vortex types ScanDAL uses (`DType`, `Scalar`, `VortexResult`, `VortexSession`). Your host binary (`main.rs`) supplies the Parquet reader through [`Formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs), the registry shared by a host and its table formats.

## Step 1: Read two Parquet files as one table

You want ScanDAL to read `manifest.json`, fetch each file's byte length, and return one table plan without opening Parquet footers up front. Opening every footer early fetches metadata even for files the filter rules out.

Create `data/` with two three-row Parquet files (`part-0.parquet` for `20260313`, `part-1.parquet` for `20260314`, non-nullable `day: i64`, `customer: utf8`, `amount: i64`) and `manifest.json`:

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

Implement [`TableFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) on `Mini` so `open` asks the host to read and parse `manifest.json`:

```rust
#[derive(Debug)]
pub struct Mini;

impl TableFormat for Mini {
    fn name(&self) -> &str { "mini" }

    fn open(
        &self, at: &str, options: &Options, formats: &Formats,
        session: &VortexSession, link: LinkEstimate,
    ) -> VortexResult<Lookup<Arc<dyn Table>>> {
        vortex_ensure!(options.is_empty(), "mini takes no options");
        let root = at.trim_end_matches('/').to_owned();
        let (formats, session) = (formats.clone(), session.clone());
        Ok(Lookup::whole(
            format!("{root}/manifest.json"),
            |size| {
                let span = Span { object: 0, offset: 0, len: size.try_into()? };
                Ok(Cell::read(span, |bytes| {
                    let m: Manifest = serde_json::from_slice(bytes)
                        .map_err(|e| vortex_err!("bad manifest: {e}"))?;
                    Ok(Step::Ready(m, bytes.len()))
                }))
            },
            move |manifest| bind(root, manifest, formats, session, link),
        ))
    }
}
```

`TableFormat::open` returns a [`Lookup`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/lookup.rs), a chain of storage questions (`list`, `sizes`, `whole`, `read`) the host answers, ending in an open [`Table`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) snapshot exposing its schema, count, and plan. [`Options`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/options.rs) carries table options, `VortexSession` holds shared state and the host's buffer allocator, and [`LinkEstimate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan.rs) estimates the storage's latency and throughput. `Lookup::whole` reads one file and passes its length to a closure returning a [`Cell`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs): a pure recipe pairing byte ranges with a synchronous parser. [`Span`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs) names an object number (`0` in `Lookup::whole`), offset, and 32-bit length; [`Step::Ready`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs) returns the parsed value and its added memory use in bytes. Calling `std::fs::read` inside `open` instead bypasses host credentials, async I/O, and the shared cache.

Next, `bind` validates every relative path with [`TableLocation`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/location.rs), fetches all file lengths in one `Lookup::sizes` call, and returns a [`ReadyTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs):

```rust
fn bind(
    root: String, manifest: Arc<Manifest>, formats: Formats,
    session: VortexSession, link: LinkEstimate,
) -> VortexResult<Lookup<Arc<dyn Table>>> {
    let paths: Vec<String> = manifest.files.iter().map(|f| {
        vortex_ensure!(TableLocation::relative(&f.path), "bad path {}", f.path);
        TableLocation::resolve(&root, &f.path)
    }).collect::<VortexResult<_>>()?;
    Ok(Lookup::sizes(paths.clone(), move |sizes| {
        let plan = build_plan(&manifest, &paths, &sizes, &formats, &session, link)?;
        let count = plan.cardinality(&session);
        Ok(Lookup::Ready(Arc::new(ReadyTable { plan: Arc::new(plan), count }) as Arc<dyn Table>))
    }))
}
```

`ReadyTable` implements `Table` when the plan is ready after `open`; `plan.cardinality(&session)` reports `Exact(n)`, `Estimate(upper)`, or `None`. `TableLocation::relative` rejects leading slashes, `..` segments, backslashes, `file:` prefixes and `://` before `TableLocation::resolve` joins paths to `root`.

Inside `build_plan`, build the struct `DType` from `manifest.columns`, then map each file to a [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs), [`Object`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs), [`Count`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/count.rs), and initial tail byte range:

```rust
let n = manifest.files.len();
for (i, ((entry, path), size)) in manifest.files.iter().zip(paths).zip(sizes).enumerate() {
    let len = size.ok_or_else(|| vortex_err!("missing file {path}"))?;
    let reader = formats.of(FilePath::new(path))
        .ok_or_else(|| vortex_err!("unregistered format for {path}"))?;
    let number = u32::try_from(i)?;
    objects.push((number, Object { name: path.as_bytes().to_vec(), revision: Vec::new() }));
    counts.push(Count::new(entry.rows).file(reader.as_ref()));
    end = end.checked_add(entry.rows).ok_or_else(|| vortex_err!("row count overflow"))?;
    ends.push(end);
    files.push((reader, Span::first(number, len, n, link), entry.rows));
}
```

`formats.of` picks a reader by extension (use `formats.named("parquet")` if the manifest names it); both lookups skip readers that require options. `mini.rs` never imports `scandal-parquet`. `Object` maps a `u32` number to a path and optional cache `revision`; leave `revision` empty unless `(name, revision)` permanently names immutable bytes, or overwrites serve stale cache entries. `Count::new(rows).file(reader.as_ref())` keeps the lower bound exact when `reader.dense()` is `true` (no hidden internal rows, as Parquet guarantees), and drops it to zero otherwise. `Span::first` uses the file count and the storage estimates to choose between a suffix of up to `65,535` bytes and the whole file.

Finish `build_plan` with the lazy [`Plan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs):

```rust
let (child_dtype, open_session) = (dtype.clone(), session.clone());
let plan = Plan::lazy(dtype, ends.into(), move |i| {
    let (reader, tail, rows, ..) = &files[i];
    let expected = *rows;
    let footer = Cell::read(reader.open(*tail, &open_session), move |file| {
        vortex_ensure!(file.rows() == expected, "row count mismatch");
        Ok(Step::Ready(Arc::clone(file.as_ref()), 0))
    });
    Ok(Arc::new(Plan::file(expected, child_dtype.clone(), footer, reader.as_ref())))
})?;
plan.with_counts(counts)?.with_objects(objects)
```

`Plan::lazy` joins files by exclusive cumulative row ends (`[3, 6]`) without building children until visited. `Plan::file` wraps each unopened file with its exact row count, schema, and a footer cell checking `file.rows() == expected` (`Cell::read` passes `Arc<Arc<Plan>>`, so `file.as_ref()` unwraps one layer). Omitting `with_objects` leaves `plan.table_paths()` empty; omitting `with_counts` drops `plan.cardinality` to `None`; omitting the row-count check lets a stale manifest misaddress rows.

In `main.rs`, register `Formats::new().file(scandal_parquet::Parquet).table(Mini)`, resolve `Mini.open(...)` with `Lookup::run` on a local [`lookup::Host`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/lookup.rs), and run [`Scan::open`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) ([Embed ScanDAL in an engine](engine.md)), logging each read:

```text
=== full scan ===
reported count: Some(Exact(6))
read manifest.json: 1 read(s), 252 bytes
read part-0.parquet: 1 read(s), 1029 bytes
read part-1.parquet: 1 read(s), 1029 bytes
  (20260313i64, "ada", 10i64)
  (20260313i64, "ben", 25i64)
  (20260313i64, "cid", 40i64)
  (20260314i64, "dan", 15i64)
  (20260314i64, "eva", 30i64)
  (20260314i64, "fay", 50i64)

=== filter day = 20260314 ===
reported count: Some(Exact(6))
read manifest.json: 1 read(s), 252 bytes
read part-0.parquet: 1 read(s), 1029 bytes
read part-1.parquet: 1 read(s), 1029 bytes
  (20260314i64, "dan", 15i64)
  (20260314i64, "eva", 30i64)
  (20260314i64, "fay", 50i64)
```

`reported count` is `Exact(6)` before opening Parquet, yet the filtered scan still reads `part-0.parquet` because the manifest carries no bounds on `day`.

## Step 2: Skip files with manifest bounds

You want ScanDAL to rule out `part-0.parquet` for `day = 20260314` without opening its footer. Per-file bounds give ScanDAL facts to judge against each condition (a part of the filter joined by `AND`) at the table root, producing [evidence](../internals/evidence.md) (`in`, `out`, or `maybe` per file).

Add `min_day` and `max_day` to `manifest.json` (and `Option<i64>` fields to `FileEntry`):

```json
  "files": [
    { "path": "part-0.parquet", "rows": 3, "min_day": 20260313, "max_day": 20260313 },
    { "path": "part-1.parquet", "rows": 3, "min_day": 20260314, "max_day": 20260314 }
  ]
```

Convert those bounds into a [`ZoneTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) aligned to `ends` (`[3, 6]`), wrap it in `Cell::zones`, and call `attach_day_zones` at the end of `build_plan`. Keep `ends` as an `Arc<[u64]>` and pass `dtype.clone()` and `Arc::clone(&ends)` to `Plan::lazy` so both remain available.

```rust
fn attach_day_zones(
    plan: Plan, manifest: &Arc<Manifest>, ends: Arc<[u64]>, dtype: &DType, session: &VortexSession,
) -> VortexResult<Plan> {
    let Some(ordinal) = dtype.as_struct_fields().find("day") else { return Ok(plan); };
    let Some(day_type) = dtype.as_struct_fields().field_by_index(ordinal) else { return Ok(plan); };
    let session = session.clone();
    let zones = Cell::zones(Cell::ready(Arc::clone(manifest)), move |m| {
        let bounds: Vec<Zone> = m.files.iter().map(|f| Zone {
            min: f.min_day.map(Scalar::from),
            upper: f.max_day.map(|v| InclusiveUpper(Scalar::from(v))),
            ..Zone::default()
        }).collect();
        ZoneTable::from_zones(day_type.clone(), Arc::clone(&ends), &bounds,
            &mut ExecutionCtx::new(session.clone()))
    });
    Ok(plan.with_field_zones(move |path| (path == [FieldOrdinal(ordinal)]).then(|| zones.clone())))
}
```

Each [`Zone`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) holds one file's facts (`min` and `InclusiveUpper`, an inclusive upper bound that rounds up or is omitted if truncated; null/NaN counts, exactness flags, and exact sum are optional). `Cell::ready` wraps the parsed manifest without reads, `Cell::zones` builds the `ZoneTable` only when a query references `day`, `ExecutionCtx` runs scalar conversions from `session`, and `with_field_zones` binds it by relative [`FieldOrdinal`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) path. Without it, ScanDAL opens every footer as in Step 1. Wrong bounds give wrong results because ScanDAL trusts them without checking file data.

Run `cargo run`. On `day = 20260314`, `part-0.parquet` is never opened:

```text
=== filter day = 20260314 ===
reported count: Some(Exact(6))
read manifest.json: 1 read(s), 336 bytes
read part-1.parquet: 1 read(s), 1029 bytes
  (20260314i64, "dan", 15i64)
  (20260314i64, "eva", 30i64)
  (20260314i64, "fay", 50i64)
```

## Step 3: Apply a deletes file

Tables delete rows with a sidecar list of positions instead of rewriting data files. You want ScanDAL to hide deleted rows without shifting physical row numbers (keeping file statistics valid) and subtract the delete count from `table.count()` before opening files.

Write `part-1.del` containing `1` followed by a newline (the 0-based position of `"eva"`) and add it to `manifest.json`:

```json
    {
      "path": "part-1.parquet",
      "rows": 3,
      "min_day": 20260314,
      "max_day": 20260314,
      "deletes": { "path": "part-1.del", "count": 1 }
    }
```

In `bind`, validate each delete path and append it to `paths` so one `Lookup::sizes` call fetches all lengths. Use each path's index as its object number in `with_objects`. Parse a delete file into a [`RowSet`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/row_set/mod.rs), ScanDAL's compact set of 0-based row positions:

```rust
fn delete_positions(span: Span) -> Cell<RowSet> {
    Cell::read(span, |bytes| {
        let text = std::str::from_utf8(bytes)
            .map_err(|e| vortex_err!("bad delete file: {e}"))?;
        let rows = text.lines().filter(|l| !l.trim().is_empty())
            .map(|l| l.trim().parse::<u64>().map_err(|e| vortex_err!("bad row: {e}")))
            .collect::<VortexResult<Vec<_>>>()?;
        let set = RowSet::from_indices(rows)?;
        let weight = set.memory_bytes();
        Ok(Step::Ready(set, weight))
    })
}
```

Update the count with `count = count.deleting(del_count, del_count)` (checking `del_count <= entry.rows`), and store the optional `(Span, count)` for each delete file alongside the data file in `files`. Inside `Plan::lazy`, wrap `Plan::file` with [`ColumnPlan::checked_flags`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs) and `Plan::deletes_over_exact`:

```rust
let deletes = &files[i].3;
let file = Arc::new(Plan::file(expected, child_dtype.clone(), footer, reader.as_ref()));
match deletes {
    Some((span, del_count)) => {
        let flags = ColumnPlan::checked_flags(
            expected, delete_positions(*span), Some(*del_count), &open_session,
        )?;
        Ok(Arc::new(Plan::deletes_over_exact(file, Arc::new(flags))?))
    }
    None => Ok(file),
}
```

ScanDAL separates row trees (`Plan`) from column trees (`ColumnPlan`) and models deletes as a boolean `ColumnPlan` (`true` = deleted). `ColumnPlan::checked_flags` checks positions and counts when the set loads. It attaches a resident boolean `ZoneTable` so ScanDAL skips the delete file when `del_count == 0` and the data file when `del_count == expected`. `Plan::deletes_over_exact` wraps an unopened `Plan::file` with a known row count (plain `Plan::deletes` rejects unopened nodes). Omitting `part-1.del` from `with_objects` fails with an unknown object error; omitting `count.deleting` leaves `reported count` at `Exact(6)`. For overlapping delete files on one data file, apply `count = count.deleting(del_count, del_count)` for each known count. The bounds allow for overlap.

Run `cargo run`. `reported count` drops to `Exact(5)`, `"eva"` is gone, and `part-0.parquet` stays unopened:

```text
=== filter day = 20260314 ===
reported count: Some(Exact(5))
read manifest.json: 1 read(s), 419 bytes
read part-1.del: 1 read(s), 2 bytes
read part-1.parquet: 1 read(s), 1029 bytes
  (20260314i64, "dan", 15i64)
  (20260314i64, "fay", 50i64)
```

## Step 4: Handle a column added to newer files

When a table adds a nullable `note` column, `part-1.parquet` stores it (`"rush"`, `"gift"`, `"vip"`) while `part-0.parquet` has only three columns. ScanDAL rewrites each file's plan into the table schema as its footer opens instead of reshaping decoded batches.

Add `{ "name": "note", "type": "utf8?" }` to `manifest.json` and rewrite `part-1.parquet` with `note`. Running `cargo run` without schema binding fails on `part-0.parquet`, because refining an unopened `Plan::file` checks that the opened type matches the promised schema:

```text
Error: refinement at crates/scandal/src/plan.rs:1254:24 has type {day=i64, customer=utf8, amount=i64}, expected {day=i64, customer=utf8, amount=i64, note=utf8?}
```

Build one [`SchemaEvolution`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs) from `dtype` and call `bind_file` in the footer cell:

```rust
let evolution = Arc::new(SchemaEvolution::new(dtype.clone())?);
// inside Plan::lazy:
let table = Arc::clone(&evolution);
let footer = Cell::read(reader.open(*tail, &open_session), move |file| {
    vortex_ensure!(file.rows() == expected, "row count mismatch");
    let bound = table.bind_file(&file, Names::Exact, &[])?;
    Ok(Step::Ready(bound, 0))
});
```

`bind_file` matches columns by [`Names`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/directory.rs) (`Names::Exact` or `Names::AsciiInsensitive`), synthesizes missing nullable columns as constant `NULL`s, applies safe numeric or nullability widenings, and remaps statistics and sort orders. The last argument supplies per-file constants such as partition values. Here `&[]` supplies none. Missing non-nullable columns without defaults fail binding. For non-null defaults, physical aliases, or field IDs, use `SchemaEvolution::from_fields` with [`TargetField`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs).

Run `cargo run` with an unfiltered scan and a scan filtering `note = "vip"`:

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

## How Iceberg, Delta and Lance tables use the same pieces

| Piece | [Iceberg](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/format.rs) | [Delta Lake](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/plan.rs) | [Lance tables](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/lib.rs) |
| --- | --- | --- | --- |
| Discovery | `Lookup::list`/`whole` for metadata JSON; defers manifests to `Table::plan(filter)` | `Lookup::list` on `_delta_log`, optional `_last_checkpoint`, Parquet checkpoints via `formats.named("parquet")` | `Lookup::list` on `_versions`, `Lookup::whole` for manifest, `Lookup::sizes` for missing lengths |
| Layout | `Directory::lazy` (`2^40`-row slots), `Plan::file`, `with_counts` | `Directory::lazy`, `Plan::file` when count is known, `with_counts` | `Plan::lazy` (compact ends or `Directory::STRIDE`), `with_counts` |
| File facts | `ZoneTable` for bounds, null/NaN counts, partition transforms | `ZoneTable` for JSON/struct stats and partition constants | None in manifests; uses file stats |
| Deletes | Shared position files (`ColumnPlan::selected_flags` reads live ranges, `Plan::holding` shares the index) and v3 Puffin vectors (`checked_flags`) | Inline Z85 and Roaring64 vectors via `checked_flags` and `deletes_over_exact` | Roaring bitmaps and Arrow IPC via `formats.named("arrow")`; `Plan::with_file_deletes` propagates file tombstones |
| Schema | `SchemaEvolution::from_fields` (field IDs, `bind_with` fallback, `initial_default`, `set_missing_default`) | `SchemaEvolution::from_fields` (column mapping `none`/`name`/`id`, partition constants) | Multi-file fragments bound by index via `Plan::physical_column`, `Plan::physical_field`, `Plan::holding` |

Four capabilities go beyond `mini`:

Partition values go in two places: pass them as per-file constants to `SchemaEvolution::bind_file` (Delta) or `SchemaEvolution::set_missing_default` (Iceberg, when files omit the column), and mirror them via `Zone::from_constant` in `Plan::with_field_zones` so filters prune files before opening footers.

Equality deletes are absent. ScanDAL's delete node masks physical row positions rather than running key-equality anti-joins, so `scandal-iceberg` refuses snapshots with equality delete files.

Field IDs decouple identity from names. Attach `TargetField::with_field_id` when files store IDs (Parquet exposes them via `Plan::with_field_ids`). Fields with an ID match strictly by ID, so dropping field `1` and reusing its name for field `2` resolves field `2` as missing on older files.

Tables can contain or compose with other plans. Every snapshot is a `Plan`, and `Plan::with_objects` scopes object numbers to its node (a child can shadow an ancestor). Delta reads Parquet checkpoints and Lance reads Arrow delete files through `Formats`, and a host can combine same-schema plans with `Plan::concat` to scan a snapshot alongside resident rows or another table.

## Reference: trait methods, options and invariants

| Topic | API or rule | Details |
| --- | --- | --- |
| Options | `TableFormat::options` | Declares [`OptionSpec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/options.rs) entries (`Argument::String`, `Integer`, `Unsigned`), validated before `open`. The DuckDB adapter reserves `position` and `revision`. |
| Deferred manifests | `Table::plan(filter)` | Hosts probe `table.plan(None)` on open. Return `Lookup::Ready` if done, or a pending `Lookup` to read manifests once a filter is bound, pruning with `Conditions::compile`. |
| Unknown counts | [`Directory::lazy`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) | Allocates `Directory::STRIDE` (`2^40`-row) slots when counts are missing; align `ZoneTable`s to `Directory::row_ends(n)`. `Plan::cardinality` returns `Exact(n)`, `Estimate(upper)`, or `None` ([Planner estimates](../internals/estimates.md)). |
| Registration | `Formats::table`, `Formats::validate` | Names must be nonempty and unique ignoring ASCII case per kind. The DataFusion and DuckDB adapters register `scandal_<name>`; a same-named file format becomes `scandal_<name>_file`. |
| Caching | `Cell::keyed`, `Cell::keyed_range`, `Lookup::read_immutable` | Keys deterministic parses and immutable paths in the shared cache ([Metadata cache](../internals/caching.md)). Set nonempty `Object::revision` only for immutable bytes. |
| Purity | `Lookup`, `Cell`, `Formats` | No I/O, clocks, or threads in the format crate; depend only on `scandal`, never on file-format crates or host adapters. |
| Safety and facts | `TableLocation`, `with_objects`, `ZoneTable` | Validate paths with `TableLocation`, number objects `0..n`, verify footer and delete counts, and fail closed on ambiguous stats (drop counts when null + NaN > `row_count`; widen JSON double bounds for promoted `f32`). See [Testing](testing.md). |
