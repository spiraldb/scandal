# Table format reference

Use these traits, lookup steps and plan builders to turn a table snapshot into a ScanDAL plan with pruning, schema evolution and deletes. Start with [Add a table format](../extend/table-format.md) if you have not built a minimal format yet.

## Register a table format and declare options

Implement [`TableFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) and register it with [`Formats::table`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs):

```rust
pub trait TableFormat: Debug + Send + Sync + 'static {
    fn name(&self) -> &str;
    fn options(&self) -> &[OptionSpec] { &[] }
    fn open(
        &self,
        at: &str,
        options: &Options,
        formats: &Formats,
        session: &VortexSession,
        link: LinkEstimate,
    ) -> VortexResult<Lookup<Arc<dyn Table>>>;
}
```

| Call | Input | Result | Example |
| --- | --- | --- | --- |
| [`OptionSpec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/options.rs) | `name`, `kind`, `required` | Declared table option | [`scandal-iceberg/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/format.rs) |
| [`Formats::table`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) | `impl TableFormat` | Registers table format | [`scandal-lance-table/src/open.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/open.rs) |
| [`Formats::named`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs), [`Formats::of`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) | Name or `&Path` | Registered `FileFormat` | [`scandal-delta/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/format.rs) |

Format names and option names must be nonempty, contain no `\0`, and be unique ignoring ASCII case. [`Formats::validate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) rejects invalid names and option specs. [`Argument`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/options.rs) accepts `String`, `Integer` (`i64`) or `Unsigned` (`u64`). Hosts validate arguments and pass string values to `open` in [`Options`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/options.rs). Direct callers of `open` bypass host validation, so check mutual exclusions and unexpected keys inside `open`.

Hosts lowercase each registered name and expose `scandal_<stem>`. When a file format shares its name with a table format, `Formats::functions` appends `_file` to the file format. In [`scandal-duckdb/adapter/src/registration.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/registration.rs), the DuckDB adapter rejects table stems starting with `take_` or `revision_` and option names `position` or `revision`. In [`scandal-datafusion/src/sources.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/sources.rs), DataFusion's `CREATE EXTERNAL TABLE` matches declared format options before its own `filename` and `position` options, so those names shadow the adapter options there.

Look up file readers through `formats.named` or `formats.of` instead of depending on file-format crates. Both match ignoring ASCII case and skip readers where `FileFormat::requires_options()` is `true`. Perform no direct I/O, thread spawns or clock reads inside a table format.

## Return a ready or deferred table

Return [`ReadyTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) when `open` builds the complete plan. Implement [`Table`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) directly when the schema is known from a root document and manifest reads can wait for a filter.

`Table` provides `dtype(&self) -> &DType`, `count(&self) -> Option<Cardinality>` and `plan(&self, filter: Option<&BoundExpression>) -> VortexResult<Lookup<Arc<Plan>>>`. On open, hosts probe `table.plan(None)`:

- `Lookup::Ready(plan)` supplies the complete plan at bind.
- Any pending `Lookup` is left unexecuted and may be discarded until predicates are bound, when the host calls `table.plan(filter)`. Retain the pinned snapshot inside your `Table` so every call plans the same snapshot with the exact `DType` returned by `dtype()`.

`count()` must report only facts known before the filter and any scan-time lookups. Return `Cardinality::Exact` only for proven counts (such as `Exact(0)` for a snapshot with no manifest list). Use `Cardinality::Estimate` or `None` for unverified summary totals.

To prune manifests inside `plan(filter)`, compile the filter with [`Conditions::compile`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs) and test one-zone summary tables with `row_ends = [1]`:

```rust
let conditions = Conditions::compile(&self.dtype, filter, &[])?;
for c in conditions.iter() {
    if c.can_fail() {
        break;
    }
    let zones = summary_zones_for(c.fields(), manifest, ctx)?; // Vec<(&Path, ZoneTable)>
    let refs: Vec<(&Path, &ZoneTable)> = zones.iter().map(|(path, z)| (*path, z)).collect();
    if !c.prove(0..1, &refs, ctx)?.permits(0, true) {
        return Ok(true); // exclude manifest
    }
}
Ok(false)
```

Stop the loop on the first condition where `c.can_fail()` is `true`. Do not skip just that condition and keep checking later ones, because a fallible condition can depend on an earlier guard or fail on rows a later condition would prune. Keep the manifest whenever the summary cannot rule out a match. You promise that no skipped manifest can contain a row passing `filter`. See [`scandal-iceberg/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/format.rs) and [`scandal-iceberg/src/open.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/open.rs).

## Read metadata through lookups and validate paths

Return a [`Lookup`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/lookup.rs) chain from `TableFormat::open` and `Table::plan`. The host resolves one step at a time and calls the continuation closure. All continuation closures (`next`, `parse`, `f`) must be `FnOnce(...) + Send + 'static`. Every parsed value `A` must be `Send + Sync + 'static`.

| Constructor | Input | Delivered to `next` | Example |
| --- | --- | --- | --- |
| `Lookup::Ready` | `T` | Terminal value | [`scandal-delta/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/format.rs) |
| `Lookup::list` | Directory or prefix | `Vec<Entry>` | [`scandal-delta/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/format.rs) |
| `Lookup::sizes` | `Vec<String>` | `Vec<Option<u64>>` | [`scandal-lance-table/src/open.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/open.rs) |
| `Lookup::whole` / `whole_with_link` | Path, `parse` | `Arc<A>` | [`scandal-iceberg/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/format.rs) |
| `Lookup::read` / `read_immutable` | `Vec<String>`, `Cell<A>` | `Arc<A>` | [`scandal-iceberg/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/format.rs) |
| `Lookup::map` | `Lookup<T>`, `f` | `Lookup<U>` | [`scandal-c/src/table.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c/src/table.rs) |

`Lookup::list` returns immediate children as [`Entry`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/lookup.rs) values containing full `path` plus optional `size`, `modified_ms` (Unix milliseconds) and `revision`. Tolerate `None` in optional fields because hosts do not issue extra requests to fill them. `Lookup::sizes` returns byte lengths in request order, with `None` for missing objects.

`Lookup::whole` lets the host issue one `GET` without knowing the length first and passes the discovered byte length to `parse`. `Lookup::whole_with_link` also passes the observed [`LinkEstimate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) so `parse` can size initial tails with [`Span::first`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs). In both variants, `parse` must address only object `0` within `0..size` and perform no I/O.

`Lookup::read` evaluates `cell` in one batched load over `paths`. Object numbers in [`Span`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs) inside `cell` index `0..paths.len()` locally for that lookup. `Lookup::read_immutable` adds the promise that every path permanently names the same bytes in this store, allowing the host to publish an immutable revision so keyed cells hit the metadata cache.

Validate every path read from metadata with [`TableLocation`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/location.rs) before passing it to `Lookup` or [`Object`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs):

- `TableLocation::relative(path) -> bool` tests whether `path` is a strictly relative name with no traversal or URI scheme.
- `TableLocation::resolve(base, path) -> VortexResult<String>` joins relative names onto `base` and rejects absolute local paths inside a remote `base`. For URI input, it validates the authority against `base` and returns the URI in its original spelling.
- `TableLocation::new(root)?.path(location) -> VortexResult<String>` validates that `location` shares `root`'s URI authority and returns a normalized key. Sharing an authority requires the same scheme and host or bucket, not a path beneath the table root. It decodes `file:` URI percent-escapes once while preserving `%2F`, and leaves remote object keys as literal UTF-8.

See [`scandal-iceberg/src/open.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/open.rs), [`scandal-delta/src/plan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/plan.rs) and [`scandal-lance-table/src/open.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/open.rs).

## Number objects and lay out file slots

Attach every data and delete file the snapshot can read to the root row [`Plan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) with [`Plan::with_objects`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs). `with_objects` applies only to row plans. It sorts its `(u32, Object)` pairs by number and rejects duplicates. [`Plan::table_paths`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs) inspects `self.objects()` on the root node and requires contiguous zero-based numbers `0..n` with valid UTF-8 `Object::name`. Unlike `Lookup::read`, whose object numbers index that lookup's local `paths` slice, spans inside the returned `Plan` index the root `with_objects` table.

Use [`Plan::concat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) to combine resident plans that share the exact same `DType`. Passing `vec![]` builds an empty snapshot.

Use [`Directory::lazy`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) to assign each file a fixed [`Directory::STRIDE`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) (`1 << 40`) address slot without opening footers at bind. Check both limits before construction: `files <= Directory::MAX_FILES` (16,777,215) and every file's physical row count `<= Directory::STRIDE`. Both `Directory::lazy` and [`Directory::row_ends`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) panic when `files > Directory::MAX_FILES`.

```rust
let directory = Directory::lazy(dtype.clone(), files.len(), move |i| {
    let f = &files[i];
    let expected = f.rows;
    let input = format.open(Span::first(f.object, f.size, files.len(), link), &session);
    let footer = Cell::read(input, move |file| {
        vortex_ensure!(
            expected.is_none_or(|r| r == file.rows()),
            "manifest and footer disagree on row count"
        );
        let bound = schema.bind_file(&file, Names::Exact, &[])?;
        Ok(Step::Ready(bound, 0))
    });
    match expected {
        Some(rows) => Cell::ready(Arc::new(Plan::file(
            rows,
            dtype.clone(),
            footer,
            format.as_ref(),
        ))),
        None => footer,
    }
});
```

Handle known and unknown row counts differently inside the `Directory::lazy` callback:

- **Known row count:** Wrap `footer` in [`Plan::file`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) so the file carries `format.dense()`. Return `Cell::ready(Arc::new(file))` when no external deletes apply, or wrap `Arc::new(file)` with `Plan::deletes_over_exact`. Neither `Plan::file` nor `Plan::deletes_over_exact` verifies the manifest count for you, so check `file.rows() == rows` inside the footer cell.
- **Unknown row count:** Return `footer` directly and attach deletes after the footer opens.

When every fragment's row count is known, you may instead call [`Plan::lazy`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) with compact cumulative row ends. If any fragment lacks a count, use `Directory::STRIDE` row ends with `Plan::unopened(Directory::STRIDE, ...)`. See [`scandal-delta/src/plan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/plan.rs) and [`scandal-lance-table/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/lib.rs).

Attach root-level [`ZoneTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) statistics lazily with [`Cell::zones`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) and [`Plan::with_field_zones`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs). Align `row_ends` to `Directory::row_ends(files)` on a strided directory. Zone statistics carry four promises:

- `min` and `upper` enclose every non-null, non-NaN value.
- `min_exact` and `max_exact` are `true` only when the data attains those bounds.
- `sum` is exact.
- `null_count + nan_count <= zone_len`.

Set `null_count` to `Some(Directory::STRIDE)` only for an all-null slot. Set `nan_count` to `Some(Directory::STRIDE)` only for an all-NaN slot. For constant values, use [`Zone::from_constant(value, slot_len)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs). When `Plan::with_counts` is attached, ScanDAL rescales full-slot null and NaN counts back to each file's `Count::physical` for planning.

To read auxiliary metadata or deletion files stored in a registered file format, open the file with `formats.named(...)?.open(span, session)` and decode columns through [`Cell::indexed`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs):

```rust
let plan = formats.named("arrow")?.open(span, session);
Cell::indexed(plan.clone(), plan, move |plan, mut arrays| {
    let Some(array) = arrays.next() else {
        if plan.rows() == 0 {
            return Ok(Step::Ready(RowSet::empty(), 0));
        }
        return Ok(Step::More(vec![plan.get(0)?.field(0)?.array_value()?]));
    };
    decode_offsets(&array, &session) // returns VortexResult<Step<RowSet, _>>
})
```

`formats.named` is fallible and returns an error if the reader is unregistered. Pass the opened file cell as `file` and either `plan.clone()` or a derived index cell as `index`. On the first call, `arrays` is empty and the closure returns `Step::More` with the `ColumnPlan::array_value()?` cells to read. `Cell::indexed` retains the file's bytes while those cells decode. On the next call, `arrays` delivers the resolved arrays and the closure returns `Step::Ready`. See [`scandal-lance-table/src/deletes.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/deletes.rs), [`scandal-delta/src/checkpoint.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/checkpoint.rs) and [`scandal-iceberg/src/deletes.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/deletes.rs).

## Bind schemas, defaults and partitions

Build a [`SchemaEvolution`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs) once for the snapshot and call `bind_file` or `bind_with` inside each file's footer cell so ScanDAL rewrites the opened `Plan` into the table schema lazily.

| API | Input | Role | Example |
| --- | --- | --- | --- |
| `SchemaEvolution::new` | `DType` (`Struct`) | Name-only binding | [`scandal/src/plan/directory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/directory.rs) |
| `SchemaEvolution::from_fields` | `Vec<TargetField>`, `Nullability` | Explicit IDs, aliases, defaults | [`scandal-iceberg/src/lowering.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/lowering.rs) |
| `SchemaEvolution::bind_file` | `&Arc<Plan>`, `Names`, `constants` | Bind by ID or name | [`scandal-delta/src/schema.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/schema.rs) |
| `SchemaEvolution::bind_with` | Same plus `identify` | Bind with custom IDs | [`scandal-iceberg/src/metadata/mapping.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/metadata/mapping.rs) |
| `SchemaEvolution::row_fields` | `&self` | Root-coordinate leaf fields | [`scandal-iceberg/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/lib.rs) |

Build [`TargetField`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs) trees with `TargetField::new`, `structure`, `list` and `map`. Attach IDs, defaults or aliases with `with_field_id`, `with_initial_default` and `physical_name`. A target field with `field_id: Some(id)` matches only a physical field resolved to `id` and never falls back to name matching. Dropping field `1` and reusing its name for field `2` therefore resolves field `2` as missing on older files. A target field with `field_id: None` matches by `storage_name()`, which returns `physical_name` if set and `name` otherwise, under [`Names::Exact` or `Names::AsciiInsensitive`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/directory.rs).

Whenever any target sibling uses a `field_id`, `bind_with` calls `identify(parent_field_id, physical_name, embedded_id)` on every physical sibling, including fields that already have an embedded ID from [`Plan::with_field_ids`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs). The ID returned by `identify` controls matching. Resolved physical IDs share one seen set across recursive levels, so duplicate physical IDs anywhere in the file fail binding. Target ID and storage-name uniqueness checks are local to each struct or container level and run only for the matching mode in use there. A `FieldIds` slice whose length mismatches the physical schema also returns an error.

When a target field is absent from a file, ScanDAL synthesizes a constant from `missing_default(id)` if set, then `initial_default`, then `NULL` when nullable. A missing non-nullable field with no default fails binding.

Supply per-file partition values in one of two ways:

- **Override stored columns:** Pass `&[(usize, Scalar)]` as `constants` to `bind_file` or `bind_with`, sorted by strictly increasing top-level logical ordinal below `self.fields().len()`. Each scalar is cast to the target `DType` and replaces the physical column. See [`scandal-delta/src/schema.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/schema.rs).
- **Fill only when absent:** Clone `SchemaEvolution` per file and call [`SchemaEvolution::set_missing_default(field_id, value)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs). Stored values, including nulls, are kept whenever the physical field is present. If an enclosing struct is absent and a descendant has a non-null `missing_default`, ScanDAL synthesizes the struct. See [`scandal-iceberg/src/lowering/partition.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/lowering/partition.rs).

[`SchemaEvolution::is_safe_promotion(from, to)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs) permits four cases:

- Equal types.
- Widening outer nullability (`NonNullable` to `Nullable`).
- Widening non-nested primitives to a strictly larger byte width: unsigned to wider signed or unsigned, signed to wider signed, or float to wider float.
- Widening `Decimal(p1, s1)` to `Decimal(p2, s2)` when `s1 == s2` and `p1 <= p2`.

Narrowing nullability (`Nullable` to `NonNullable`) is forbidden even when widening a numeric type. `is_safe_promotion` rejects differing nested types unless only outer nullability widens. Separately, `bind_file` and `bind_with` recurse into structs, lists, fixed-size lists and maps to bind and promote their children while still rejecting nullable-to-required on the container. `bind_file` and `bind_with` fail on an incompatible promotion only when a query requests that column, whereas `SchemaEvolution::resolve_fields` fails eagerly.

Multi-file fragments that bind by storage index instead of `SchemaEvolution` use [`Plan::physical_column`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs) for flat fields and [`Plan::physical_field`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs) with [`PhysicalPath::bind`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs) for nested fields. `physical_column` looks up the storage index attached by `Plan::with_physical_columns`, or ordinal `column` if none is attached. When any file in the fragment is non-dense, you must apply [`Plan::with_file_deletes`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs) to the fragment plan so internal tombstones exclude deleted rows from all sibling columns, even when the query projects nothing from the file carrying those tombstones. See [`scandal-lance-table/src/binding.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/binding.rs) and [`scandal-lance-table/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/lib.rs).

Expose partition pruning facts on the root directory with [`Plan::with_field_zones`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs):

- **Identity partitions:** Build one zone per file with [`Zone::from_constant(value, slot_len)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs), passing `Directory::STRIDE` on a strided directory. You promise that the advertised scalar equals the value produced for every row in that file, including stored values when using `set_missing_default`. See [`scandal-delta/src/schema/metrics.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/schema/metrics.rs).
- **Range transforms (`year`, `day`, `truncate`):** Derive an enclosing `Zone` (`min` and `upper`) on the source column's [`FieldPath`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) and attach it as an additional `with_field_zones` source. ScanDAL checks all attached sources in declaration order.
- **Bucket transforms:** A bucket number gives no source `min` or `max`. Attach a [`Membership`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) test to the `ZoneTable` via `ZoneTable::with_membership` so equality and `IN` predicates can exclude files whose bucket cannot match. See [`scandal-iceberg/src/transforms.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/transforms.rs).

## Exclude deleted rows and bound row counts

ScanDAL models deletes as a non-nullable `Bool` [`ColumnPlan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs), where `true` marks a deleted row, attached to a row `Plan`. Deleting excludes positions without renumbering addresses, so the child's statistics and zones stay valid. ScanDAL masks physical row positions and does not evaluate key-equality anti-joins. Formats must reject snapshots with equality delete files unless they lower them to positions, as in [`scandal-iceberg/src/metadata/resolve.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/metadata/resolve.rs).

Construct a delete mask as a `ColumnPlan`:

| Constructor | Input | Promise | Example |
| --- | --- | --- | --- |
| [`ColumnPlan::flags`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs) | `rows`, `Cell<RowSet>` | Positions `< rows` | [`scandal/src/plan/deletes.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs) |
| [`ColumnPlan::checked_flags`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs) | `rows`, `Cell<RowSet>`, `Option<u64>`, session | Bounds and exact count | [`scandal-delta/src/deleted.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/deleted.rs) |
| [`ColumnPlan::selected_flags`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs) | `rows`, `select` | All deletes inside argument | [`scandal-iceberg/src/deletes.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/deletes.rs) |

`ColumnPlan::checked_flags` checks `count <= rows` at construction. It validates positions below `rows` and `set.len() == count` immediately when `set` is resident, or when `set` loads otherwise. When `count` is `Some(n)` and `rows > 0`, it attaches a resident `ZoneTable` before loading `set`. ScanDAL uses that table to skip the delete file when `n == 0` and skip the data file when `n == rows`. The declared `count` must therefore be trustworthy before the delete file is read.

`ColumnPlan::selected_flags` calls `select` on `0..rows` at construction to build a full recipe. When reading a surviving subset of rows, ScanDAL may call `select` again with that narrower [`RowSet`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/row_set/mod.rs) so shared delete files read only pages overlapping live rows.

Attach the delete mask to a row `Plan`:

| Call | Child requirement | Effect | Example |
| --- | --- | --- | --- |
| [`Plan::deletes`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs) | Opened row plan | Masks deleted positions | [`scandal-lance-table/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/lib.rs) |
| [`Plan::deletes_over_exact`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs) | Exact-count plan or `Plan::file` | Wraps unopened `Plan::file` | [`scandal-iceberg/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/lib.rs) |
| [`Plan::deleting`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs) | Opened row plan, `Cell<RowSet>` | `flags` plus `deletes` | [`scandal/src/plan/deletes.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/deletes.rs) |
| [`Plan::with_file_deletes`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs) | `file.rows() == self.rows()` | Propagates file tombstones | [`scandal-lance-table/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/lib.rs) |

Attach per-file row bounds to a lazy concat node with [`Count`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/count.rs) and `plan.with_counts(counts)?`. Pass one `Count` per child satisfying `lower <= upper <= physical <= slot_len`.

| Builder | Effect on `(physical, lower, upper)` |
| --- | --- |
| `Count::new(rows)` | `(rows, rows, rows)` |
| `Count::unknown(Directory::STRIDE)` | `(Directory::STRIDE, 0, Directory::STRIDE)` |
| `count.file(format.as_ref())` | Drops `lower` to `0` if non-dense |
| `count.deleting(min, max)` | `lower = lower.saturating_sub(max)`, `upper = upper.min(physical.saturating_sub(min))` |

Call `count.deleting(min, max)` for every delete mask attached to a file before calling `with_counts`. Chaining `deleting` is safe when multiple delete masks can overlap. You promise that each file's physical row count is at most `Count::physical` and `Directory::STRIDE`, and that `[lower, upper]` encloses its live row count.

[`Plan::cardinality(&self, session)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/count.rs) checks four cases in order. See [Planner estimates](../internals/estimates.md).

1. When `lower == upper`, it returns `Some(Cardinality::Exact(n))`.
2. When `upper < self.rows || lower > 0`, it returns `Some(Cardinality::Estimate(upper))`.
3. When `with_counts` is attached with `[0, self.rows]` bounds, it returns `None`.
4. When `with_counts` is absent and the first and last directory files are resident and dense, it returns `Some(Cardinality::listing(first.rows(), last.rows(), files as u64))`.

## Cache metadata and hold shared cells

Within one scan, attach shared cells to a parent node with [`Plan::holding(&cell)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs). ScanDAL retains the resolved value and its byte ranges while that node is explored or referenced by a batch. Holding does not place the cell in the cross-scan cache unless it is also keyed. See [`scandal-iceberg/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/lib.rs) (shared position-delete index) and [`scandal-lance-table/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/lib.rs) (fragment file footers).

Across scans, cached values live in the host's shared [`Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs) keyed by `(Object, Recipe)`. See [Metadata cache](../internals/caching.md).

| Call or field | Input | Promise | Example |
| --- | --- | --- | --- |
| [`Cell::keyed`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) | `object`, `len`, `part` | Deterministic whole-file parse | [`scandal-delta/src/checkpoint.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/checkpoint.rs) |
| [`Cell::keyed_range`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) | `span`, `part` | Deterministic byte-range parse | [`scandal-delta/src/deleted.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/deleted.rs) |
| [`Object::revision`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs) | `Vec<u8>` | Same `(name, revision)`, same bytes | [`scandal-iceberg/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/lib.rs) |
| [`Lookup::read_immutable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/lookup.rs) | `Vec<String>`, `Cell<A>` | Immutable paths | [`scandal-iceberg/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/format.rs) |

Call `Cell::keyed::<C>` or `Cell::keyed_range::<C>` on a `Cell::read` before cloning it. Calling either after cloning panics, and `Cell::ready` ignores it. You promise that `(C, T, part)` distinguishes every option or projection affecting the parsed value.

Cross-scan caching activates only when `Object::revision` is nonempty or `Lookup::read_immutable` supplies an immutable revision during lookup. Leave `Object::revision` empty for mutable paths without a content validator. Key only cells whose output depends solely on the pinned bytes. In [`scandal-iceberg/src/open.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/open.rs), Iceberg keys the cell that reads the manifest list's raw bytes (`Cell::keyed::<Listing>(0, size, 0)`), not the outer cell that filters manifests with the query predicate and snapshot state.

Verify a table format against ScanDAL's test harnesses in [Test a format or an engine](../extend/testing.md).
