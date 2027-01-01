# Table format reference

Use these traits, lookup steps, and plan builders to turn a table snapshot into a ScanDAL plan with pruning, schema evolution, and deletes. Start with [Add a table format](../extend/table-format.md) if you have not built a minimal format yet.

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

Format names and option names must be nonempty, contain no `\0`, and be unique ignoring ASCII case. [`Formats::validate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) rejects invalid names and option specs. [`Argument`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/options.rs) accepts `String`, `Integer` (`i64`), or `Unsigned` (`u64`). Hosts validate arguments and pass strings to `open` in [`Options`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/options.rs). Direct callers of `open` bypass host validation, so check mutual exclusions and unexpected keys inside `open`.

`Formats::functions` lowercases each registered name and appends `_file` to a file format sharing a table format's name. The DuckDB and DataFusion adapters expose each entry as `scandal_<stem>`. Polars Rust accepts a configured `Formats` registry, while the Python package ships fixed `scan_*` entry points and adds no function for a new Rust format. In [`scandal-duckdb/adapter/src/registration.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/registration.rs), DuckDB rejects table stems starting with `take_` or `revision_` and option names `position` or `revision`. In [`scandal-datafusion/src/sources.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/sources.rs), `CREATE EXTERNAL TABLE` matches declared format options before its own `filename` and `position` options, so those names shadow the adapter options there.

Look up file readers through `formats.named` or `formats.of` instead of depending on file-format crates. Both match ignoring ASCII case and skip readers where `FileFormat::requires_options()` is `true`. Perform no direct I/O, thread spawns, or clock reads inside a table format.

## Return a ready or deferred table

Return [`ReadyTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) when `open` builds the complete plan. Implement [`Table`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) directly when the schema is known from a root document and manifest reads can wait for a filter.

`Table` provides `dtype(&self) -> &DType`, `count(&self) -> Option<Cardinality>`, and `plan(&self, filter: Option<&BoundExpression>) -> VortexResult<Lookup<Arc<Plan>>>`. On open, hosts probe `table.plan(None)`:

- `Lookup::Ready(plan)` supplies the complete plan at bind.
- Any pending `Lookup` is left unexecuted and may be discarded until predicates are bound, when the host calls `table.plan(filter)`. Retain the pinned snapshot inside your `Table` so every call plans the same snapshot with the exact `DType` returned by `dtype()`.

`count()` must report only facts known before the filter and scan-time lookups. Return `Cardinality::Exact` only for proven counts, such as `Exact(0)` for an empty snapshot, and `Cardinality::Estimate` or `None` for unverified summaries.

To prune manifests inside `plan(filter)`, compile the filter with [`Conditions::compile`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs) and test one-zone summary tables with `row_ends = [1]`. Stop the loop at the first condition where `c.can_fail()` is `true` instead of skipping past it. In `WHERE 12 / b > 2 AND day = DATE '2026-03-14'`, stop testing manifest summaries at the division. Even a manifest from another day could contain a zero divisor. Skipping it could hide the error. Keep any manifest whose summary cannot rule out a match.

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

You promise that no excluded manifest can contain a row passing `filter`. See [`scandal-iceberg/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/format.rs) and [`scandal-iceberg/src/open.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/open.rs).

## Read metadata through lookups and validate paths

Return a [`Lookup`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/lookup.rs) chain from `TableFormat::open` and `Table::plan`. The host resolves one step at a time and calls the continuation closure. All continuation closures (`next`, `parse`, `f`) must be `FnOnce(...) + Send + 'static`, and every parsed value `A` must be `Send + Sync + 'static`.

| Constructor | Input | Delivered to `next` | Example |
| --- | --- | --- | --- |
| `Lookup::Ready` | `T` | Terminal value | [`scandal-delta/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/format.rs) |
| `Lookup::list` | Directory or prefix | `Vec<Entry>` | [`scandal-delta/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/format.rs) |
| `Lookup::sizes` | `Vec<String>` | `Vec<Option<u64>>` | [`scandal-lance-table/src/open.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/open.rs) |
| `Lookup::whole` / `whole_with_link` | Path, `parse` | `Arc<A>` | [`scandal-iceberg/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/format.rs) |
| `Lookup::read` / `read_immutable` | `Vec<String>`, `Cell<A>` | `Arc<A>` | [`scandal-iceberg/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/format.rs) |
| `Lookup::map` | `Lookup<T>`, `f` | `Lookup<U>` | [`scandal-c/src/table.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c/src/table.rs) |

`Lookup::list` returns immediate children as [`Entry`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/lookup.rs) values with full `path` plus optional `size`, `modified_ms` (Unix milliseconds), and `revision`. Tolerate `None` because hosts do not issue extra requests to fill optional fields. `Lookup::sizes` returns byte lengths in request order, with `None` for missing objects.

`Lookup::whole` issues one `GET` without knowing the length first and passes the discovered length to `parse`. `Lookup::whole_with_link` also passes the observed [`LinkEstimate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) so `parse` can size initial tails with [`Span::first`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs). In both variants, `parse` must address only object `0` within `0..size` and perform no I/O.

`Lookup::read` evaluates `cell` in one batched load over `paths`, where object numbers in [`Span`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs) index `0..paths.len()` locally for that lookup. `Lookup::read_immutable` adds the promise that every path permanently names the same bytes in this store, allowing the host to publish an immutable revision so keyed cells hit the metadata cache.

Validate every path read from metadata with [`TableLocation`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/location.rs) before passing it to `Lookup` or [`Object`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs):

- `TableLocation::relative(path) -> bool` tests whether `path` is a strictly relative name with no traversal or URI scheme.
- `TableLocation::resolve(base, path) -> VortexResult<String>` joins relative names onto `base`, rejects absolute local paths inside a remote `base`, and validates URI authority while preserving original spelling.
- `TableLocation::new(root)?.path(location) -> VortexResult<String>` validates that `location` shares `root`'s scheme and host or bucket, decodes `file:` percent-escapes once while preserving `%2F`, and leaves remote keys as literal UTF-8.

See [`scandal-iceberg/src/open.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/open.rs), [`scandal-delta/src/plan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/plan.rs), and [`scandal-lance-table/src/open.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/open.rs).

## Number objects and lay out file slots

Attach every data and delete file the snapshot can read to the root row [`Plan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) with [`Plan::with_objects`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs). `with_objects` applies only to row plans, sorts `(u32, Object)` pairs by number, and rejects duplicates. [`Plan::table_paths`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs) inspects `self.objects()` on the root node and requires contiguous numbers `0..n` with valid UTF-8 `Object::name`. Unlike `Lookup::read`, spans inside the returned `Plan` index this root `with_objects` table. Use [`Plan::concat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) to combine resident plans with the exact same `DType`, or pass `vec![]` for an empty snapshot.

Choose between two lazy multi-file layouts:

| Layout | Slot ends | When to use | Row 1 of file 1 (file 0 has 3 rows) |
| --- | --- | --- | --- |
| [`Directory::lazy`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) | Fixed [`Directory::STRIDE`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) (`1 << 40`) per file | Footers stay unopened at bind, counts may be absent | `2^40 + 1` |
| [`Plan::lazy`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) | Caller-supplied ascending `row_ends` | Compact cumulative ends when every fragment's physical count is known | `4` |

Check both limits before calling `Directory::lazy` or [`Directory::row_ends`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs): `files <= Directory::MAX_FILES` (16,777,215) and every file's physical row count `<= Directory::STRIDE`. Both panic when `files > Directory::MAX_FILES`. If any fragment in `Plan::lazy` lacks a count, use `Directory::STRIDE` ends with `Plan::unopened(Directory::STRIDE, ...)`.

Row positions are root physical addresses inside one pinned plan. Deleting a row never renumbers its neighbour, but omitting an earlier file during manifest pruning shifts later files' slots in both layouts unless file numbering is preserved. Hosts detect plan changes through the plan revision token. See [Random access](../internals/positions.md).

```rust
let directory = Directory::lazy(dtype.clone(), files.len(), move |i| {
    let f = &files[i];
    let expected = f.rows;
    let input = format.open(Span::first(f.object, f.size, files.len(), link), &session);
    let schema = schema.clone();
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

Handle known and unknown row counts differently inside the callback:

- **Known row count:** Wrap `footer` in [`Plan::file`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) so it carries `format.dense()`, then wrap with `Plan::deletes_over_exact` if external deletes apply. Neither verifies the manifest count for you, so check `file.rows() == rows` inside the footer cell.
- **Unknown row count:** Return `footer` directly and attach deletes after the footer opens.

See [`scandal-delta/src/plan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/plan.rs) and [`scandal-lance-table/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/lib.rs).

Attach root-level [`ZoneTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) facts lazily with [`Cell::zones`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) and [`Plan::with_field_zones`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs), aligning `row_ends` to `Directory::row_ends(files)` on a strided directory. Follow the zone promises in [File format reference](file-format-api.md#rule-out-rows-without-reading-values). Set `null_count` or `nan_count` to `Some(Directory::STRIDE)` only for an all-null or all-NaN slot, and use [`Zone::from_constant(value, slot_len)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) for constant files. When `Plan::with_counts` is attached, ScanDAL rescales full-slot null and NaN counts back to each file's `Count::physical` for planning.

Use [`Indexed`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/protocol.rs) for an auxiliary file whose schema is set by the table protocol. Its reader uses the standard plugins and the host allocator.

```rust
let file = Indexed::new(span, formats.named("arrow")?, session, (), |plan, _, _| plan);
file.read((), |plan, _, arrays, session| {
    let arrays: Vec<_> = arrays.collect();
    if arrays.is_empty() {
        if plan.rows() == 0 {
            return Ok(Step::Ready(RowSet::empty(), 0));
        }
        let Shape::Concat { row_ends, .. } = plan.shape() else {
            vortex_bail!("expected Arrow batch directory");
        };
        let cells = (0..row_ends.len())
            .map(|i| plan.get(i)?.field(0)?.array_value())
            .collect::<VortexResult<Vec<_>>>()?;
        return Ok(Step::More(cells));
    }
    decode_offsets(&arrays, session) // returns VortexResult<Step<RowSet, _>>
})
```

`formats.named` returns an error if the reader is unregistered. `Indexed::new` takes a projection that returns an index cell. Here the file plan is the index. Use `file.cell()` to inspect the index before choosing pages.

`file.read` returns a cell for one selection. Return `Step::More` to request pages in this file. The next call receives the decoded arrays. Return `Step::Ready` with the result and its weight.

Neither function can capture. Pass options to each function in place of `()`. The store compares both sets of options and both functions. Reuse also requires the same object, revision and span. Readers with no state share by type. Other readers share only within one registration. See [`scandal-lance-table/src/deletes.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/deletes.rs), [`scandal-delta/src/checkpoint.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/checkpoint.rs), and [`scandal-iceberg/src/deletes.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/deletes.rs).

## Bind schemas, defaults and partitions

Build a [`SchemaEvolution`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs) once for the snapshot and call `bind_file` or `bind_with` inside each file's footer cell so ScanDAL rewrites the opened `Plan` into the table schema lazily.

| API | Input | Role | Example |
| --- | --- | --- | --- |
| `SchemaEvolution::new` | `DType` (`Struct`) | Name-only binding | [`scandal/src/plan/directory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/directory.rs) |
| `SchemaEvolution::from_fields` | `Vec<TargetField>`, `Nullability` | Explicit IDs, aliases, defaults | [`scandal-iceberg/src/lowering.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/lowering.rs) |
| `SchemaEvolution::bind_file` | `&Arc<Plan>`, `Names`, `constants` | Bind by ID or name | [`scandal-delta/src/schema.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/schema.rs) |
| `SchemaEvolution::bind_with` | Same plus `identify` | Bind with custom IDs | [`scandal-iceberg/src/metadata/mapping.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/metadata/mapping.rs) |
| `SchemaEvolution::row_fields` | `&self` | Root-coordinate leaf fields | [`scandal-iceberg/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/lib.rs) |

Build [`TargetField`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs) trees with `new`, `structure`, `list`, and `map`, attaching IDs, defaults, or aliases via `with_field_id`, `with_initial_default`, and `physical_name`. Fields with `field_id: None` match by `storage_name()`, using `physical_name` when set or `name` otherwise, under [`Names::Exact` or `Names::AsciiInsensitive`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/directory.rs). When any target sibling uses a `field_id`, `bind_with` calls `identify(parent_field_id, physical_name, embedded_id)` on every physical sibling, including fields with embedded IDs from [`Plan::with_field_ids`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs). Duplicate physical IDs anywhere in the file, mismatched `FieldIds` lengths, and duplicate target IDs or storage names at a level all fail binding eagerly.

| Case | Resolution | Fails if unprojected? |
| --- | --- | --- |
| Same `field_id`, new name | Matches physical field by ID | No |
| Same name, new `field_id` | Treated as absent without falling back to name. Uses `missing_default`, then `initial_default`, then `NULL` if nullable | Yes if required with no default |
| Absent required field, no default | Fails `bind_file` and `bind_with` | Yes |
| Incompatible present field, including narrowing `Nullable` to `NonNullable` | Records `FieldMapping::Incompatible` in `bind_file` and `bind_with` | No in `bind_file` and `bind_with`. Yes in `resolve_fields` |

[`SchemaEvolution::is_safe_promotion(from, to)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs) allows:

- equal types, and widening outer nullability from `NonNullable` to `Nullable`
- widening unsigned integers to wider signed or unsigned integers
- widening signed integers to wider signed integers
- widening floats to wider floats
- widening `Decimal(p1, s)` to `Decimal(p2, s)` with `p1 <= p2`

`bind_file` and `bind_with` also recurse into structs, lists, fixed-size lists, and maps to promote children while rejecting nullable-to-required on the container.

Supply per-file partition values in one of two ways:

- **Override stored columns:** Pass `&[(usize, Scalar)]` as `constants` sorted by strictly increasing top-level logical ordinal below `self.fields().len()`. Each scalar casts to the target `DType` and replaces the physical column. See [`scandal-delta/src/schema.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/schema.rs).
- **Fill only when absent:** Clone `SchemaEvolution` per file and call [`SchemaEvolution::set_missing_default(field_id, value)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs). Present physical values, including nulls, are kept. When an enclosing struct is absent and a descendant has a non-null `missing_default`, ScanDAL synthesizes the struct. See [`scandal-iceberg/src/lowering/partition.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/lowering/partition.rs).

Multi-file fragments that bind by storage index use [`Plan::physical_column`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs) for flat fields and [`Plan::physical_field`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs) with [`PhysicalPath::bind`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs) for nested fields. When any file in the fragment is non-dense, apply [`Plan::with_file_deletes`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs) to the fragment plan so internal tombstones exclude deleted rows from sibling columns even when no column is projected from the file carrying those tombstones. See [`scandal-lance-table/src/binding.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/binding.rs).

Expose partition pruning facts on the root directory with [`Plan::with_field_zones`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs):

- **Identity partitions:** Build one zone per file with [`Zone::from_constant(value, slot_len)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs), promising the scalar matches every row in that file, including stored values under `set_missing_default`. See [`scandal-delta/src/schema/metrics.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-delta/src/schema/metrics.rs).
- **Range transforms (`year`, `day`, `truncate`):** Attach an enclosing `Zone` on the source column's [`FieldPath`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) as an additional `with_field_zones` source. ScanDAL checks attached sources in declaration order.
- **Bucket transforms:** Attach a [`Membership`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) test via `ZoneTable::with_membership` so equality and `IN` predicates exclude non-matching buckets. See [`scandal-iceberg/src/transforms.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/transforms.rs).

## Exclude deleted rows and bound row counts

ScanDAL masks physical row positions without renumbering addresses and does not evaluate key-equality anti-joins. Formats must reject snapshots with equality delete files unless they lower them to positions, as in [`scandal-iceberg/src/metadata/resolve.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/metadata/resolve.rs). For delete-mask polarity and the `ColumnPlan::flags`, `checked_flags`, `selected_flags`, `Plan::deletes`, `deletes_over_exact`, and `deleting` constructors, see [Mark deleted rows](file-format-api.md#mark-deleted-rows).

**Sidecars and physical coordinates.** Register every delete sidecar or deletion-vector file in the root `Plan::with_objects` table alongside data files. Decode sidecars lazily with `Cell::read` or `Indexed::read`, and translate their positions into each target data file's local `0..file.rows()` physical range before constructing the flag column. When a delete file serves multiple data files, use `ColumnPlan::selected_flags` so narrowed selections read only delete pages overlapping live rows.

**Trusted manifest delete counts.** `ColumnPlan::checked_flags` checks positions and `set.len() == count` only when the delete mask loads. Because a resident `count == Some(0)` skips loading the delete file and `count == Some(rows)` skips loading the data file, a wrong manifest count silently keeps deleted rows or drops live rows without failing validation. When the manifest count is not guaranteed exact, pass `None` to `checked_flags` and bound live rows with `count.deleting(0, rows)` while leaving physical ends unchanged.

**Overlapping delete masks and row bounds.** Attach per-file row bounds to a lazy concat node with [`Count`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/count.rs) and `plan.with_counts(counts)?`, passing one `Count` per child with `lower <= upper <= physical <= slot_len`.

| Builder | Effect on `(physical, lower, upper)` |
| --- | --- |
| `Count::new(rows)` | `(rows, rows, rows)` |
| `Count::unknown(Directory::STRIDE)` | `(Directory::STRIDE, 0, Directory::STRIDE)` |
| `count.file(format.as_ref())` | Drops `lower` to `0` if non-dense |
| `count.deleting(min, max)` | `lower = lower.saturating_sub(max)`, `upper = upper.min(physical.saturating_sub(min))` |

Call `count.deleting(min, max)` for each delete mask on a file before `with_counts`. Chaining `deleting` handles overlapping delete masks safely because `lower` subtracts every mask's maximum while `upper` caps by each mask's minimum. You promise each file has at most `Count::physical` (and `Directory::STRIDE`) physical rows and `[lower, upper]` encloses its live row count.

[`Plan::cardinality(&self, session)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/count.rs) checks four cases in order (see [Planner estimates](../internals/estimates.md)):

1. `lower == upper` returns `Some(Cardinality::Exact(n))`.
2. `upper < self.rows || lower > 0` returns `Some(Cardinality::Estimate(upper))`.
3. `with_counts` with `[0, self.rows]` bounds returns `None`.
4. Without `with_counts`, resident dense first and last directory files return `Some(Cardinality::listing(first.rows(), last.rows(), files as u64))`.

## Cache metadata and hold shared cells

For `Plan::holding`, `Cell::keyed`, `Cell::keyed_range`, `Cell::derived`, and cache keys, see [Share parsed metadata across files and scans](file-format-api.md#share-parsed-metadata-across-files-and-scans) and [Metadata cache](../internals/caching.md). Table formats supply the object identity that enables cross-scan reuse:

- **Snapshot objects.** Populate [`Object::revision`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs) with a nonempty validator whenever `(name, revision)` guarantees immutable bytes, as in [`scandal-iceberg/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/lib.rs). Leave `Object::revision` empty for mutable paths without a validator.
- **Immutable lookups.** Use [`Lookup::read_immutable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/lookup.rs) when metadata or delete paths are write-once so the host publishes an immutable revision during lookup.
- **Manifest keying.** [Iceberg](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-iceberg/src/open.rs) shares the manifest list bytes with `Cell::bytes(span(0, size)?)`. Each scan filters the manifests with its own predicate.

Verify a table format against ScanDAL's test harnesses in [Test a format or an engine](../extend/testing.md).
