# Add a file format

A ScanDAL file reader describes a file's byte ranges, layout, facts about its values (such as statistics or dictionaries), and synchronous decoders as an immutable tree called a *plan* ([Plans](../internals/plans.md)). Your reader performs no reads and never sees the query. ScanDAL decides which bytes to request from the *host* (the program ScanDAL runs inside, such as a query engine or your own loop), which rows to skip, and how to divide work across threads.

You will build a reader for a tiny binary format (`.tiny`) in five steps. Each file holds `id` (`i64`) and `status` (`Utf8`), both non-nullable, in four groups of 20,000 rows (`80,000` total, `id` from `0` to `79,999`, `"refunded"` once at `id = 40,500`, row 500 of group 2). A little-endian footer records each group's row count and byte ranges, followed by an 8-byte trailer (`u32` footer length and `b"TINY"`). ScanDAL uses Vortex's array and type crates (`vortex-array`, `vortex-buffer`, `vortex-error`), so schemas use `DType` and decoders return `ArrayRef`. For a fuller finished reader, see [`crates/scandal-tablet`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/lib.rs).

## Step 1: Open the file, describe the columns, and scan it

Start with a reader that scans `.tiny` files using no statistics at all. For `.tiny`, request the end of the file first so the same read can cover the trailer and footer.

Write `open_file`, which takes a [`Span`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs) (a contiguous byte range on one numbered file object) and returns a [`Cell`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs):

```rust
fn open_file(tail: Span) -> Cell<Arc<Plan>> {
    let object = tail.object;
    let file_len = tail.offset + u64::from(tail.len);
    Cell::read((tail, None::<Span>), move |(tail, prefix)| {
        vortex_ensure!(tail.len() >= TRAILER, "file too short");
        let end = tail.len() - TRAILER;
        vortex_ensure!(&tail[end + 4..] == MAGIC, "bad magic");
        let size = u32::from_le_bytes(tail[end..end + 4].try_into().unwrap()) as u64;
        let offset = (file_len - TRAILER as u64)
            .checked_sub(size)
            .ok_or_else(|| vortex_err!("footer larger than file"))?;
        let groups = if size <= end as u64 {
            parse_footer(&tail[end - size as usize..end])?
        } else if let Some(prefix) = prefix {
            parse_footer(&[&prefix[..], &tail[..end]].concat())?
        } else {
            return Ok(Step::More(Span {
                object,
                offset,
                len: u32::try_from(size - end as u64)?,
            }));
        };
        let plan = build_plan(object, file_len, &groups)?
            .holding_bytes(object, file_len - tail.len() as u64, tail.clone());
        Ok(Step::Ready(Arc::new(plan), (size as usize).saturating_add(tail.len())))
    })
}
```

A `Cell<T>` is a stateless recipe declaring the byte ranges or other cells it needs and a pure closure producing `T`. When the footer fits in `tail`, `open_file` returns [`Step::Ready`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs) with the built [`Plan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) and a memory estimate for the parsed footer and retained tail. The second tuple slot (`None::<Span>`) reserves a follow-up read: if the footer exceeds `tail`, returning `Step::More` fetches the missing prefix and re-runs the closure with both buffers. With a `65,535`-byte tail (`Span::TRAILER_BYTES`), the 8-byte trailer leaves `65,527` bytes for the footer. `holding_bytes` registers `tail` at its offset so later reads inside that range reuse those bytes.

Next, turn the footer's group records into a plan tree. ScanDAL separates row trees (`Plan`) from column trees ([`ColumnPlan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)), and `ColumnPlan::array` is the simplest leaf, decoding one byte range into an array for all rows in the group:

```rust
fn build_plan(object: u32, file_len: u64, groups: &[Group]) -> VortexResult<Plan> {
    let mut parts = Vec::with_capacity(groups.len());
    for g in groups {
        let rows = g.rows;
        let ids = ColumnPlan::array(
            rows,
            DType::Primitive(PType::I64, NonNullable),
            span(object, file_len, g.ids)?,
            move |b| decode_i64(b, rows),
        );
        let statuses = ColumnPlan::array(
            rows,
            DType::Utf8(NonNullable),
            span(object, file_len, g.statuses)?,
            |b| decode_strings(b),
        );
        let cols = Children::resident(vec![Arc::new(ids), Arc::new(statuses)]);
        parts.push(Arc::new(Plan::group(rows, schema(), cols)?));
    }
    Plan::concat(schema(), parts)
}
```

[`Children::resident`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) hands `Plan::group` the columns matching `schema()`, and `Plan::concat` joins the four groups in row order. Your `span` helper must check `r.off <= file_len && r.len <= file_len - r.off` and `u32::try_from(r.len)?`, because ScanDAL does not know file lengths and relies on your reader to check them. Your decoders (`decode_i64` for little-endian `i64` values, `decode_strings` for `u32`-length-prefixed UTF-8) run only when ScanDAL asks for a column; returning the wrong row count or type fails the leaf at decode time.

To scan a file without a query engine, wrap `open_file` in `Plan::unopened` (passing `u64::MAX` as an upper bound on rows until the footer opens) and drive a single-thread host loop with [`Scan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), [`Query`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), and [`Config`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs):

```rust
let root = Plan::unopened(u64::MAX, schema(), open_file(Span::trailer(0, data.len() as u64)));
let query = Query {
    rows: None,
    ordered: true,
    wanted: Wanted::All,
    filter: filter.map(|f| f.bind(&schema())).transpose()?,
    emit: Path::project(&schema(), vec![FieldOrdinal(0).into(), FieldOrdinal(1).into()])?,
};
let session = scandal::session::new_scan_session();
let scan = Scan::open(Arc::new(root), query, Config::new(session.clone()))?;
let mut worker = scan.worker();
loop {
    match worker.step(|| 0)? {
        Progress::Idle => while let Some(read) = scan.next_read(0) {
            let s = read.span();
            let range = s.offset as usize..s.offset as usize + s.len as usize;
            read.complete(0, Ok(ByteBuffer::copy_from(&data[range])));
        },
        Progress::Output(batch) => { total_rows += batch.array.execute::<StructArray>(&mut ctx)?.len(); }
        Progress::Continue => {}
        Progress::Done => break,
    }
}
```

`Query` selects projected columns (`FieldOrdinal(0)` and `FieldOrdinal(1)`), the optional filter, and `Wanted::All` (every matching row). A *worker* is one host thread driving the scan; `worker.step` runs one turn. It emits a *batch* (rows handed to the host at once), finishes, asks you to step again with `Progress::Continue`, or returns [`Progress::Idle`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) when no work is ready. `scan.next_read` pulls each queued read and `read.complete` returns the bytes. The `0` arguments stand in for a nanosecond clock real hosts pass so ScanDAL can measure storage speed. Run [`scandal::audit::file`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/audit/mod.rs) (feature `audit`) on your opening cell to check types, row counts, and retained bytes eagerly.

Run Step 1 and print [`Stats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) from `scan.stats()`:

```sh
cargo run --bin step1
```

```text
audit: 80000 rows ok
full scan: rows=80000 reads=5 bytes_read=1440165/1440165 values_tested=0 zones_stats=0 zones_dict=0 pages_decoded=8
id >= 65000: rows=15000 reads=6 bytes_read=840167/1440165 values_tested=80000 zones_stats=0 zones_dict=0 pages_decoded=5
status = 'refunded': rows=1 reads=6 bytes_read=1120165/1440165 values_tested=80000 zones_stats=0 zones_dict=0 pages_decoded=5
```

Here `pages_decoded` counts decoded *pages* (Parquet's word for the smallest piece of a column decoded on its own; `.tiny` currently has one page per column per group, so 8 for the full scan). `zones_stats` and `zones_dict` count groups skipped by statistics and dictionaries, both zero so far. Even without statistics, `id >= 65000` decodes only 5 pages (four `id` pages and group 3's `status`), because ScanDAL evaluates `id` before requesting `status`. Still, `values_tested=80000` shows it read and tested every `id`.

## Step 2: Add per-group minimum and maximum statistics

To skip groups that cannot match `id >= 65000`, store `id_min` and `id_max` in each footer record and attach them as a [`ZoneTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) (per-group statistics for one column). Statistics are *facts* about stored values; ScanDAL judges each *condition* (one part of the filter joined by `AND`) against those facts to produce *evidence* (`in`, `out`, or `maybe`) in its [evidence lattice](../internals/evidence.md).

Replace the trailing `Plan::concat(schema(), parts)` in `build_plan`:

```rust
let plan = Plan::concat(schema(), parts)?;
let Shape::Concat { row_ends, .. } = plan.shape() else {
    unreachable!()
};
let mins = PrimitiveArray::from_iter(groups.iter().map(|g| g.id_min)).into_array();
let maxs = PrimitiveArray::from_iter(groups.iter().map(|g| g.id_max)).into_array();
let zones = ZoneTable::try_new(
    DType::Primitive(PType::I64, NonNullable),
    Arc::clone(row_ends),
    ZoneColumns {
        min: Some(mins),
        upper: Some(InclusiveUpper(maxs)),
        min_exact: Some(Mask::new_true(groups.len())),
        max_exact: Some(Mask::new_true(groups.len())),
        ..Default::default()
    },
    &mut ExecutionCtx::new(scandal::session::new_scan_session()),
)?;
let zones = Cell::ready(zones);
Ok(plan.with_field_zones(move |path| {
    matches!(path, [field] if field.0 == 0).then(|| zones.clone())
}))
```

[`ZoneColumns`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) holds one array entry per group, aligned to `row_ends` (`[20_000, 40_000, 60_000, 80_000]`). [`InclusiveUpper`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) promises every non-null, non-NaN value is at most that bound; set `min_exact` and `max_exact` only when the bound occurs in the group (needed for metadata `MIN`/`MAX` aggregates, optional for pruning). `Cell::ready` wraps the already-parsed bounds with no extra read, and `with_field_zones` binds them to field `0` (`id`). Leave this out and `zones_stats` stays `0`; record a wrong bound and ScanDAL returns wrong results (`audit::file` checks these bounds and exactness flags against decoded rows).

Run Step 2:

```sh
cargo run --bin step2
```

```text
audit: 80000 rows ok
id >= 65000: rows=15000 reads=3 bytes_read=360231/1440229 values_tested=20000 zones_stats=3 zones_dict=0 pages_decoded=2
status = 'refunded': rows=1 reads=6 bytes_read=1120229/1440229 values_tested=80000 zones_stats=0 zones_dict=0 pages_decoded=5
```

On `id >= 65000`, `zones_stats` jumps to `3` (groups 0, 1, and 2 are ruled `out`), `values_tested` falls from `80,000` to `20,000`, and `bytes_read` drops from `840,167` to `360,231`. On `status = 'refunded'`, all four string columns are still read.

## Step 3: Dictionary-encode the string column

Repeating four short strings across 80,000 rows wastes storage and makes the filter compare 80,000 strings. Store each group's distinct strings once as a dictionary (written just before the footer so the initial tail read carries them) and store one `u16` code per row, then pair both subplans with [`ColumnPlan::dict`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/dict.rs).

Replace the `statuses` column in `build_plan`:

```rust
let entries = ColumnPlan::array(
    g.dict_len,
    DType::Utf8(NonNullable),
    span(object, file_len, g.dict)?,
    |b| decode_strings(b),
);
let codes = ColumnPlan::array(
    rows,
    DType::Primitive(PType::U16, NonNullable),
    span(object, file_len, g.codes)?,
    move |b| decode_u16(b, rows),
);
let statuses = ColumnPlan::dict(Arc::new(codes), Arc::new(entries))?;
```

Exposing the dictionary and integer codes separately lets ScanDAL evaluate a condition that cannot error, such as `status = 'refunded'`, once per dictionary entry instead of once per row. Groups 0, 1, and 3 hold only `["paid", "shipped", "pending"]`, so judging their dictionaries yields `out` without decoding their codes. The tail already holds every dictionary and group 3's codes. Omit `holding_bytes` or pack each dictionary directly against its codes, and ScanDAL either issues extra reads or coalesces the dictionary with its codes instead of skipping them.

Run Step 3:

```sh
cargo run --bin step3
```

```text
audit: 80000 rows ok
status = 'refunded': rows=1 reads=3 bytes_read=265535/800460 values_tested=20000 zones_stats=0 zones_dict=3 pages_decoded=2
id >= 65000: rows=15000 reads=2 bytes_read=200460/800460 values_tested=20000 zones_stats=3 zones_dict=0 pages_decoded=2
```

`zones_dict=3` shows that three groups were ruled `out` from their dictionaries alone. Bytes read on `status = 'refunded'` drop from `1,120,229` to `265,535`: the `65,535`-byte tail (footer plus all four dictionaries), group 2's `40,000`-byte codes, and group 2's `160,000`-byte `id` column. `values_tested=20000` counts group 2's integer code checks after testing its four dictionary entries once.

## Step 4: Offer a finer layout within a group

On `status = 'refunded'`, only row 500 of group 2 survives, yet projecting `id` still read all `160,000` bytes of group 2's `id` column. Expose a finer layout of 1,000-row pages (`PAGE_ROWS = 1_000`) alongside the whole-group leaf as a *refinement* using [`with_refine`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs).

Add `id_column` and call it in `build_plan`:

```rust
fn id_column(object: u32, file_len: u64, rows: u64, range: Range) -> VortexResult<ColumnPlan> {
    vortex_ensure!(rows.checked_mul(8) == Some(range.len), "wrong i64 byte length");
    let i64_ty = DType::Primitive(PType::I64, NonNullable);
    let whole = ColumnPlan::array(
        rows,
        i64_ty.clone(),
        span(object, file_len, range)?,
        move |b| decode_i64(b, rows),
    );
    if rows <= PAGE_ROWS {
        return Ok(whole);
    }
    let pages = rows.div_ceil(PAGE_ROWS);
    let row_ends: Arc<[u64]> = (1..=pages).map(|p| (p * PAGE_ROWS).min(rows)).collect();
    let ends = Arc::clone(&row_ends);
    let fine = ColumnPlan::lazy(i64_ty.clone(), row_ends, move |i| {
        let start = if i == 0 { 0 } else { ends[i - 1] };
        let len = ends[i] - start;
        let page = Range { off: range.off + start * 8, len: len * 8 };
        Ok(Arc::new(ColumnPlan::array(
            len,
            i64_ty.clone(),
            span(object, file_len, page)?,
            move |b| decode_i64(b, len),
        )))
    })?;
    whole.with_refine(Cell::ready(Arc::new(fine)))
}
```

`whole` decodes all 20,000 rows together. [`ColumnPlan::lazy`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) declares twenty 1,000-row (`8,000`-byte) pages without building plans for pages never visited. Because `i64` values are fixed-width, the refinement uses `Cell::ready`; for variable-length pages, parse an on-disk page index in `Cell::read` instead (as `scandal-tablet` does for `price`). Exposing both layouts lets [the cost model](../internals/cost.md) pick the cheaper one per query. Exposing only fine pages forces a full scan to decode 20 pages per group instead of 1; exposing only `whole` forces a one-row lookup to read all `160,000` bytes.

Run Step 4 (printing each read's byte range):

```sh
cargo run --bin step4
```

```text
audit: 80000 rows ok
full scan: rows=80000 reads=5 bytes_read=800460/800460 values_tested=0 zones_stats=0 zones_dict=0 pages_decoded=8
  spans: [734925..800460, 0..200000, 200000..400000, 400000..600000, 600000..734925]
status = 'refunded': rows=1 reads=3 bytes_read=113535/800460 values_tested=20000 zones_stats=0 zones_dict=3 pages_decoded=2
  spans: [734925..800460, 560000..600000, 400000..408000]
```

On the full scan, ScanDAL declines the refinement (`pages_decoded=8`, whole groups read). On `status = 'refunded'`, it takes the refinement and reads only the tail (`734925..800460`), group 2's codes (`560000..600000`), and page 0 of group 2's `id` (`400000..408000`, `8,000` bytes), dropping `bytes_read` from `265,535` to `113,535`.

## Step 5: Register the format for DataFusion and DuckDB

To query `.tiny` files by SQL name without writing host-specific code, implement [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) and add `Tiny` to a [`Formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) registry.

Implement `FileFormat`:

```rust
#[derive(Debug, Clone, Copy)]
struct Tiny;

impl FileFormat for Tiny {
    fn name(&self) -> &str {
        "tiny"
    }
    fn extensions(&self) -> &[&str] {
        &["tiny"]
    }
    fn open(&self, tail: Span, _session: &VortexSession) -> Cell<Arc<Plan>> {
        open_file(tail)
    }
}
```

Use a multi-threaded Tokio runtime for the SQL call. Pass `Formats::new().file(Tiny)` (or `scandal_formats::defaults().file(Tiny)` to include built-in readers) to the DataFusion adapter via [`register_table_functions_with`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/sources.rs):

```rust
let ctx = SessionContext::new();
let formats = Formats::new().file(Tiny);
register_table_functions_with(&ctx, formats)?;

let sql = format!(
    "SELECT id, status FROM scandal_tiny('{}') WHERE status = 'refunded'",
    path.display()
);
ctx.sql(&sql).await?.show().await?;
```

The DuckDB adapter takes the same `Formats` value through [`register_formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/registration.rs):

```rust
db.register_formats(scandal::session::new_scan_session(), Formats::new().file(Tiny))?;
```

Both adapters run `Formats::validate` and `Formats::functions` on registration. Naming the format `"tiny"` registers `scandal_tiny` (plus a `SCANDAL_TINY` table factory in [DataFusion](../engines/datafusion.md), and the revision and row-position helpers described in [DuckDB](../engines/duckdb.md)). If a *table format* (such as Iceberg or Lance) shares the name, the file function becomes `scandal_<name>_file`. Registration rejects empty names, duplicate names within each kind of format, and extensions with a dot (`".tiny"`) or slash.

Run Step 5:

```sh
cargo run --features datafusion --bin step5
```

```text
+-------+----------+
| id    | status   |
+-------+----------+
| 40500 | refunded |
+-------+----------+
```

## What else a format can offer

A minimal reader needs only `FileFormat`, a footer `Cell`, `Plan::group`, `Plan::concat`, and `ColumnPlan::array`. Everything else is optional and declared on the same plan tree:

| Capability | API | Existing reader |
| --- | --- | --- |
| Bloom filters | `Plan::with_membership`, [`Membership`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs), `ZoneTable::with_membership` (equality and `IN` exclusion) | [`scandal-parquet/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/file.rs), [`scandal-parquet/src/bloom/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/bloom/mod.rs) |
| Deletes | `Plan::deletes` (`true` = deleted, opposite of `ColumnPlan::nullable`; addresses stay fixed) | [`scandal-tablet/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/lib.rs), [`scandal-lance-table/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-lance-table/src/lib.rs) |
| Nested columns | `Plan::structure`, `ColumnPlan::list`, `ColumnPlan::nullable` | [`scandal-tablet/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/lib.rs), [`scandal-parquet/src/nested/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/nested/mod.rs), [`scandal-vortex/src/column.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/column.rs) |
| Sorted columns | `Plan::with_order`, [`Order`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs), `SortKey` (row arrangement for range narrowing and Top-N; never evidence) | [`scandal-parquet/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/file.rs), [`scandal-vortex/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/file.rs) |
| Metadata aggregates | `ZoneColumns` (`sum`, `min_exact`, `max_exact`, `null_count`, `nan_count`, `distinct_count`), `FileFormat::dense` ([Aggregates](../internals/aggregates.md)) | [`scandal-vortex/src/stats/zone_table.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex/src/stats/zone_table.rs), [`scandal-parquet/src/stats.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/stats.rs) |
| Selective decoders | [`Codec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs), `Cuts::Anywhere` (decode selected rows or share parses) | [`scandal-tablet/src/fixed.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/fixed.rs), [`scandal-tablet/src/price.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/price.rs) |
| Sidecar row indexes | `Plan::with_index`, [`Index`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/index.rs) (candidate row sets per condition) | [`scandal/src/plan/index.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/index.rs) |
| Sharing and options | `Plan::holding`, `Cell::keyed`, `FileFormat` (`options`, `bind`, `check`, `trailer`, `alignment`), [Table formats](table-format.md) | [`scandal/src/format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs), [`scandal/src/plan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) |

Every reader must uphold four invariants that ScanDAL trusts at query time:

- Callbacks stay pure and synchronous: no reads, blocking locks across waits, thread spawns, or clock reads.
- Co-needed byte ranges inside one recipe are disjoint on one object; share common bytes through a `Cell` (`with_refine` alternatives may overlap).
- Byte ranges, row counts, data types, and boolean polarities are exact; bounds-check every `Span` and use checked row-count arithmetic.
- Facts are sound: `min` may round down and `InclusiveUpper` may round up, `min_exact`/`max_exact` require attainment, `sum` is exact without overflow or rounding, and `Membership::excludes` returns `true` only when no match can exist.

## Going further

A [`Codec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) decodes selected values straight into the output with [`Destination`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/destination/mod.rs). When the scan asks for a page to test or to project, the codec can return the page as it is encoded instead, as a Vortex array type of the format's own. The kernels that you register for that type then filter, compare and look up values without decoding the page first. If its pages hold dictionary codes, declare the type with [`register_index_page`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/session.rs), so that ScanDAL joins the codes to the dictionary without unpacking them. [`ParquetPage`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/pages/vortex_page/mod.rs) is the example to follow.

Under nullable structs, a child [`ZoneTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) excludes ancestor nulls unless you call `ZoneTable::including_parent_nulls` (as in Parquet). If a nullable struct's validity is repeated across descendant streams, pass those relative paths to [`ColumnPlan::struct_flags`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/file.rs) so ScanDAL reads flags from a projected child.

Run `scandal::audit::file` and the shared partial-selection harness `shares::check` on your fixtures; see [Test a format or an engine](testing.md).
