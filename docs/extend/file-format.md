# Add a file format

To add a file format to ScanDAL, you write a footer parser and column decoders. The parser turns a file tail into a [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table.") of `Plan::group` nodes joined by `Plan::concat`, with one `ColumnPlan::array` decoder per column. ScanDAL schedules the reads, evaluates filters, prunes groups, and runs decoders across workers. To query the format from SQL, you implement `FileFormat` with `name`, `extensions`, and `open`, then register it in each host you use.

The finished crate lives in [`examples/file-format`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format). `fixture.rs` writes sample files and parses footer words, and `lib.rs` drives a single-thread scan loop. The remaining files hold the format code below.

The `plain` binary calls `Layout::Plain.open_file` directly without implementing `FileFormat`. Run it from a clone of the repository:

```sh
cargo run -p tutorial-file-format --bin plain
```

```text
audit: 80000 rows ok
full scan: rows=80000 reads=5 bytes_read=1440165/1440165 values_tested=0 zones_stats=0 zones_dict=0 pages_decoded=8
id >= 65000: rows=15000 reads=6 bytes_read=840167/1440165 values_tested=80000 zones_stats=0 zones_dict=0 pages_decoded=5
status = 'refunded': rows=1 reads=6 bytes_read=1120165/1440165 values_tested=80000 zones_stats=0 zones_dict=0 pages_decoded=5
```

The audit verifies all 80,000 rows, and the filtered scans already skip columns in groups that fail the filter.

The `.tiny` format stores non-nullable `id: i64` and `status: Utf8` in four row groups of 20,000 rows. `id` runs from `0` to `79,999`, and `"refunded"` appears once at `id = 40,500` in group 2.

```text
[ group 0: id (i64×20k), status ] ... [ group 3: id, status ]
[ optional dictionaries ] [ footer: per-group offsets & lengths ]
[ trailer: footer_len (u32 LE), b"TINY" ]
```

Each tutorial layout writes a different footer record width. `Plain` uses five 64-bit words per group, `Statistics` uses seven, and `Dictionary` and `Paged` use ten. All four share the `b"TINY"` magic with no version tag, so a reader must match the layout that wrote the file.

## Open a file

`Layout::open_file` returns a [cell](../reference/glossary.md#cell "A part of a plan that may still have to be read. Until then it names the bytes it needs and the function that turns them into a value.") rather than reading bytes itself. Deferring the parse lets ScanDAL decide when to open the file, schedule its read alongside other files, and share or cache the result.

In [`reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/reader.rs):

```rust
impl Layout {
    pub fn open_file(self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        let object = tail.object;
        let file_len = tail.offset + u64::from(tail.len);
        let file = File {
            object,
            len: file_len,
            session: session.clone(),
        };
        Cell::read((tail, None::<Span>), move |(tail, prefix)| {
            // ...
            // A large footer needs only the prefix missing from the tail.
            let footer = if size <= end {
                self.parse_footer(&tail[end - size..end])?
            } else if let Some(prefix) = prefix {
                self.parse_footer(&[&prefix[..], &tail[..end]].concat())?
            } else {
                return Ok(Step::More(Span {
                    object,
                    offset,
                    len: u32::try_from(size - end)?,
                }));
            };
            let plan = self.build_plan(&file, footer)?.holding_bytes(
                object,
                file_len - tail.len() as u64,
                tail.clone(),
            );
            Ok(Step::Ready(Arc::new(plan), size.saturating_add(tail.len())))
        })
    }
}
```

The omitted lines validate the 8-byte trailer, compute `end` before it, and read the footer `size` and start `offset`.

A `Span` names a byte range on one numbered file: an object id, a `u64` offset, and a `u32` length. This example passes `Span::trailer`, which supplies up to `Span::TRAILER_BYTES` (65,535 bytes) at the end of the file. On object storage, `Span::first` may supply the entire file even above 65,535 bytes.

`Cell::read` pairs input requests with a closure returning a `Step`. The second tuple slot, `None::<Span>`, reserves one follow-up read. When the footer plus the 8-byte trailer exceeds the supplied `tail`, returning `Step::More` fetches only the missing prefix and runs the closure again with both buffers.

All byte spans requested together by one `Cell` or leaf must be disjoint on the same object. Alternative plans, such as a refinement, may overlap.

Passing `file_len - tail.len() as u64` to `Plan::holding_bytes` records where `tail` starts in the file. Later reads inside that range reuse those bytes, and overlapping reads are trimmed at that offset. The second argument to `Step::Ready`, `size.saturating_add(tail.len())`, reports the resident bytes of the parsed footer and retained tail for the scan's [memory](../internals/memory.md) budget.

## Describe rows and columns

Every `Plan` carries a Vortex `DType` struct schema. `Layout::open_file` calls `Layout::build_plan`, which dispatches to a plan builder on `File` for the active layout.

In [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/lib.rs):

```rust
fn schema() -> DType {
    DType::Struct(
        StructFields::new(
            ["id", "status"].into(),
            vec![
                DType::Primitive(PType::I64, NonNullable),
                DType::Utf8(NonNullable),
            ],
        ),
        NonNullable,
    )
}

// ...

impl Layout {
    fn build_plan(self, file: &File, footer: fixture::Footer) -> VortexResult<Plan> {
        match self {
            Self::Plain => file.plain_plan(footer.groups),
            Self::Statistics => file.statistics_plan(footer),
            Self::Dictionary => file.dictionary_plan(footer),
            Self::Paged => file.paged_plan(footer),
        }
    }
}
```

For `Plain`, `File::plain_plan` calls `File::groups` with `File::ids` and `File::statuses`.

In [`reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/reader.rs):

```rust
impl File {
    pub(crate) fn plain_plan(&self, groups: Vec<Group>) -> VortexResult<Plan> {
        self.groups(groups, Self::ids, Self::statuses)
    }

    pub(crate) fn ids(&self, group: &Group) -> VortexResult<ColumnPlan> {
        self.id_range(group.rows, group.ids)
    }

    pub(crate) fn statuses(&self, group: &Group) -> VortexResult<ColumnPlan> {
        self.strings(group.rows, group.statuses)
    }

    pub(crate) fn groups(
        &self,
        groups: Vec<Group>,
        ids: impl Fn(&Self, &Group) -> VortexResult<ColumnPlan>,
        statuses: impl Fn(&Self, &Group) -> VortexResult<ColumnPlan>,
    ) -> VortexResult<Plan> {
        let mut parts = Vec::new();
        for group in groups {
            let columns = Children::resident(vec![
                Arc::new(ids(self, &group)?),
                Arc::new(statuses(self, &group)?),
            ]);
            parts.push(Arc::new(Plan::group(group.rows, schema(), columns)?));
        }
        Plan::concat(schema(), parts)
    }

    pub(crate) fn id_range(&self, rows: u64, range: Range) -> VortexResult<ColumnPlan> {
        vortex_ensure!(
            rows.checked_mul(8) == Some(range.len),
            "wrong i64 byte length"
        );
        let allocator = self.session.allocator();
        Ok(ColumnPlan::array(
            rows,
            DType::Primitive(PType::I64, NonNullable),
            self.span(range)?,
            move |bytes| decode_i64(bytes, allocator.clone()),
        ))
    }

    pub(crate) fn strings(&self, rows: u64, range: Range) -> VortexResult<ColumnPlan> {
        let allocator = self.session.allocator();
        Ok(ColumnPlan::array(
            rows,
            DType::Utf8(NonNullable),
            self.span(range)?,
            move |bytes| decode_strings(bytes, allocator.clone()),
        ))
    }
}
```

`Children::resident` hands `Plan::group` the two column plans in the field order of `schema()`, with `id` at slot 0 and `status` at slot 1 ([Plans](../internals/plans.md)). Each column plan must cover `group.rows` rows.

`ColumnPlan::array` declares a leaf that decodes one byte range into an array for the group. `Plan::concat` joins the groups and records cumulative row ends. `self.session.allocator()` comes from `vortex_array::memory::MemorySessionExt` and returns the session's `BufferAllocatorRef`.

ScanDAL does not know file lengths and trusts every `Span` you build. Check every range against the file length before constructing one, as `File::span` does.

In [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/lib.rs):

```rust
impl File {
    fn span(&self, r: Range) -> VortexResult<Span> {
        vortex_ensure!(
            r.off <= self.len && r.len <= self.len - r.off,
            "range past end of file"
        );
        Ok(Span {
            object: self.object,
            offset: r.off,
            len: u32::try_from(r.len)?,
        })
    }
}
```

Checking `r.off <= self.len` and `r.len <= self.len - r.off` keeps ranges in bounds without overflowing `u64`. Only `len` must fit in `u32`, because `Span::offset` is a `u64` and accepts offsets past 4 GiB. Use checked arithmetic for row counts and byte lengths, as `id_range` does with `rows.checked_mul(8)`.

## Write the column decoders

A leaf closure decodes raw bytes into a Vortex `ArrayRef`, a type-erased column array.

In [`reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/reader.rs):

```rust
fn decode_i64(bytes: &[u8], allocator: BufferAllocatorRef) -> VortexResult<ArrayRef> {
    vortex_ensure!(bytes.len().is_multiple_of(8), "truncated id");
    let mut values = BufferMut::with_capacity_in(bytes.len() / 8, allocator);
    for chunk in bytes.as_chunks::<8>().0 {
        values.push(i64::from_le_bytes(*chunk));
    }
    Ok(PrimitiveArray::new(values.freeze(), Validity::NonNullable).into_array())
}

fn decode_strings(mut bytes: &[u8], allocator: BufferAllocatorRef) -> VortexResult<ArrayRef> {
    let mut out = VarBinViewBuilder::with_capacity_in(DType::Utf8(NonNullable), 0, allocator);
    while !bytes.is_empty() {
        let (len, rest) = bytes
            .split_first_chunk::<4>()
            .ok_or_else(|| vortex_err!("truncated string length"))?;
        let n = u32::from_le_bytes(*len) as usize;
        vortex_ensure!(rest.len() >= n, "truncated string body");
        let s = std::str::from_utf8(&rest[..n]).map_err(|e| vortex_err!("{e}"))?;
        out.append_value(s);
        bytes = &rest[n..];
    }
    Ok(out.finish())
}
```

ScanDAL checks each returned array's length and `DType` against the leaf declaration and fails the scan on a mismatch.

Decoders run only for columns and groups that survive projection and pruning. ScanDAL may call them concurrently on any worker thread, and may decode a leaf again if memory pressure discards a speculative result. Every decoder, cell parser, and lazy child builder must therefore be synchronous and repeatable. Never perform I/O, block on a lock across waits, spawn threads, or read clocks inside them.

Both decoders allocate through the `BufferAllocatorRef` returned by `self.session.allocator()` ([Decoding](../internals/decoding.md)). The session supplies the allocator, so accounting and buffer pooling depend on the allocator installed on it. `new_scan_session` installs a default buffer pool.

## Audit and scan the plain reader

Check `open_file` eagerly with `scandal::audit::file`, enabled by the `audit` feature on `scandal`. It opens the file cell and walks the plan, checking held cells, decoded nodes, zone sources, and refinements. It returns all visible rows as an `ArrayRef`.

In [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/lib.rs):

```rust
let data = self.sample()?;
let session = new_scan_session();
let tail = Span::trailer(0, data.len() as u64);
let audited = scandal::audit::file(self.open_file(tail, &session), &data, &session)?;
assert_eq!(audited.len(), 80_000);
println!("audit: {} rows ok", audited.len());

// ...

pub fn plan(self, size: u64, session: &VortexSession) -> Arc<Plan> {
    let footer = self.open_file(Span::trailer(0, size), session);
    Arc::new(Plan::unopened(u64::MAX, schema(), footer))
}
```

Because the audit returns rows rather than a reusable plan, `Layout::plan` builds a fresh opening cell for `Scan`. It wraps that cell in `Plan::unopened` with `schema()` and an upper row bound of `u64::MAX`. `Layout::scan` passes that root plan to `Scan::open`, drives a single-thread loop over `worker.step` and `scan.next_read`, and prints `scan.stats()`.

In the `plain` output at the top of this page, the full scan decodes 8 pages across four two-column groups. That takes 5 reads: the tail read plus one read per group. On `id >= 65000`, ScanDAL reads and tests `id` first even without statistics. Because `status` sits between the `id` ranges on disk, it issues four separate `id` reads after the tail, then a sixth read for group 3's surviving `status` range.

That cuts `pages_decoded` from 8 to 5 and `bytes_read` from `1,440,165` to `840,167`, while `reads` rises from 5 to 6. Fewer decoded pages can mean more reads. Without statistics, `values_tested=80000` shows every `id` was still tested.

## Add per-group statistics

The `Statistics` layout stores `(id_min, id_max)` per group in the footer. Attaching those [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") as a `ZoneTable` lets ScanDAL skip groups that cannot match a filter before reading value pages ([The evidence lattice](../internals/evidence.md)).

In [`statistics.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/statistics.rs):

```rust
impl File {
    pub(crate) fn statistics_plan(&self, footer: Footer) -> VortexResult<Plan> {
        let Footer { groups, bounds } = footer;
        let plan = self.groups(groups, Self::ids, Self::statuses)?;
        self.with_statistics(plan, &bounds)
    }

    pub(crate) fn with_statistics(&self, plan: Plan, bounds: &[(i64, i64)]) -> VortexResult<Plan> {
        let Shape::Concat { row_ends, .. } = plan.shape() else {
            unreachable!()
        };
        let mins = PrimitiveArray::from_iter(bounds.iter().map(|g| g.0)).into_array();
        let maxs = PrimitiveArray::from_iter(bounds.iter().map(|g| g.1)).into_array();
        let zones = ZoneTable::try_new(
            DType::Primitive(PType::I64, NonNullable),
            Arc::clone(row_ends),
            ZoneColumns {
                min: Some(mins),
                upper: Some(InclusiveUpper(maxs)),
                min_exact: Some(Mask::new_true(bounds.len())),
                max_exact: Some(Mask::new_true(bounds.len())),
                ..Default::default()
            },
            &mut ExecutionCtx::new(self.session.clone()),
        )?;
        let zones = Cell::ready(zones);
        Ok(plan.with_field_zones(move |path| {
            matches!(path, [field] if field.0 == 0).then(|| zones.clone())
        }))
    }
}
```

`ZoneTable` holds one column's bounds across row ranges matching `row_ends` from `Shape::Concat` (`[20_000, 40_000, 60_000, 80_000]`). `Cell::ready` wraps the table with no extra read. `Plan::with_field_zones` binds it to field `0`, which is `id`, the first field in `schema()`.

`ZoneColumns` takes one bound per group, and `InclusiveUpper` promises that every value in a group is at most that upper bound. ScanDAL trusts these bounds without rechecking them per scan. A lower bound above an actual value, or an upper bound below one, can drop matching rows.

`min_exact` and `max_exact` take a Vortex `Mask` promising that each bound occurs in its group, which enables metadata `MIN` and `MAX` ([Aggregates](../internals/aggregates.md)). Setting a bit for an unattained bound can return a wrong extremum. Clearing a bit withholds that promise.

If a format also publishes per-zone totals in `sum`, each non-null entry promises a complete total in its accumulator type, neither approximate nor overflowed. Ordinary `f64` rounding is allowed for floating-point totals. A published floating-point sum promises NaN propagation by default, so set `sum_skips_nans` when the writer skipped NaNs. Omit the sum if that policy is unknown and NaNs are possible.

```sh
cargo run -p tutorial-file-format --bin statistics
```

```text
audit: 80000 rows ok
id >= 65000: rows=15000 reads=3 bytes_read=360231/1440229 values_tested=20000 zones_stats=3 zones_dict=0 pages_decoded=2
status = 'refunded': rows=1 reads=6 bytes_read=1120229/1440229 values_tested=80000 zones_stats=0 zones_dict=0 pages_decoded=5
```

On `id >= 65000`, `zones_stats=3` rules groups 0 through 2 out before any data read. Only group 3 is read and tested, cutting `reads` from 6 to 3, `pages_decoded` from 5 to 2, and `values_tested` from `80,000` to `20,000`.

## Expose dictionaries instead of expanding them

If your decoder expands dictionary codes into plain strings itself, ScanDAL must read and decode every code before evaluating a filter. Supplying the entries and integer codes as two separate `ColumnPlan`s lets ScanDAL test the small dictionary first and skip the code page whenever no entry matches ([Staying encoded](../internals/encoded.md)).

The `Dictionary` layout puts each group's distinct strings right before the footer, inside the tail read, and stores `u16` codes in the group body.

In [`dictionary.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/dictionary.rs):

```rust
impl File {
    pub(crate) fn dictionary_plan(&self, footer: Footer) -> VortexResult<Plan> {
        let Footer { groups, bounds } = footer;
        let plan = self.groups(groups, Self::ids, Self::dictionary)?;
        self.with_statistics(plan, &bounds)
    }

    pub(crate) fn dictionary(&self, group: &Group) -> VortexResult<ColumnPlan> {
        let (dict, count) = group
            .dictionary
            .ok_or_else(|| vortex_err!("missing dictionary"))?;
        let rows = group.rows;
        let codes = group.statuses;
        let entries = self.strings(count, dict)?;
        vortex_ensure!(
            rows.checked_mul(2) == Some(codes.len),
            "wrong u16 byte length"
        );
        let allocator = self.session.allocator();
        let codes = ColumnPlan::array(
            rows,
            DType::Primitive(PType::U16, NonNullable),
            self.span(codes)?,
            move |bytes| {
                let mut values = BufferMut::with_capacity_in(bytes.len() / 2, allocator.clone());
                for chunk in bytes.as_chunks::<2>().0 {
                    values.push(u16::from_le_bytes(*chunk));
                }
                Ok(PrimitiveArray::new(values.freeze(), Validity::NonNullable).into_array())
            },
        );
        ColumnPlan::dict(Arc::new(codes), Arc::new(entries))
    }
}
```

When building the plan, `ColumnPlan::dict` checks that codes are integers and entries are not structs. It compiles `entries` into a shared cell held on the dictionary node. Later, when ScanDAL binds decoded codes to those entries, it checks that every code indexes `0..entries.len()`. Because the dictionaries sit in the retained tail, `holding_bytes` serves all four without another read.

```sh
cargo run -p tutorial-file-format --bin dictionary
```

```text
audit: 80000 rows ok
status = 'refunded': rows=1 reads=3 bytes_read=265535/800460 values_tested=20000 zones_stats=0 zones_dict=3 pages_decoded=2
id >= 65000: rows=15000 reads=2 bytes_read=200460/800460 values_tested=20000 zones_stats=3 zones_dict=0 pages_decoded=2
```

Storing `u16` codes shrinks the file from `1,440,229` to `800,460` bytes. Each group has its own dictionary: groups 0, 1, and 3 each hold three entries without `"refunded"`, and group 2 holds four entries including it.

On `status = 'refunded'`, `zones_dict=3` rejects groups 0, 1, and 3 without reading their codes. ScanDAL reads only the `65,535`-byte tail, group 2's `40,000`-byte codes, and group 2's `160,000`-byte `id`, for `265,535` bytes total. The printed `values_tested=20000` counts exact tests on group 2's codes, not the string comparisons across dictionaries.

## Offer pages as a finer layout

Expose every equivalent layout your format supports as a [refinement](../reference/glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index.") whenever one is available. ScanDAL's [cost model](../internals/cost.md) then chooses between coarse and fine layouts per query from surviving rows and measured storage speed.

`Paged` keeps the same file format as `Dictionary` and slices each `id` group into `PAGE_ROWS = 1_000`-row pages.

In [`pages.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/pages.rs):

```rust
impl File {
    pub(crate) fn paged_plan(&self, footer: Footer) -> VortexResult<Plan> {
        let Footer { groups, bounds } = footer;
        let plan = self.groups(groups, Self::paged_ids, Self::dictionary)?;
        self.with_statistics(plan, &bounds)
    }

    fn paged_ids(&self, group: &Group) -> VortexResult<ColumnPlan> {
        let whole = self.ids(group)?;
        let rows = group.rows;
        let range = group.ids;
        if rows <= PAGE_ROWS {
            return Ok(whole);
        }
        let pages = rows.div_ceil(PAGE_ROWS);
        let row_ends: Arc<[u64]> = (1..=pages).map(|p| (p * PAGE_ROWS).min(rows)).collect();
        let file = self.clone();
        let fine = ColumnPlan::lazy(
            DType::Primitive(PType::I64, NonNullable),
            row_ends,
            move |i| {
                let start = i as u64 * PAGE_ROWS;
                let len = PAGE_ROWS.min(rows - start);
                let page = Range {
                    off: range.off + start * 8,
                    len: len * 8,
                };
                Ok(Arc::new(file.id_range(len, page)?))
            },
        )?;
        whole.with_refine(Cell::ready(Arc::new(fine)))
    }
}
```

`ColumnPlan::lazy` declares page row ends without building child plans until visited, and `ColumnPlan::with_refine` attaches the finer layout as a `Cell`. A refinement must decode to the exact same values and row addresses as its coarse plan. ScanDAL trusts that equivalence at query time and switches layouts per query.

```sh
cargo run -p tutorial-file-format --bin pages
```

```text
audit: 80000 rows ok
full scan: rows=80000 reads=5 bytes_read=800460/800460 values_tested=0 zones_stats=0 zones_dict=0 pages_decoded=8
  spans: [734925..800460, 0..200000, 200000..400000, 400000..600000, 600000..734925]
status = 'refunded': rows=1 reads=3 bytes_read=113535/800460 values_tested=20000 zones_stats=0 zones_dict=3 pages_decoded=2
  spans: [734925..800460, 560000..600000, 400000..408000]
```

On the full scan, ScanDAL declines the refinement. `pages_decoded` stays 8 and each group is read whole, with group 3 trimmed at `734925` where the retained tail starts. On `status = 'refunded'`, only row 500 of group 2 survives. ScanDAL takes the refinement and reads only page 0 of group 2's `id` (`400000..408000`, 8,000 bytes). That drops `bytes_read` from `265,535` to `113,535`.

## Query it from SQL

Implement `FileFormat` to expose a reader by name and extension. Here `Tiny` wraps `Layout::Paged.open_file`, which reads ten-word footer records. Do not point it at a `Layout::Plain` or `Layout::Statistics` file, because the shared `b"TINY"` magic does not distinguish their shorter footers.

In [`sql.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/bin/sql.rs):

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
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        Layout::Paged.open_file(tail, session)
    }
}
```

Collect readers into a `Formats` registry with `Formats::new().file(Tiny)`. Use `scandal_formats::defaults().file(Tiny)` instead if you want to keep the built-in readers. In DataFusion, `register_table_functions_with` installs `scandal_tiny(...)`. Calling that table function requires a multi-threaded Tokio runtime, which `#[tokio::main]` provides.

In [`sql.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/bin/sql.rs):

```rust
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("orders.tiny");
    std::fs::write(&path, Layout::Paged.sample()?)?;

    let state = register_rules(SessionStateBuilder::new().with_default_features()).build();
    let ctx = SessionContext::new_with_state(state);
    let formats = Formats::new().file(Tiny);
    register_table_functions_with(&ctx, formats)?;

    let sql = format!(
        "SELECT id, status FROM scandal_tiny('{}') WHERE status = 'refunded'",
        path.display().to_string().replace('\'', "''")
    );
    let batches = ctx.sql(&sql).await?.collect().await?;
    // ...
}
```

```sh
cargo run -p tutorial-file-format --features datafusion --bin sql
```

```text
+-------+----------+
| id    | status   |
+-------+----------+
| 40500 | refunded |
+-------+----------+
```

For DuckDB registration, see [DuckDB](../engines/duckdb.md). For table factory naming, name collisions, extension validation, and the full format API, see [DataFusion](../engines/datafusion.md) and [File format reference](../reference/file-format-api.md). To test partial selections, truncation, and footer corruption like [`tests/reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/tests/reader.rs), see [Test a format or an engine](testing.md).
