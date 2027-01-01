# Add a file format

To add a file format to ScanDAL, you write a footer parser and column decoders. In the plain layout, the parser turns a file tail into a [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table.") of `Plan::group` nodes joined by `Plan::concat`, with one `ColumnPlan::array` leaf per column. ScanDAL schedules reads, evaluates filters, prunes groups, and runs decoders across workers. To query the format from SQL, implement `FileFormat` and register it in each host you use.

The finished crate lives in [`examples/file-format`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format). Its `.tiny` format stores non-nullable `id: i64` and `status: Utf8` in four row groups of 20,000 rows, where `id` runs from `0` to `79,999` and `"refunded"` appears once at `id = 40,500` in group 2.

```text
[ group 0: id (i64×20k), status ] ... [ group 3: id, status ]
[ optional dictionaries ] [ footer: per-group offsets & lengths ]
[ trailer: footer_len (u32 LE), b"TINY" ]
```

Each tutorial layout writes a different footer record width. `Plain` uses five 64-bit words per group, `Statistics` uses seven, and `Dictionary` and `Paged` use ten. All four share the `b"TINY"` magic with no version tag, so a reader must match the layout that wrote the file.

Run the `plain` binary from a clone of the repository:

```sh
cargo run -p tutorial-file-format --bin plain
```

```text
audit: 80000 rows ok
full scan: rows=80000 reads=5 bytes_read=1440165/1440165 values_tested=0 zones_stats=0 zones_dict=0 pages_decoded=8
id >= 65000: rows=15000 reads=6 bytes_read=840167/1440165 values_tested=80000 zones_stats=0 zones_dict=0 pages_decoded=5
status = 'refunded': rows=1 reads=6 bytes_read=1120165/1440165 values_tested=80000 zones_stats=0 zones_dict=0 pages_decoded=5
```

`scandal::audit::file` checks plan invariants across all 80,000 rows, and even the plain layout skips `status` in groups where no `id` passes.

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

The omitted lines validate the 8-byte trailer and compute the footer `size` and `offset`. A `Span` names `(object, offset, len)` on one numbered file. This example passes `Span::trailer`, which supplies up to `Span::TRAILER_BYTES` (65,535 bytes) at the end of the file. On object storage, `Span::first` may supply the entire file.

`Cell::read` pairs input requests with a closure returning a `Step`, using `None::<Span>` to reserve one follow-up read. When the footer plus trailer exceeds `tail`, `Step::More` fetches only the missing prefix and runs the closure again with both buffers. Co-needed spans inside one `Cell` or leaf must be disjoint on the same object, whereas alternative layouts under a refinement may overlap.

`Plan::holding_bytes` records where `tail` starts so later reads inside that range reuse those bytes and overlapping reads trim at that offset. The second argument to `Step::Ready`, `size.saturating_add(tail.len())`, reports the resident weight of the parsed footer and retained tail for cross-scan cache accounting in `Store`. Because this cell is unkeyed, that weight does not reserve bytes in the scan's [memory](../internals/memory.md) budget. Read buffers carry their own charges.

## Describe rows and columns

Every `Plan` carries a non-nullable Vortex `DType::Struct` schema. For `Layout::Plain`, `open_file` calls `File::plain_plan`, which joins four `Plan::group` nodes with `Plan::concat`.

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
```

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

`Children::resident` hands `Plan::group` the column plans in the field order of `schema()`, with `id` at slot 0 and `status` at slot 1 ([Plans](../internals/plans.md)). `ColumnPlan::array` declares a leaf decoding one byte range into `rows` values, and `self.session.allocator()` retrieves the session's `BufferAllocatorRef`.

ScanDAL trusts every `Span` you construct, so validate every range against the file length and use checked arithmetic for byte lengths. In [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/lib.rs):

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

Checking `r.off <= self.len` and `r.len <= self.len - r.off` prevents `u64` overflow. `Span::offset` accepts offsets past 4 GiB, while `Span::len` must fit in `u32`.

## Write the column decoders

A leaf closure decodes raw bytes into a Vortex `ArrayRef`, a type-erased column array. In [`reader.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/reader.rs):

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

ScanDAL checks each returned array's length and `DType` against the leaf declaration and fails the scan on a mismatch. Decoders run only for columns and groups surviving projection and pruning, may run concurrently across workers, and may run again if memory pressure discards a speculative result. Every decoder, cell parser, and lazy builder must stay synchronous, repeatable, and free of I/O, blocking locks, thread spawns, and clock reads.

Both decoders allocate through `self.session.allocator()` so host accounting and buffer pooling cover output buffers ([Decoding](../internals/decoding.md)).

## Audit and scan the plain reader

Check `open_file` eagerly with `scandal::audit::file`, enabled by the `audit` feature on `scandal`. In [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/lib.rs):

```rust
let data = self.sample()?;
let session = new_scan_session();
let tail = Span::trailer(0, data.len() as u64);
let audited = scandal::audit::file(self.open_file(tail, &session), &data, &session)?;
assert_eq!(audited.len(), 80_000);
println!("audit: {} rows ok", audited.len());
```

`audit::file` checks disjoint inputs, retained bytes, decoded types and row counts, zone facts, and refinement equivalence, then returns all visible rows. It does not know what the writer intended, so compare decoded rows against an independent oracle as shown in [Test an integration](testing.md#audit-the-plan-and-check-sparse-selections).

In the `plain` output above, the full scan reads the tail plus four contiguous groups in 5 reads and decodes 8 pages. On `id >= 65000`, ScanDAL reads and tests `id` first even without statistics. Because `status` sits between the `id` ranges on disk, it issues four separate `id` reads after the tail and a sixth read for group 3's `status`. That cuts `pages_decoded` from 8 to 5 and `bytes_read` from `1,440,165` to `840,167`, at the cost of one extra read request.

## Add per-group statistics

The `Statistics` layout stores `(id_min, id_max)` per group in the footer. Attaching those [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") as a `ZoneTable` lets ScanDAL skip non-matching groups before reading value pages ([The evidence lattice](../internals/evidence.md)).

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

`ZoneTable` aligns one bound per [zone](../reference/glossary.md#zone "A run of rows that one statistic summarizes, such as a Parquet page or row group, or a Vortex zone spanning several pages.") to `row_ends` from `Shape::Concat` (`[20_000, 40_000, 60_000, 80_000]`), and `Plan::with_field_zones` binds it to field `0` (`id`). ScanDAL trusts `min` and `InclusiveUpper` without rechecking them per scan, so unsound bounds silently drop rows. Setting `min_exact` and `max_exact` certifies that each bound occurs in its group, enabling metadata `MIN` and `MAX`. For per-zone sums, null counts, and NaN rules, see [Answer aggregates from metadata](../reference/file-format-api.md#answer-aggregates-from-metadata).

Run `cargo run -p tutorial-file-format --bin statistics`: on `id >= 65000`, `zones_stats=3` rules out groups 0 through 2 before any data read, leaving only group 3 to read and test.

## Expose dictionaries instead of expanding them

Expanding dictionary codes inside a decoder forces ScanDAL to read and decode every code before filtering. Supplying entries and integer codes as separate `ColumnPlan`s lets ScanDAL test the small dictionary first and skip the code page whenever no entry matches ([Staying encoded](../internals/encoded.md)).

The `Dictionary` layout places each group's distinct strings right before the footer inside the tail read and stores `u16` codes in the group body. In [`dictionary.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/file-format/src/dictionary.rs):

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

`ColumnPlan::dict` checks that codes are integers and entries are not structs, compiles `entries` into a shared cell on the dictionary node, and checks code bounds when binding decoded codes. Because all four dictionaries sit inside the retained tail, `holding_bytes` serves them without another read.

Run `cargo run -p tutorial-file-format --bin dictionary`: storing `u16` codes shrinks the file to `800,460` bytes, and `zones_dict=3` rejects groups 0, 1, and 3 on `status = 'refunded'` without reading their codes.

## Offer pages as a finer layout

Expose every finer equivalent layout as a [refinement](../reference/glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index.") so ScanDAL's [cost model](../internals/cost.md) can pick coarse or fine per query from surviving rows and measured storage speed. `Paged` keeps the `Dictionary` file layout and slices each `id` group into `PAGE_ROWS = 1_000`-row pages.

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

`ColumnPlan::lazy` declares page row ends without building child plans until visited, and `ColumnPlan::with_refine` attaches the finer layout. A refinement must decode to the exact same values and row addresses as its coarse plan.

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

On the full scan, ScanDAL declines the refinement and reads each group whole, trimming group 3 at `734925` where the retained tail begins. On `status = 'refunded'`, only row 500 of group 2 survives, so ScanDAL takes the refinement and reads only page 0 of group 2's `id` (`400000..408000`, 8,000 bytes).

| Query | Layout | File bytes | Reads | Bytes read | Values tested | Zones pruned | Pages decoded |
| --- | --- | ---: | ---: | ---: | ---: | --- | ---: |
| `id >= 65000` | `Plain` | 1,440,165 | 6 | 840,167 | 80,000 | 0 | 5 |
| `id >= 65000` | `Statistics` | 1,440,229 | 3 | 360,231 | 20,000 | 3 stats | 2 |
| `id >= 65000` | `Dictionary` | 800,460 | 2 | 200,460 | 20,000 | 3 stats | 2 |
| `id >= 65000` | `Paged` | 800,460 | 2 | 200,460 | 20,000 | 3 stats | 2 |
| `status = 'refunded'` | `Plain` | 1,440,165 | 6 | 1,120,165 | 80,000 | 0 | 5 |
| `status = 'refunded'` | `Statistics` | 1,440,229 | 6 | 1,120,229 | 80,000 | 0 | 5 |
| `status = 'refunded'` | `Dictionary` | 800,460 | 3 | 265,535 | 20,000 | 3 dict | 2 |
| `status = 'refunded'` | `Paged` | 800,460 | 3 | 113,535 | 20,000 | 3 dict | 2 |

On `Dictionary` and `Paged`, `values_tested=20000` for `status = 'refunded'` counts code checks on group 2, not string comparisons across dictionaries.

## Query it from SQL

Implement `FileFormat` to expose a reader by name and extension. Here `Tiny` wraps `Layout::Paged.open_file`, which expects ten-word footer records. Do not point it at a `Plain` or `Statistics` file, because the shared `b"TINY"` magic does not distinguish their shorter footers.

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

Collect readers into a `Formats` registry with `Formats::new().file(Tiny)`, or chain onto `scandal_formats::defaults()` to keep the built-in readers. In DataFusion, call `register_rules` on `SessionStateBuilder` before registering `register_table_functions_with(&ctx, formats)` so ScanDAL's fetch-pushdown guard protects general SQL queries from pushing an outer filter past an inner row limit ([DataFusion](../engines/datafusion.md)). Calling `scandal_tiny(...)` requires a multi-threaded Tokio runtime.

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

For DuckDB registration, see [DuckDB](../engines/duckdb.md). For table factory naming, collisions, and the full format API, see [File format reference](../reference/file-format-api.md). To test partial selections, truncation, and footer corruption, see [Test an integration](testing.md).
