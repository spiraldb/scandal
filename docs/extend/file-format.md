# Add a file format

A ScanDAL file reader turns bytes on disk into a typed tree called a *plan*, paired with synchronous parsers and decoders. You describe layout, byte ranges, and stored facts; ScanDAL schedules I/O, prunes rows, and splits work across workers. This tutorial walks through [`crates/scandal-tablet`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/src/lib.rs), a small binary format whose reader runs in standalone scans, DataFusion, and DuckDB.

## The bytes on disk

A `.tablet` file holds four columns (`id: i64`, `city: utf8?`, `price: f64`, `tags: list<i32>`) in row groups, followed by a little-endian footer and an 8-byte trailer (`u32 footer_len`, `u32 MAGIC`).

```rust
// crates/scandal-tablet/src/footer.rs
pub const MAGIC: u32 = 0x5442_4C54;
pub const TRAILER: usize = 8;

#[derive(Clone, Copy, Debug, Default)]
pub struct Range64 {
    pub off: u64,
    pub len: u64,
}

#[derive(Clone, Debug, Default)]
pub struct Group {
    pub rows: u64,
    pub id: Range64,
    pub id_min: i64,
    pub id_max: i64,
    pub dict: Range64,
    pub dict_len: u64,
    pub codes: Range64,
    pub codes_index: Range64,
    pub present: Range64,
    pub price: Range64,
    pub price_index: Range64,
    pub offsets: Range64,
    pub elements: Range64,
    pub element_count: u64,
    /// Zero length means no deletes.
    pub deletes: Range64,
}
```

Each `Range64` names a contiguous byte range in the file. Check every range against the file length before building a [`Span`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs):

```rust
// crates/scandal-tablet/src/lib.rs
impl File {
    fn span(self, range: Range64) -> VortexResult<Span> {
        vortex_ensure!(
            range.off <= self.len && range.len <= self.len - range.off,
            "range past end of tablet"
        );
        Ok(Span {
            object: self.object,
            offset: range.off,
            len: u32::try_from(range.len)?,
        })
    }
}
```

The scan core does not know object lengths. Skip this check and a corrupt footer sends an out-of-bounds read to the host or truncates a range larger than 4 GiB.

## Open from the end of the file

Implement [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) with a SQL name, file extensions without dots, and an `open` method returning a [`Cell`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs). A cell is a stateless recipe: it declares the spans or cells it needs and gives a pure function to parse them once they arrive.

```rust
// crates/scandal-tablet/src/lib.rs
#[derive(Debug, Clone, Copy)]
pub struct Tablet;

impl FileFormat for Tablet {
    fn name(&self) -> &str {
        "tablet"
    }
    fn extensions(&self) -> &[&str] {
        &["tablet"]
    }
    fn open(&self, tail: Span, _session: &VortexSession) -> Cell<Arc<Plan>> {
        open_tail(tail)
    }
}

pub fn plan(object: u32, len: u64) -> VortexResult<Plan> {
    vortex_ensure!(len >= TRAILER as u64, "missing trailer");
    Ok(Plan::unopened(
        u64::MAX,
        schema(),
        open_tail(Span::trailer(object, len)),
    ))
}

fn open_tail(tail: Span) -> Cell<Arc<Plan>> {
    let object = tail.object;
    let len = tail.offset + u64::from(tail.len);
    let file = File { object, len };
    Cell::read((tail, None::<Span>), move |(tail, prefix)| {
        vortex_ensure!(tail.len() >= TRAILER, "missing trailer");
        let end = tail.len() - TRAILER;
        let size = footer_len(&tail[end..])?;
        let offset = (len - TRAILER as u64)
            .checked_sub(size)
            .ok_or_else(|| vortex_err!("invalid footer length"))?;
        let groups = if size <= end as u64 {
            parse_footer(&tail[end - usize::try_from(size)?..end])?
        } else if let Some(prefix) = prefix {
            parse_footer(&[&prefix[..], &tail[..end]].concat())?
        } else {
            return Ok(Step::More(Span {
                object,
                offset,
                len: u32::try_from(size - end as u64)?,
            }));
        };
        let table =
            table(file, &groups)?.holding_bytes(object, len - tail.len() as u64, tail.clone());
        Ok(Step::Ready(Arc::new(table), usize::try_from(size)?))
    })
}
```

ScanDAL supplies a suffix ending at EOF, up to `Span::TRAILER_BYTES` (`65,535` bytes). When the footer fits inside `tail`, `open_tail` parses it and returns `Step::Ready(plan, weight)`, where `weight` is retained memory in bytes. When the footer is longer, it asks for the missing prefix with `Step::More` and runs again with both buffers.

`holding_bytes` lends that initial tail buffer to later column reads; omit it and ScanDAL re-reads whatever data already landed before the footer. For standalone scans, `plan` wraps `open_tail` in `Plan::unopened` so no I/O happens before `Scan::open`.

## A plan for the rows

ScanDAL distinguishes row trees (`Plan`, which is `Plan<true>`) from column trees (`ColumnPlan`, which is `Plan<false>`). Only row plans carry deletes; only column plans carry validity, dictionaries, and lists. See [Plans](../internals/plans.md) for the tree model.

Build each row group with [`Plan::group`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs), wrap it in `Plan::deletes` when a delete bitmap is present, and join groups across the file with `Plan::concat`:

```rust
// crates/scandal-tablet/src/lib.rs
let flags = |r| -> VortexResult<_> {
    let rows = usize::try_from(n)?;
    Ok(Arc::new(ColumnPlan::array(
        n,
        DType::Bool(NonNullable),
        file.span(r)?,
        move |b| bits(b, rows),
    )))
};
let id = Fixed::<i64>::column(n, file.span(g.id)?)?;
// build city, price, tags for the remaining fields of schema()
let group = Plan::group(
    n,
    schema(),
    Children::resident([id, city, price, tags].map(Arc::new).into()),
)?;
if g.deletes.len == 0 {
    Ok(group)
} else {
    Plan::deletes(Arc::new(group), flags(g.deletes)?)
}
```

`ColumnPlan::array` is the simplest leaf: it decodes all rows of a span into one `ArrayRef`, which is all you need for a small bitmap like `flags`. `Plan::deletes` takes a non-nullable `Bool` column where `true` marks a deleted row; it hides rows without shifting physical addresses, so group statistics stay valid in the child's coordinates. Starting with `id` alone and a single-field schema already produces a runnable plan.

## A codec

When a column can decode only selected rows or share one parse across batches, implement [`Codec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs). `tablet` uses `Fixed<T>` for `id` (`i64`), list `offsets` (`u32`), and list `elements` (`i32`):

```rust
// crates/scandal-tablet/src/fixed.rs
impl<T: Le> Fixed<T> {
    pub fn column(rows: u64, data: Span) -> VortexResult<ColumnPlan> {
        vortex_ensure!(
            usize::try_from(rows)?.checked_mul(T::WIDTH) == Some(data.len as usize),
            "wrong fixed column length"
        );
        Ok(ColumnPlan::leaf(
            rows,
            Arc::new(Self(PhantomData)).leaf(0, data),
        ))
    }
}

impl<T: Le> Codec for Fixed<T> {
    type Inputs = Span;
    type Opened = ByteBuffer;

    fn dtype(&self) -> DType {
        DType::Primitive(T::PTYPE, NonNullable)
    }

    fn open(&self, _: u32, bytes: &ByteBuffer) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready(bytes.clone(), 0))
    }

    fn cuts(&self, _: u32, _: Option<&ByteBuffer>) -> Cuts {
        Cuts::Anywhere
    }

    fn decode(&self, run: Run<'_, ByteBuffer>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = Vec::new();
        for piece in run.iter() {
            for (k, row) in piece.rows.clone().enumerate() {
                if piece.mask.value(k) {
                    let at = usize::try_from(row)? * T::WIDTH;
                    out.push(T::read(&piece.opened[at..at + T::WIDTH]));
                }
            }
        }
        Ok(PrimitiveArray::from_iter(out).into_array())
    }
}
```

`open` runs once per leaf and reports newly allocated memory (`0` here because cloning `ByteBuffer` shares the already-charged read buffer). `decode` receives consecutive leaves built from the same `Arc<Fixed<T>>` and reads only rows where `piece.mask.value(k)` is true. Returning `Cuts::Anywhere` lets ScanDAL split the leaf at any row for batching and parallel workers; leaving the default `Cuts::Whole` keeps the entire leaf in one batch cut.

## Run a scan

Drive the plan in a single-thread host loop ([`crates/scandal-tablet/tests/common.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-tablet/tests/common.rs)) that records every byte span requested:

```rust
// crates/scandal-tablet/tests/common.rs
let scan = Scan::open(Arc::new(plan(0, data.len() as u64)?), query, config)?;
let mut worker = scan.worker();
loop {
    match worker.step(|| 0)? {
        Progress::Idle => {
            while let Some(read) = scan.next_read(0) {
                let s = read.span();
                let span = s.offset as usize..s.offset as usize + s.len as usize;
                read.complete(0, Ok(ByteBuffer::copy_from(&data[span.clone()])));
                spans.push(span);
            }
        }
        Progress::Output(batch) => {
            let array = batch.array.execute::<StructArray>(&mut ctx)?;
            // inspect output columns
        }
        Progress::Continue => {}
        Progress::Done => break,
    }
}
```

Run `cargo test -p scandal-tablet -- --nocapture` on the three-group sample fixture (`4,000`, `2,500`, and `5,000` rows; `286,532` bytes). `full_scan` returns all `11,500` rows in `14` reads totaling `286,532` bytes. `count_uses_only_the_footer` answers `COUNT(*)` in `1` read of `65,535` bytes because the footer carries exact group counts and no deletes. Without statistics, dictionaries, or page indexes, any filtered query still reads whole column chunks across every group.

## Add statistics

Each footer `Group` stores `id_min` and `id_max`. Wrap them in one [`ZoneTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) on the concatenated table root and attach it to field `0` (`id`) with `with_field_zones`:

```rust
// crates/scandal-tablet/src/lib.rs
fn table(file: File, groups: &[Group]) -> VortexResult<Plan> {
    let parts = groups
        .iter()
        .map(|g| group(file, g).map(Arc::new))
        .collect::<VortexResult<Vec<_>>>()?;
    let plan = Plan::concat(schema(), parts)?;
    let scandal::plan::Shape::Concat { row_ends, .. } = plan.shape() else {
        unreachable!()
    };
    let zones = ZoneTable::try_new(
        DType::Primitive(PType::I64, NonNullable),
        Arc::clone(row_ends),
        ZoneColumns {
            min: Some(PrimitiveArray::from_iter(groups.iter().map(|g| g.id_min)).into_array()),
            upper: Some(InclusiveUpper(
                PrimitiveArray::from_iter(groups.iter().map(|g| g.id_max)).into_array(),
            )),
            min_exact: Some(vortex_mask::Mask::new_true(groups.len())),
            max_exact: Some(vortex_mask::Mask::new_true(groups.len())),
            ..Default::default()
        },
        &mut ExecutionCtx::new(scandal::session::new_scan_session()),
    )?;
    let zones = Cell::ready(zones);
    Ok(plan.with_field_zones(move |path| {
        matches!(path, [field] if field.0 == 0).then(|| zones.clone())
    }))
}
```

A `FieldPath` is relative to the node where you attach the table; on a column node itself, `with_zones` is the shorthand for an empty path. Statistics are facts about stored values that ScanDAL judges against filter conjuncts to produce evidence (`in`, `out`, or `maybe`) in its [evidence lattice](../internals/evidence.md). Set `min_exact` and `max_exact` only when the bound occurs in the zone; omit them and range pruning still works, while `MIN(id)` and `MAX(id)` must decode data pages.

In `id_filter_skips_groups`, `WHERE id > 6600` rules groups 0 and 1 (`1..=6500`) `out`. I/O drops from `14` reads (`286,532` bytes) to `2` reads (`104,368` bytes): the `65,535`-byte tail plus the `38,833`-byte prefix of group 2's `id` column preceding the retained tail.

## Add dictionaries and membership

`city` is a nullable dictionary-encoded string stored as three byte ranges: dictionary entries, 16-bit codes, and a validity bitmap. Exposing each piece lets ScanDAL filter on the dictionary and answer `IS NULL` from the bitmap alone:

```rust
// crates/scandal-tablet/src/lib.rs
#[derive(Debug)]
struct Vocabulary(HashSet<String>);

impl Membership for Vocabulary {
    fn excludes(&self, query: &MembershipClause) -> bool {
        query.literals.iter().all(|s| {
            s.as_utf8()
                .value()
                .is_some_and(|v| !self.0.contains(v.as_str()))
        })
    }
}
```

```rust
// crates/scandal-tablet/src/lib.rs (inside group)
let dict = file.span(g.dict)?;
let entries = ColumnPlan::array(g.dict_len, DType::Utf8(NonNullable), dict, |b| {
    Ok(VarBinViewArray::from_iter_str(strings(b)?).into_array())
});
let vocabulary = Cell::read(dict, move |b| {
    let table = ZoneTable::try_new(
        DType::Utf8(Nullable),
        [n].into(),
        ZoneColumns::default(),
        &mut ExecutionCtx::new(scandal::session::new_scan_session()),
    )?;
    let set = Vocabulary(strings(b)?.into_iter().collect());
    Ok(Step::Ready(table.with_membership(set), b.len()))
});
let values = ColumnPlan::dict(Arc::new(codes), Arc::new(entries))?;
let city = ColumnPlan::nullable(Arc::new(values), flags(g.present)?)?
    .with_membership(move |p| p.is_empty().then(|| vocabulary.clone()));
```

In `ColumnPlan::nullable`, `true` means present, the opposite of `Plan::deletes`. Attach `with_membership` to the assembled logical column above `nullable` and `dict`, never to raw codes below them. Returning `true` from `Membership::excludes` proves no literal in the clause appears in the group; returning `false` proves nothing.

`link_prices` runs `WHERE city = 'nowhere'` across link profiles. At zero latency, ScanDAL makes `3` reads totaling `65,607` bytes: the `65,535`-byte tail (which already holds group 2's `36`-byte dictionary) plus the two `36`-byte dictionaries for groups 0 and 1, touching zero code pages or other columns. At local disk (`100` µs) or `30` ms latency, [the cost model](../internals/cost.md) fetches each group's dictionary together with its `city` streams (`7` reads, `80,460` bytes) to avoid a second round trip, still skipping `id`, `price`, and `tags`.

## Add finer pages, a stateful codec, and lists

Without page boundaries, finding one row reads the entire column chunk. `File::pages` wraps a column in `ColumnPlan::packed` so the page index is parsed only if rows reach that column:

```rust
// crates/scandal-tablet/src/lib.rs
fn pages(
    self,
    rows: u64,
    ty: DType,
    index: Range64,
    data: Range64,
    page: impl Fn(u64, Span) -> VortexResult<ColumnPlan> + Send + Sync + 'static,
) -> VortexResult<ColumnPlan> {
    self.span(data)?;
    let dtype = ty.clone();
    let layout = Cell::read(self.span(index)?, move |ix| {
        vortex_ensure!(ix.len() % 16 == 0, "partial page entry");
        let mut cursor = Cursor::new(ix);
        let (mut row, mut byte) = (0, 0);
        let mut parts = vec![];
        for _ in 0..ix.len() / 16 {
            let (end, next) = (cursor.u64()?, cursor.u64()?);
            vortex_ensure!(
                row < end && byte < next && next <= data.len,
                "bad page index"
            );
            let span = self.span(Range64 {
                off: data.off + byte,
                len: next - byte,
            })?;
            parts.push(Arc::new(page(end - row, span)?));
            (row, byte) = (end, next);
        }
        vortex_ensure!(row == rows && byte == data.len, "incomplete page index");
        Ok(Step::Ready(
            Arc::new(ColumnPlan::concat(dtype.clone(), parts)?),
            ix.len(),
        ))
    });
    Ok(ColumnPlan::packed(rows, ty, layout))
}
```

`city` codes use `100`-row pages; `price` uses `64`-row pages decoded by `PriceDecoder`, where a tag byte selects raw `f64` values (`0`) or run-length encoded `(u32, f64)` pairs (`1`):

```rust
// crates/scandal-tablet/src/price.rs
impl Codec for PriceDecoder {
    type Inputs = Span;
    type Opened = Page;

    fn dtype(&self) -> DType {
        DType::Primitive(PType::F64, NonNullable)
    }

    fn open(&self, rows: u32, bytes: &vortex_buffer::ByteBuffer) -> VortexResult<Opening<Self>> {
        let page = Self::parse(bytes)?;
        let (len, weight) = match &page {
            Page::Raw(v) => (v.len() as u64, std::mem::size_of_val(v.as_slice())),
            Page::Rle(r) => (
                r.iter().map(|(n, _)| u64::from(*n)).sum(),
                std::mem::size_of_val(r.as_slice()),
            ),
        };
        vortex_ensure!(len == u64::from(rows), "wrong price page length");
        Ok(Step::Ready(page, weight))
    }

    fn decode(&self, run: Run<'_, Page>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = Vec::new();
        for piece in run.iter() {
            match piece.opened {
                Page::Raw(v) => {
                    for (k, row) in piece.rows.clone().enumerate() {
                        if piece.mask.value(k) {
                            out.push(v[usize::try_from(row)?]);
                        }
                    }
                }
                Page::Rle(runs) => {
                    let mut start = 0u64;
                    let mut at = runs.iter();
                    let mut cur = at.next();
                    for (k, row) in piece.rows.clone().enumerate() {
                        while let Some((n, _)) = cur
                            && start + u64::from(*n) <= row
                        {
                            start += u64::from(*n);
                            cur = at.next();
                        }
                        if piece.mask.value(k) {
                            out.push(cur.vortex_expect("row inside page").1);
                        }
                    }
                }
            }
        }
        Ok(PrimitiveArray::from_iter(out).into_array())
    }
}
```

`PriceDecoder::open` receives the page row count through `part` (`decoder.leaf(u32::try_from(rows)?, span)`), verifies it against the decoded payload, and reports the parsed vector's heap size as `weight` for memory accounting. Keeping the default `Cuts::Whole` stops ScanDAL from splitting a page across batches, avoiding repeated scans of the run-length list from row zero.

`tags` pairs `rows + 1` monotone `u32` offsets with `i32` elements using `ColumnPlan::list`:

```rust
// crates/scandal-tablet/src/lib.rs (inside group)
let offsets = Fixed::<u32>::column(
    n.checked_add(1)
        .ok_or_else(|| vortex_err!("offset count overflow"))?,
    file.span(g.offsets)?,
)?;
let elements = Fixed::<i32>::column(g.element_count, file.span(g.elements)?)?;
let tags = ColumnPlan::list(
    DType::List(Arc::new(elements.dtype().clone()), NonNullable),
    Arc::new(offsets),
    Arc::new(elements),
    None,
)?;
```

On `WHERE id = 5003` (`one_row` and `link_prices`), `id` zones drop groups 0 and 2, group 1's `id` (`20,000` bytes) finds row `1,002`, and page indexes narrow `city` codes to one `200`-byte page (of `5,000` bytes) and `price` to one `513`-byte page (of `16,520` bytes). Total I/O is `8` reads and `112,641` bytes of `286,532`, with `tags` offsets read before elements. If your format also supports reading a chunk whole without an index, expose the chunk as a leaf or `ColumnPlan::packed` and attach the index via `with_refine` so ScanDAL chooses between them from latency.

## Register with DataFusion and DuckDB

Pass one [`Formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) registry to either engine:

```rust
// crates/scandal-datafusion/tests/tablet.rs
let ctx = SessionContext::new();
let formats = defaults().file(Tablet);
register_table_functions_with(&ctx, formats.clone())?;
let sql = format!(
    "select sum(id) from scandal_tablet('{}/*.tablet') where id > 2",
    dir.path().display()
);
```

```rust
// crates/scandal-duckdb/tests/table_scan_multi_file/extension.rs
let db = Database::open_in_memory()?;
let formats = scandal_formats::defaults().file(scandal_tablet::Tablet);
db.register_formats(scandal::session::new_scan_session(), formats)?;
let conn = db.connect()?;
let sql = format!(
    "select id from scandal_tablet('{}/*/*.tablet', hive_partitioning=true) where p=4 and id > 4 order by id",
    dir.path().display()
);
```

Both adapters run `Formats::validate`, rejecting empty or duplicate names, extensions with dots or slashes, and SQL collisions. Each file format registers `scandal_<name>` (plus `SCANDAL_<NAME>` as a table factory in [DataFusion](../engines/datafusion.md), and `scandal_revision_<name>` and `scandal_take_<name>` in [DuckDB](../engines/duckdb.md)). When a table format and a file format share a name, the file format becomes `scandal_<name>_file`. Table formats such as Iceberg and Lance tables look up data files in the same `Formats`, so they can read `.tablet` files automatically.

## Test with the shared suite

Enable the `audit` feature on `scandal` in `[dev-dependencies]` and run [`scandal::audit::file`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/audit/mod.rs) on your fixtures:

```rust
let rows = scandal::audit::file(
    Tablet.open(Span::trailer(0, data.len() as u64), &session),
    &data,
    &session,
)?;
```

`audit::file` walks every node eagerly and catches cyclic cells or plans, overlapping co-needed byte spans, `holding_bytes` mismatches, `with_refine` disagreement on rows or deletes, and invalid `ZoneTable` claims (`min`, `InclusiveUpper`, `min_exact`, `max_exact`, `null_count`, `nan_count`, `sum`). Because `audit` decodes full leaves with all-true masks, it does not test `Membership`, sort order, `Index`, or partial row masks.

Test partial masks, deletes, row addresses, and lists with [`crates/scandal/tests/support/shares.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/shares.rs):

```rust
// crates/scandal-tablet/tests/tablet.rs
#[path = "../../scandal/tests/support/shares.rs"]
mod shares;

#[test]
fn shares_match_source() {
    let gone = |n: usize| Some((0..n).map(|i| i % 3 == 0).collect());
    let data = write(&sample(), &[None, gone(2500), gone(5000)]);
    let plan = || std::sync::Arc::new(scandal_tablet::plan(0, data.len() as u64).unwrap());
    shares::check(
        plan,
        &shares::file(&data),
        &scandal::session::new_scan_session(),
        "id",
        &[0, 1, 2],
        sample()
            .into_iter()
            .flatten()
            .enumerate()
            .filter_map(|(i, r)| {
                let local = if i < 6500 {
                    i.saturating_sub(4000)
                } else {
                    i - 6500
                };
                (i < 4000 || local % 3 != 0)
                    .then(|| (i as u64, vec![r.id.into(), r.city.into(), r.price.into()]))
            }),
    );
}
```

`shares::check` crosses `0%`, `0.1%`, `50%`, `99.9%`, and `100%` filter selectivities with four host row-selection masks, checking both values and addresses. `shares::lists` verifies list projection, `UNNEST`, and element filters on null and empty parents. Keep a read-span test like `link_prices` to catch pruning regressions; see [Testing](testing.md) for the simulator and damaged-file harnesses.

## What is optional

A minimal reader needs only `FileFormat`, a footer `Cell` building `Plan::group` and `Plan::concat`, and `ColumnPlan::array` per column. Everything else is optional:

| Feature | API | What it buys |
| --- | --- | --- |
| Coarse and fine layouts | `Plan::with_refine`, `ColumnPlan::blocks` | Exposes a whole chunk and a finer page grid so the cost model reads the index only when it beats the chunk. |
| Zone statistics | `Plan::with_zones`, `Plan::with_field_zones`, `Cell::zones` | Prunes groups and pages, settles filters `in`, answers metadata aggregates, and supplies cardinality estimates. |
| Membership filters | `Plan::with_membership`, `ZoneTable::with_membership` | Excludes groups or files on equality and `IN` predicates before reading values. |
| Sort order | `Plan::with_order`, `Order::Run`, `Order::ByField`, `SortKey` | Declares a trusted row order for range narrowing and Top-N file ordering. Sort order describes row arrangement and is never evidence. |
| Sidecar row index | `Plan::with_index`, [`Index`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/index.rs), `Candidates` | Supplies snapshot-verified coverage and candidate `RowSet`s for one bound predicate. |
| Dense file guarantee | `FileFormat::dense`, `Plan::groups` | Certifies that every row address exists without deletes so manifests and `COUNT(*)` skip opening files. `Formats::file` rejects a `dense()` format that opens a sparse plan. |
| Shared cells and caching | `Plan::holding`, `Plan::holding_bytes`, `Cell::keyed`, `Cell::keyed_range`, `Cell::derived` | Shares metadata across sibling branches within one scan and caches deterministic parses across scans in `values::Store`. |
| Alignment and options | `FileFormat::alignment`, `trailer`, `options`, `bind`, `check` | Requests aligned buffers, disables speculative tail reads for header-first formats, or declares SQL options and pre-open path checks. |
| Table-format bindings | `Plan::with_field_ids`, `Plan::with_physical_columns`, `Children::typed` | Exposes Iceberg/Delta field IDs, Lance physical column indexes, and direct decoding into promoted types ([Table formats](table-format.md)). |

## What a format is responsible for

ScanDAL trusts what your plan declares. Every reader must uphold four invariants:

- Callbacks stay pure and synchronous: no I/O, no blocking locks across waits, no thread spawns, and no clock reads.
- Co-needed inputs cover disjoint bytes on the same object; share common bytes through one `Cell`. Alternatives attached with `with_refine` may overlap.
- Byte ranges, row counts, `DType`s, and boolean polarities are exact. Bounds-check every `Span` against file length, use checked arithmetic on row counts, and keep `ColumnPlan::nullable` (`true` = present) distinct from `Plan::deletes` (`true` = deleted).
- Statistics and other facts are sound. Wrong statistics give wrong results, and ScanDAL adds no defense against them. A `min` may round down and an `InclusiveUpper` may round up (or be omitted), while `min_exact` and `max_exact` apply only when that bound occurs in the zone. Supply `nan_count` before expecting float comparisons to settle `in`, keep `sum` exact without overflow or rounding, and return `true` from `Membership::excludes` only when no match can exist. Attach facts to the assembled logical column, never to raw dictionary codes or unmasked values under `ColumnPlan::nullable`.
