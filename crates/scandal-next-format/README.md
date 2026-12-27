# Describe a reader

Describe immutable bytes and synchronous computations. The scan chooses reads,
their order and the rows to decode. Never perform I/O inside a callback. All
ranges are half open. Counts, addresses and exclusive ends are in local rows.
A `Node` is a column awaiting its parent. `Node<true>` is a table. Attach a
schema and count once, at the root. A shared cell is a recipe, never a cache.

## One home per fact

| File fact | Write | Failure or limit |
|---|---|---|
| Object | `File { object, len }` names one host slot. The host uses `File::config(session, bank, &[(file, name, revision)])?` in object order from zero. | The host must reject conflicting lengths and stale bytes. |
| Location | `file.bytes(a..b)?` returns `Bytes`. Empty binds locally. | Reversed, past EOF or over u32 bytes fails. |
| Literal | `known(x)` for a value implementing `Literal`. | Spans and child plans do not implement it. |
| Computation | `parse(input, f)` or `parse((a,b), move \|(x,y)\| ...)`. Return a VortexResult. Bytes bind as ByteBuffer, cells as Arc. | Missing or mistyped operands fail compilation. Cycles fail on resolution. Callbacks are synchronous and take just the declared inputs. |
| Footer | `file.trailer(width, length, describe)?` reads a final fixed field, then passes only the preceding footer to describe. For other layouts use `Rows::any_of([parse(bytes, describe).into()])`. | Check magic in length. Underflow fails. Only trailer retains surplus bytes. |
| Inline links | Parse all headers together, pass `b.slice(range).into()` to descendants. | Audit reads for overlaps. No automatic coverage. |
| External links | Return a description of the next extent. | Validate visited offsets and allowed targets in the parser, even on hits. |
| Reuse | Call `.cell()` once on a parse, clone that cell. Use `.holding(&cell)` or `.holding_column(&entries)` at the common parent. | A missing hold can reread. Use `.weighing(f)` for allocations measured on the result or `.retaining(f)` on a route measured from its input. |
| Table | `Rows::new(schema, Exact(n), root)?` or Unknown for a footer. | Wrong extent fails when bound. |
| Independent column | `Col::new(dtype, count, node)?` for entries or elements. Unknown works for decoded entries. | Child builders take no count. |
| Fields | `structure(vec![x,y])` or `structure(each(\|i\| ...))` in schema order. | Vector arity checked immediately at placement. Lazy children checked when visited. |
| Pieces | `concat(ends, parts)` with a vector or `each(\|p: Part\| ...)`. p.index and p.start are zero-based in this concat, p.rows is its length. p.bytes is Some only with pairs or stride. | Missing parts and wrong lengths fail. |
| Row ends | `Ends::new(vec![11,22,37])?` or `Ends::lengths(counts)?`. Clone ends to reuse the same boundaries. Empty ends describe zero rows. | Zero, repeated, descending, overflowing or wrong final end fails. |
| Byte ends | `Ends::pairs(file, base, pairs)?` takes cumulative (rows,bytes) relative to base. Or `ends.stride(file, base, width)?`. | Invalid spans and zero width fail. No regrouping. |
| Alternatives | `any_of([plan.into(), parse(ix, parts).into()])` in either order. For just an index use `any_of([parse(ix, parts).into()])`. A direct node or byte parse describes payload, a cell parse describes metadata. | Empty fails. At most one of each. All must have the same type and row addresses. |
| Tags | `any_of([when(tag.clone(), true, a), when(tag, false, b)])`. | Exactly one guard must match. The planner cannot see the arms. |
| Array | `Col::array(parse(bytes, decode))` or `Col::array(known(array))`. | Checks type and full length before slicing. May widen nullability. |
| Selective values | `Col::leaf(parse(bytes, open), &decoder, known(CutCost::Whole))`. Set `Decoder::Opened` to the result of open. Share one `decoder.shared()` across pages that can decode together. | `len(&Opened)` gives all rows in the leaf, checked before selection. |
| Runs | In `decode(run, ctx)`, iterate `run.iter()` in order. Each Piece borrows its opened leaf. Its Mask starts at bit zero for rows.start. | Wrong type or selected length fails. Audit order and fusion. |
| Cut cost | Use `known(CutCost::Whole)` for compressed pages or `known(CutCost::Anywhere)` for cheap seeks after open. Neither narrows a read. | At, Pending and computed costs fail placement. |
| Dictionary | `dict(Integer(code_type, codes), entries)`. Null code or entry gives null. An empty dictionary allows only null codes. | Noninteger codes and reached out-of-range indices fail. |
| List | `list(Integer(offset_type, offsets), sizes, elements)`. Without sizes use n+1 monotone offsets, otherwise n offsets and n sizes. | Noninteger, nullable or invalid indices fail. |
| Separate validity | `nullable(values, Present(bits))`. True means present. | Deleted does not compile. Flags must be non-null Bool in parent rows. |
| Interleaved nulls | Decode a nullable array or use a nullable decoder. | Nullable values cannot supply a required field. |
| Removal | `Rows::deletes(rows, Deleted(bits))`. True removes without renumbering. Inside a concat, wrap just the groups that have deletes. Return the other groups unchanged. | A column or Present does not compile. Same flag checks as validity. |
| Evidence | Use relative ordinals from the node storing the fact. `[0]` names its first field, `[]` the column itself. | Invalid paths, claims on codes or beneath separate validity fail. |
| Statistics | `Evidence::Zones(known(table).into())` or `Evidence::Zones(parse((ix, columns), make_table).into())`. Build a ZoneTable with `ends.zones(dtype, columns)?` in any parser. Use the logical field type including nullability. | Wrong type, counts, coverage or column lengths fail validation. A failed optional read may retire that route. |
| Bounds | Round min down and inclusive upper up, or omit. Mark attainment independently. | Audit against decoded values. |
| Membership | `Evidence::Bloom(cell)` on a column, group or file. `Bloom::new(absent)` takes a pure scalar test. True proves absence across that node. | Audit against stored keys. Use Bloom::clause for query-specific float equality. |

Use `ZoneColumns { ..Default::default() }` with the facts you have. Each array
has one entry per end, in order. Leave missing arrays as None and unknown
entries null. Supply materialized arrays for `min`, `upper` (wrapped in
`InclusiveUpper`), exact `sum` in its accumulator type, and u64 `null_count`,
`nan_count`, `distinct_count`. The optional `min_exact` and `max_exact` masks
have one bit per zone. Set it only for an attained bound.

Paths are attached on placement and during array, route and page opening.
There is no strict mode for retired routes or unused evidence. Force
every alternative in reader tests and compare ordered rows and physical work.

## Reading a run

`run.iter()` yields `Piece<&Self::Opened>`. For each piece, `p.opened` borrows
the full result of open. `p.rows` is a half-open range local to that leaf.
In `for (k, row) in p.rows.clone().enumerate()`, decode row `row` only if
`p.mask.value(k)`. For rows 10..13 and bits 101, emit rows 10 and 12.
Append in piece order. The output length is the sum of `p.mask.true_count()`.

A worker may split a large region through an Anywhere leaf and share its
opened input. Whole leaves can still use sparse masks. The smallest read
unit is the declared input. Even for a single list, the scan selects the
two offsets first and then the corresponding elements, but reads each
touched leaf in full. `Ends::stride` locates pieces when the file has them.

## Placing a Bloom

For a city vocabulary covering every group use
`concat(ends, groups).evidence([1], Evidence::Bloom(vocabulary))` if city
is field 1. For independent vocabularies use that path on each group
or `city.evidence([], Evidence::Bloom(vocabulary))` after nullable and dict.
Use `known(Bloom::new(...))` or `parse(bytes, make_bloom).cell()`.
A miss can discard the whole node. A possible hit leaves the test to do.
Membership currently participates in top-level field equality and set tests.

## A complete little-endian file and serial host

Three i32s followed by a u32 count. The filter keeps positive values. This
in-memory host binds object zero to one immutable revision. Its clock is
frozen and it offers one read slot. Every read completes before the next step.

```rust
use std::sync::Arc;
use scandal::plan::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::scan::{Bank, Progress, Query, Scan, Wanted};
use scandal_next_format::{Col, Exact, File, Rows, parse, structure};
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType, StructFields};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_expr::{col, gt, lit};

fn main() -> VortexResult<()> {
    let data: Vec<_> = [-2i32, 7, 3, 3].into_iter().flat_map(i32::to_le_bytes).collect();
    let file = File { object: 0, len: data.len() as u64 };
    let schema = DType::Struct(StructFields::new(["x"].into(),
        vec![DType::Primitive(PType::I32, NonNullable)]), NonNullable);
    let root = file.trailer(4, move |tail| {
        let n = u32::from_le_bytes(tail.try_into().unwrap());
        vortex_ensure!(4 * u64::from(n) == file.len - 4, "wrong count");
        Ok(0) // No metadata between values and count.
    }, move |_| {
        let bytes = file.bytes(0..file.len - 4)?;
        let x = Col::array(parse(bytes, |b| {
            let values = b.chunks_exact(4).map(|v| i32::from_le_bytes(v.try_into().unwrap()));
            Ok(PrimitiveArray::from_iter(values).into_array())
        }));
        Ok(structure(vec![x]))
    })?;
    let plan = Rows::new(schema.clone(), Exact((file.len - 4) / 4), root)?;
    let query = Query {
        rows: None, ordered: true, wanted: Wanted::All,
        filter: Some(gt(col("x"), lit(0i32)).bind(&schema)?),
        emit: Path::project(&schema, vec![FieldOrdinal(0).into()])?,
    };
    let session = scandal::session::new_scan_session();
    let (send, flying) = std::sync::mpsc::channel();
    let bank = Bank::new(1 << 20, 8, move |reads| send.send(reads).unwrap());
    let config = File::config(session.clone(), bank, &[(file, b"toy", b"v1")])?;
    let scan = Scan::open(Arc::new(plan), query, config)?;
    let mut ctx = ExecutionCtx::new(session);
    let mut output = vec![];
    let mut worker = scan.worker();
    let (mut requests, mut bytes) = (0, 0u64);
    loop {
        match worker.step(|| 0, 1)? {
            Progress::Idle => for read in flying.try_recv().expect("idle with no reads") {
                let read = read.take(0);
                let span = read.span().bytes.start as usize..read.span().bytes.end as usize;
                requests += 1;
                bytes += span.len() as u64;
                assert_eq!(read.name().object, b"toy");
                read.complete(Ok(scandal_next::seam::Bytes(ByteBuffer::copy_from(&data[span]))), 0);
            },
            Progress::Output(batch) => {
                let array = batch.array.execute::<StructArray>(&mut ctx)?;
                for i in 0..array.len() {
                    output.push(array.unmasked_field(0).execute_scalar(i, &mut ctx)?.as_primitive().as_::<i32>().unwrap());
                }
            }
            Progress::Continue => {}
            Progress::Reads(_) => unreachable!("the bank has the reads"),
            Progress::Done => break,
        }
    }
    assert_eq!(output, [7, 3]);
    // The cursor reads the values again. It does not use the suffix that came with the count.
    assert_eq!((requests, bytes), (2, data.len() as u64 + 12));
    Ok(())
}
```

The bank sets the memory in bytes and the reads in flight. The host can set
`config.workers` and `config.link` (latency_ns and bytes_per_s).
The first trailer read includes up to 64 KiB of suffix. With a free slot and too few bytes in
flight, the scan can fetch projected bytes before a filter settles.
It waits for a passing selection before decoding them.

For `count(*)`, import `scandal::plan::{AggRequest, Emit}` and set the query's
`emit` to `Emit::scalar_aggregate(vec![AggRequest::row_count()])`. Keep
`Wanted::All`. In the output loop sum the u64 partials from field 0 over
all rows of all batches. Use `array.unmasked_field(0).execute_scalar(i, &mut ctx)?.as_primitive().as_::<u64>().unwrap()`.
The scan can count dense groups from their lengths and applies any deletes.

## Mistakes caught before running

A resolved root is not a child. A child cannot state a count.

```compile_fail
use scandal_next_format::*;
use vortex_array::dtype::DType;
fn wrong(ty: DType, child: Node) {
    let root = Col::new(ty, Exact(11), child).unwrap();
    structure::<true>(vec![root]);
}
```

The two bit polarities cannot be exchanged.

```compile_fail
use scandal_next_format::*;
fn wrong(values: Node, bits: Node) { nullable(values, Deleted(bits)); }
```

Only a table takes deletes.

```compile_fail
use scandal_next_format::*;
fn wrong(field: Node, bits: Node) { Rows::deletes(field, Deleted(bits)); }
```

Inputs and parser parameters must agree.

```compile_fail
use scandal_next_format::*;
let bad = parse(known(true), |x: std::sync::Arc<u64>| Ok(*x));
```

Reads and children cannot masquerade as literals.

```compile_fail
use scandal_next_format::*;
let b = File { object: 0, len: 7 }.bytes(0..7).unwrap();
known(b);
```

```compile_fail
use scandal_next_format::*;
known(structure::<true>(Vec::new()));
```

A selective decoder must state the full extent, even when the mask selects one row.

```compile_fail,E0046
use scandal_next_format::{Decoder, Run};
use vortex_array::{ArrayRef, ExecutionCtx, dtype::DType};
use vortex_error::VortexResult;
struct Short;
impl Decoder for Short {
    type Opened = ArrayRef;
    fn dtype(&self) -> DType { todo!() }
    fn decode(&self, _: Run<'_, ArrayRef>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> { todo!() }
}
```
