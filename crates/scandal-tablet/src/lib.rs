//! A reader for the "tablet" file format.

mod fixed;
mod footer;
mod price;

use hashbrown::HashSet;
use std::sync::Arc;

use scandal::condition::MembershipClause;
use scandal::condition::{InclusiveUpper, Membership, ZoneColumns, ZoneTable};
use scandal::format::FileFormat;
use scandal::plan::{Cell, Children, Codec, ColumnPlan, Opening, Plan, Run, Span, Step};
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::{
    DType,
    Nullability::{NonNullable, Nullable},
    PType, StructFields,
};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBuffer, ByteBuffer};
use vortex_error::vortex_err;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

use fixed::Fixed;
use footer::{Cursor, Group, Range64, footer_len, parse_footer};
pub use footer::{MAGIC, TRAILER};
use price::PriceDecoder;

pub fn schema() -> DType {
    DType::Struct(
        StructFields::new(
            ["id", "city", "price", "tags"].into(),
            vec![
                DType::Primitive(PType::I64, NonNullable),
                DType::Utf8(Nullable),
                DType::Primitive(PType::F64, NonNullable),
                DType::List(
                    Arc::new(DType::Primitive(PType::I32, NonNullable)),
                    NonNullable,
                ),
            ],
        ),
        NonNullable,
    )
}

/// The whole table, ready for `Scan::open`.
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

#[derive(Clone, Copy)]
struct File {
    object: u32,
    len: u64,
}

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
}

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

fn bits(b: &ByteBuffer, rows: usize) -> VortexResult<ArrayRef> {
    vortex_ensure!(b.len() * 8 >= rows, "bitmap too short");
    Ok(BoolArray::new(BitBuffer::new(b.clone(), rows), Validity::NonNullable).into_array())
}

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

fn group(file: File, g: &Group) -> VortexResult<Plan> {
    let n = g.rows;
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
    let keys = DType::Primitive(PType::U16, NonNullable);
    let codes = file.pages(n, keys, g.codes_index, g.codes, Fixed::<u16>::column)?;
    let dict = file.span(g.dict)?;
    let entries = ColumnPlan::leaf(
        g.dict_len,
        Arc::new(Cities).leaf(u32::try_from(g.dict_len)?, dict),
    );
    let vocabulary = Cell::read(dict, move |b| {
        let table = ZoneTable::try_new(
            DType::Utf8(Nullable),
            [n].into(),
            ZoneColumns::default(),
            &mut ExecutionCtx::new(scandal::session::new_scan_session()),
        )?;
        let set = Vocabulary(strings(b)?.into_iter().map(str::to_owned).collect());
        Ok(Step::Ready(table.with_membership(set), b.len()))
    });
    let values = ColumnPlan::dict(Arc::new(codes), Arc::new(entries))?;
    let city = ColumnPlan::nullable(Arc::new(values), flags(g.present)?)?
        .with_membership(move |p| p.is_empty().then(|| vocabulary.clone()));
    let decoder = Arc::new(PriceDecoder);
    let price = file.pages(
        n,
        decoder.dtype(),
        g.price_index,
        g.price,
        move |rows, span| {
            Ok(ColumnPlan::leaf(
                rows,
                decoder.leaf(u32::try_from(rows)?, span),
            ))
        },
    )?;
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
}

struct Cities;

impl Codec for Cities {
    type Inputs = Span;
    type Opened = ByteBuffer;

    fn dtype(&self) -> DType {
        DType::Utf8(NonNullable)
    }

    fn open(&self, rows: u32, bytes: &ByteBuffer) -> VortexResult<Opening<Self>> {
        vortex_ensure!(dictionary_count(bytes)? == rows, "wrong dictionary length");
        Ok(Step::Ready(bytes.clone(), 0))
    }

    fn decode(&self, run: Run<'_, ByteBuffer>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = VarBinViewBuilder::with_capacity_in(
            self.dtype(),
            run.selected(),
            ctx.allocator().clone(),
        );
        for piece in run.iter() {
            let values = strings(piece.opened)?;
            vortex_ensure!(
                piece.rows.end <= values.len() as u64,
                "dictionary truncated"
            );
            for (k, row) in piece.rows.enumerate() {
                if piece.mask.value(k) {
                    out.append_value(values[usize::try_from(row)?]);
                }
            }
        }
        Ok(out.finish())
    }
}

fn dictionary_count(b: &[u8]) -> VortexResult<u32> {
    let n = Cursor::new(b).u32()?;
    vortex_ensure!(n as usize <= (b.len() - 4) / 4, "dictionary truncated");
    Ok(n)
}

/// A dictionary page: `u32 count`, then `u32 len, bytes` each.
fn strings(b: &[u8]) -> VortexResult<Vec<&str>> {
    let n = dictionary_count(b)?;
    let mut out = Vec::with_capacity(n as usize);
    let mut rest = &b[4..];
    for _ in 0..n {
        vortex_ensure!(rest.len() >= 4, "dictionary truncated");
        let len = u32::from_le_bytes(
            rest[..4]
                .try_into()
                .unwrap_or_else(|_| unreachable!("fixed-width field")),
        ) as usize;
        vortex_ensure!(rest.len() >= 4 + len, "dictionary truncated");
        out.push(
            std::str::from_utf8(&rest[4..4 + len]).map_err(|e| vortex_error::vortex_err!("{e}"))?,
        );
        rest = &rest[4 + len..];
    }
    Ok(out)
}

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
