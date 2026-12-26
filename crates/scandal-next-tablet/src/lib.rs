//! A reader for the "tablet" file format, written against `scandal-next-format`.

mod fixed;
mod footer;
mod price;

use std::collections::HashSet;
use std::sync::Arc;

use scandal_next_format::*;
use vortex_array::arrays::{BoolArray, PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, Nullability::{NonNullable, Nullable}, PType, StructFields};
use vortex_array::IntoArray;
use vortex_array::ExecutionCtx;
use vortex_array::validity::Validity;
use vortex_buffer::Buffer;
use vortex_error::{VortexResult, vortex_ensure};

pub use footer::{MAGIC, TRAILER};
use footer::{Cursor, Group, Range64, footer_len, parse_footer};
use fixed::Fixed;
use price::PriceDecoder;

pub fn schema() -> DType {
    DType::Struct(
        StructFields::new(
            ["id", "city", "price", "tags"].into(),
            vec![
                DType::Primitive(PType::I64, NonNullable),
                DType::Utf8(Nullable),
                DType::Primitive(PType::F64, NonNullable),
                DType::List(Arc::new(DType::Primitive(PType::I32, NonNullable)), NonNullable),
            ],
        ),
        NonNullable,
    )
}

/// The whole table, ready for `Scan::open`.
pub fn plan(file: File) -> VortexResult<scandal_next::plan::Plan> {
    let root = file.trailer(TRAILER, footer_len, move |footer| table(file, &parse_footer(footer)?))?;
    Rows::new(schema(), Unknown, root)
}

fn table(file: File, groups: &[Group]) -> VortexResult<Node<true>> {
    let ends = Ends::lengths(groups.iter().map(|g| g.rows))?;
    let parts = groups.iter().map(|g| group(file, g)).collect::<VortexResult<Vec<_>>>()?;
    let mut node = concat(ends, parts).evidence([0], Evidence::Zones(id_zones(groups)?.into()));
    if groups.iter().any(|g| g.deletes.len > 0) {
        let flags = groups.iter().map(|g| Ok(deletes(file, g)?)).collect::<VortexResult<Vec<_>>>()?;
        node = Rows::deletes(node, Deleted(concat(Ends::lengths(groups.iter().map(|g| g.rows))?, flags)));
    }
    Ok(node)
}

fn id_zones(groups: &[Group]) -> VortexResult<Cell<ZoneTable>> {
    let mut end = 0;
    let ends: Arc<[u64]> = groups.iter().map(|g| { end += g.rows; end }).collect();
    let columns = ZoneColumns {
        min: Some(PrimitiveArray::from_iter(groups.iter().map(|g| g.id_min)).into_array()),
        upper: Some(InclusiveUpper(PrimitiveArray::from_iter(groups.iter().map(|g| g.id_max)).into_array())),
        min_exact: Some(vortex_mask::Mask::new_true(groups.len())),
        max_exact: Some(vortex_mask::Mask::new_true(groups.len())),
        ..Default::default()
    };
    let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
    let id = DType::Primitive(PType::I64, NonNullable);
    Ok(known(ZoneTable::try_new(id, ends, columns, &mut ctx)?))
}

fn deletes(file: File, g: &Group) -> VortexResult<Node> {
    if g.deletes.len == 0 {
        return Ok(Col::array(known(BoolArray::from_iter((0..g.rows).map(|_| false)).into_array())));
    }
    let bytes = file.bytes(g.deletes.off..g.deletes.end())?;
    let rows = g.rows as usize;
    Ok(Col::array(parse(bytes, move |b| bits(&b, rows))))
}

fn bits(b: &[u8], rows: usize) -> VortexResult<vortex_array::ArrayRef> {
    vortex_ensure!(b.len() * 8 >= rows, "bitmap too short");
    Ok(BoolArray::from_iter((0..rows).map(|i| b[i / 8] >> (i % 8) & 1 == 1)).into_array())
}

fn range(file: File, r: Range64) -> VortexResult<Bytes> { file.bytes(r.off..r.end()) }

fn group(file: File, g: &Group) -> VortexResult<Node<true>> {
    let rows = g.rows as usize;
    let id = Col::leaf(parse(range(file, g.id)?, Ok), &Fixed::<i64>::new().shared(), known(CutCost::Anywhere));

    let codes_index = range(file, g.codes_index)?;
    let base = g.codes.off;
    let codes = any_of([parse(codes_index, move |ix| {
        Ok(concat(Ends::pairs(file, base, pairs(&ix)?)?, each(|p: Part| {
            Ok(Col::array(parse(p.bytes.expect("byte ends"), |b| {
                Ok(PrimitiveArray::new(
                    Buffer::from_iter(b.chunks_exact(2).map(|v| u16::from_le_bytes(v.try_into().unwrap()))),
                    Validity::NonNullable,
                ).into_array())
            })))
        })))
    }).into()]);
    let entries = Col::new(DType::Utf8(NonNullable), Exact(g.dict_len), Col::array(parse(range(file, g.dict)?, |b| {
        let strings = strings(&b)?;
        Ok(VarBinViewArray::from_iter_str(strings).into_array())
    })))?;
    let present = Col::array(parse(range(file, g.present)?, move |b| bits(&b, rows)));
    let vocabulary = parse(range(file, g.dict)?, |b| {
        let set: HashSet<String> = strings(&b)?.into_iter().collect();
        Ok(Bloom::new(move |s| s.as_utf8().value().is_some_and(|v| !set.contains(v.as_str()))))
    }).cell();
    let city = nullable(dict(Integer(DType::Primitive(PType::U16, NonNullable), codes), entries), Present(present))
        .evidence([], Evidence::Bloom(vocabulary));

    let price_index = range(file, g.price_index)?;
    let pbase = g.price.off;
    let decoder = PriceDecoder.shared();
    let price = any_of([parse(price_index, move |ix| {
        let decoder = decoder.clone();
        Ok(concat(Ends::pairs(file, pbase, pairs(&ix)?)?, each(move |p: Part| {
            Ok(Col::leaf(parse(p.bytes.expect("byte ends"), PriceDecoder::open), &decoder, known(CutCost::Whole)))
        })))
    }).into()]);

    let offsets = Integer(
        DType::Primitive(PType::U32, NonNullable),
        Col::leaf(parse(range(file, g.offsets)?, Ok), &Fixed::<u32>::new().shared(), known(CutCost::Anywhere)),
    );
    let elements = Col::new(
        DType::Primitive(PType::I32, NonNullable),
        Exact(g.element_count),
        Col::leaf(parse(range(file, g.elements)?, Ok), &Fixed::<i32>::new().shared(), known(CutCost::Anywhere)),
    )?;
    let tags = list(offsets, None, elements);
    Ok(structure(vec![id, city, price, tags]))
}

/// (cumulative rows, cumulative bytes) per page.
fn pairs(ix: &[u8]) -> VortexResult<Vec<(u64, u64)>> {
    let mut c = Cursor::new(ix);
    (0..ix.len() / 16).map(|_| Ok((c.u64()?, c.u64()?))).collect()
}

/// A dictionary page: `u32 count`, then `u32 len, bytes` each.
fn strings(b: &[u8]) -> VortexResult<Vec<String>> {
    let n = Cursor::new(b).u32()?;
    let mut out = Vec::with_capacity(n as usize);
    let mut rest = &b[4..];
    for _ in 0..n {
        vortex_ensure!(rest.len() >= 4, "dictionary truncated");
        let len = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
        vortex_ensure!(rest.len() >= 4 + len, "dictionary truncated");
        out.push(String::from_utf8(rest[4..4 + len].to_vec()).map_err(|e| vortex_error::vortex_err!("{e}"))?);
        rest = &rest[4 + len..];
    }
    Ok(out)
}
