//! Pages where every value is the same or null.

use std::sync::Arc;

use bytes::{Buf, Bytes};
use lance_encoding::buffer::LanceBuffer;
use lance_encoding::compression::{DecompressionStrategy, DefaultDecompressionStrategy};
use lance_encoding::data::{AllNullDataBlock, BlockInfo, DataBlock, FixedWidthDataBlock, VariableWidthBlock};
use lance_encoding::decoder::PageInfo;
use lance_encoding::format::metadata::ConstantLayout;
use scandal_next::plan::{Cell, ColumnPlan as Plan, Span, Step};
use vortex_array::dtype::{DType, PType};
use vortex_array::arrays::{ConstantArray, PrimitiveArray};
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_ensure};

use crate::external;
use crate::page::{Pages, check_flat};
use crate::values::{array, levels, raw_levels};

/// The value buffers of an array with this one value, which come after the number and the length of each.
fn stored(pages: &Pages, mut bytes: Bytes) -> VortexResult<ArrayRef> {
    vortex_ensure!(bytes.len() >= 4, "a truncated Lance value");
    let count = bytes.get_u32_le() as usize;
    vortex_ensure!((1..=2).contains(&count) && bytes.len() >= 4 * count, "a Lance value of {count} buffers");
    let sizes: Vec<_> = (0..count).map(|_| bytes.get_u32_le() as usize).collect();
    vortex_ensure!(sizes.iter().sum::<usize>() == bytes.len(), "a truncated Lance value");
    let first = bytes.split_to(sizes[0]);
    if count == 1 {
        return value(pages, first);
    }
    let block = VariableWidthBlock {
        data: LanceBuffer::from_bytes(bytes, 1),
        bits_per_offset: if first.len() == 16 { 64 } else { 32 },
        offsets: LanceBuffer::from_bytes(first, 8),
        num_values: 1,
        block_info: BlockInfo::new(),
    };
    array(DataBlock::VariableWidth(block), &pages.field, 1, None, &pages.session)
}

fn value(pages: &Pages, bytes: Bytes) -> VortexResult<ArrayRef> {
    let bits_per_value = 8 * bytes.len() as u64;
    let block = FixedWidthDataBlock { data: LanceBuffer::from_bytes(bytes, 16), bits_per_value, num_values: 1, block_info: BlockInfo::new() };
    array(DataBlock::FixedWidth(block), &pages.field, 1, None, &pages.session)
}

pub(crate) fn plan(pages: &Pages, page: &PageInfo, layout: &ConstantLayout) -> VortexResult<Plan> {
    check_flat(&layout.layers)?;
    let buffers = page.buffer_offsets_and_sizes.len();
    // The value, unless it is in the metadata, then repetition and definition levels or neither.
    let away = layout.inline_value.is_none() && buffers % 2 == 1;
    let value = match &layout.inline_value {
        Some(bytes) => {
            let of = pages.clone();
            Some(Cell::read(Cell::ready(bytes.clone()), move |bytes| {
                let value = value(&of, bytes.as_ref().clone())?;
                let weight = value.nbytes() as usize;
                Ok(Step::Ready(value, weight))
            }))
        }
        None if away => {
            let of = pages.clone();
            Some(Cell::read(pages.buffer(page, 0)?, move |data| {
                let value = stored(&of, Bytes::copy_from_slice(data))?;
                let weight = value.nbytes() as usize;
                Ok(Step::Ready(value, weight))
            }))
        }
        None => None,
    };
    let last = if value.is_some() && buffers >= 2 { Some(pages.buffer(page, buffers - 1)?) } else { None };
    let definitions = last.filter(|levels| levels.len > 0);
    let strategy = DefaultDecompressionStrategy::default();
    let encoding = definitions.and(layout.def_compression.as_ref()).map(|encoding| strategy.create_block_decompressor(encoding)).transpose().map_err(external)?;
    let Some(value) = value else {
        let pages = pages.clone();
        let rows = page.num_rows;
        return Ok(Plan::array(rows, pages.dtype.clone(), Vec::<Span>::new(), move |_| {
            let nulls = DataBlock::AllNull(AllNullDataBlock { num_values: rows });
            array(nulls, &pages.field, rows as usize, None, &pages.session)
        }));
    };
    let rows = page.num_rows;
    let nullable = pages.dtype.is_nullable() && definitions.is_some();
    let codes = Plan::array(rows, DType::Primitive(PType::U8, nullable.into()), definitions, move |data| {
        let Some(data) = data else { return Ok(ConstantArray::new(0u8, rows as usize).into_array()) };
        let levels = match &encoding {
            Some(encoding) => levels(&**encoding, LanceBuffer::from_bytes(data.clone().into_bytes(), 2), rows)?,
            None => raw_levels(data),
        };
        vortex_ensure!(levels.len() as u64 == rows, "Lance levels do not cover their page");
        if !nullable {
            vortex_ensure!(levels.iter().all(|&l| l == 0), "null in required Lance column");
            return Ok(ConstantArray::new(0u8, rows as usize).into_array());
        }
        Ok(PrimitiveArray::from_option_iter(levels.iter().map(|&l| (l == 0).then_some(0u8))).into_array())
    });
    let value = Plan::array(1, pages.dtype.clone(), value, |a| Ok(a.as_ref().clone()));
    Plan::dict(Arc::new(codes), Arc::new(value))
}
