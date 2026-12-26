//! Pages where every value is the same or null.

use std::sync::Arc;

use bytes::{Buf, Bytes};
use lance_encoding::buffer::LanceBuffer;
use lance_encoding::compression::{BlockDecompressor, DecompressionStrategy, DefaultDecompressionStrategy};
use lance_encoding::data::{AllNullDataBlock, BlockInfo, DataBlock, FixedWidthDataBlock, VariableWidthBlock};
use lance_encoding::decoder::PageInfo;
use lance_encoding::format::metadata::ConstantLayout;
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::plan::{Bound, Cell, Codec, Evidence, Opening, ColumnPlan as Plan, Run, Span, Step};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use crate::external;
use crate::page::{Pages, check_flat};
use crate::values::{Validity, array, coded, levels, raw_levels};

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

struct Constant { pages: Pages, rows: u64, encoding: Option<Box<dyn BlockDecompressor>> }

struct Block { value: Option<Arc<ArrayRef>>, levels: Option<Vec<u16>> }

impl Codec for Constant {
    type Inputs = (Option<Span>, Option<Cell<ArrayRef>>);
    type Opened = Block;
    fn dtype(&self) -> DType { self.pages.dtype.clone() }

    fn open(&self, _: u32, (data, value): Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let levels = data.map(|data| match &self.encoding {
            Some(encoding) => levels(&**encoding, LanceBuffer::from_bytes(data.clone().into_bytes(), 2), self.rows),
            None => Ok(raw_levels(data)),
        }).transpose()?;
        vortex_ensure!(levels.as_ref().is_none_or(|levels| levels.len() as u64 == self.rows), "Lance levels do not cover their page");
        let weight = levels.as_ref().map_or(0, |levels| 2 * levels.len());
        Ok(Step::Ready(Block { value, levels }, weight))
    }

    fn decode(&self, run: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let (mut validity, mut value, mut keep) = (Validity::default(), None, vec![]);
        for piece in run.iter() {
            let block = piece.opened;
            value = value.or(block.value.as_deref());
            match &block.levels {
                Some(levels) => validity.levels(&levels[piece.rows.start as usize..piece.rows.end as usize]),
                None => validity.valid(piece.mask.len()),
            }
            keep.push(piece.mask.clone());
        }
        let keep = Mask::concat(keep.iter())?;
        let Some(value) = value else {
            let nulls = DataBlock::AllNull(AllNullDataBlock { num_values: keep.true_count() as u64 });
            return array(nulls, &self.pages.field, keep.true_count(), None, &self.pages.session);
        };
        let codes = FixedWidthDataBlock { data: LanceBuffer::all_unset(keep.len()), bits_per_value: 8, num_values: keep.len() as u64, block_info: BlockInfo::new() };
        let rows = keep.len();
        coded(DataBlock::FixedWidth(codes), value, rows, validity.finish(), keep, &self.pages.field, &self.pages.session)
    }
}

pub(crate) fn plan(pages: &Pages, page: &PageInfo, layout: &ConstantLayout) -> VortexResult<Plan> {
    check_flat(&layout.layers)?;
    let buffers = page.buffer_offsets_and_sizes.len();
    // The value, unless it is in the metadata, then repetition and definition levels or neither.
    let away = layout.inline_value.is_none() && buffers % 2 == 1;
    let inline = layout.inline_value.clone().map(|bytes| value(pages, bytes)).transpose()?;
    let value = match &inline {
        Some(array) => Some(Cell::ready(array.clone())),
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
    let levels = last.filter(|levels| levels.len > 0);
    let strategy = DefaultDecompressionStrategy::default();
    let encoding = levels.and(layout.def_compression.as_ref()).map(|encoding| strategy.create_block_decompressor(encoding)).transpose().map_err(external)?;
    let codec = Arc::new(Constant { pages: pages.clone(), rows: page.num_rows, encoding });
    let plan = Plan::leaf(page.num_rows, codec.leaf(0, (levels, value.clone())));
    // ConstantLayout with no value is all null. Otherwise definition
    // levels can still hide every occurrence of the inline value.
    let mut ctx = ExecutionCtx::new(pages.session.clone());
    let zone = if value.is_none() {
        Zone { null_count: Some(page.num_rows), nan_count: Some(0), ..Zone::default() }
    } else {
        let scalar = inline.map(|a| a.execute_scalar(0, &mut ctx)).transpose()?;
        let valid = levels.is_none();
        let nan_count = scalar.as_ref().and_then(|v| {
            if !v.dtype().is_float() || !v.as_primitive().is_nan() { Some(0) }
            else { valid.then_some(page.num_rows) }
        });
        Zone {
            min: scalar.clone(), upper: scalar.map(InclusiveUpper),
            min_exact: valid, max_exact: valid, null_count: valid.then_some(0), nan_count,
            ..Zone::default()
        }
    };
    let table = ZoneTable::from_zones(pages.dtype.clone(), [page.num_rows].into(), &[zone], &mut ctx)?;
    let plan = plan.with_evidence(Evidence::zones(Cell::ready(table)));
    Ok(match value {
        Some(value) => plan.with_evidence(Evidence::values(value)),
        None => plan,
    })
}
