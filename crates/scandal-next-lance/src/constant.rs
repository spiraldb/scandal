//! Pages where every value is the same or null.

use std::sync::Arc;
use vortex_error::VortexExpect;

use bytes::{Buf, Bytes};
use lance_encoding::buffer::LanceBuffer;
use lance_encoding::compression::{DecompressionStrategy, DefaultDecompressionStrategy};
use lance_encoding::data::{
    AllNullDataBlock, BlockInfo, DataBlock, FixedWidthDataBlock, VariableWidthBlock,
};
use lance_encoding::decoder::PageInfo;
use lance_encoding::format::metadata::ConstantLayout;
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::plan::{Cell, ColumnPlan as Plan, Evidence, Span, Step};
use vortex_array::arrays::{ConstantArray, PrimitiveArray};
use vortex_array::dtype::{DType, PType};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure};

use crate::external;
use crate::nested::Parts;
use crate::page::{Pages, check_flat};
use crate::values::{array, levels, raw_levels};
use lance_encoding::format::EncodingUtils;
use lance_encoding::repdef::max_visible_level;
use vortex_array::scalar::Scalar;

/// The value buffers of an array with this one value, which come after the number and the length of each.
fn stored(pages: &Pages, mut bytes: Bytes) -> VortexResult<ArrayRef> {
    vortex_ensure!(bytes.len() >= 4, "a truncated Lance value");
    let count = bytes.get_u32_le() as usize;
    vortex_ensure!(
        (1..=2).contains(&count) && bytes.len() >= 4 * count,
        "a Lance value of {count} buffers"
    );
    let sizes: Vec<_> = (0..count).map(|_| bytes.get_u32_le() as usize).collect();
    vortex_ensure!(
        sizes.iter().sum::<usize>() == bytes.len(),
        "a truncated Lance value"
    );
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
    array(
        DataBlock::VariableWidth(block),
        &pages.field,
        1,
        None,
        &pages.session,
    )
}

fn value(pages: &Pages, bytes: Bytes) -> VortexResult<ArrayRef> {
    let bits_per_value = 8 * bytes.len() as u64;
    let block = FixedWidthDataBlock {
        data: LanceBuffer::from_bytes(bytes, 16),
        bits_per_value,
        num_values: 1,
        block_info: BlockInfo::new(),
    };
    array(
        DataBlock::FixedWidth(block),
        &pages.field,
        1,
        None,
        &pages.session,
    )
}

pub(crate) fn plan(pages: &Pages, page: &PageInfo, layout: &ConstantLayout) -> VortexResult<Plan> {
    check_flat(&layout.layers)?;
    let (value, away) = scalar(pages, page, layout)?;
    let buffers = page.buffer_offsets_and_sizes.len();
    let last = if value.is_some() && buffers >= 2 {
        Some(pages.buffer(page, buffers - 1)?)
    } else {
        None
    };
    let definitions = last.filter(|levels| levels.len > 0);
    let strategy = DefaultDecompressionStrategy::default();
    let encoding = definitions
        .and(layout.def_compression.as_ref())
        .map(|encoding| strategy.create_block_decompressor(encoding))
        .transpose()
        .map_err(external)?;
    let dtype = pages.dtype.clone();
    let session = pages.session.clone();
    let rows = page.num_rows;
    let Some(value) = value else {
        let pages = pages.clone();
        let table = Cell::zones(Cell::ready(rows), move |&n| {
            let zone = Zone {
                null_count: Some(n),
                nan_count: Some(0),
                ..Zone::default()
            };
            ZoneTable::from_zones(
                dtype.clone(),
                [n].into(),
                &[zone],
                &mut ExecutionCtx::new(session.clone()),
            )
        });
        return Ok(
            Plan::array(rows, pages.dtype.clone(), Vec::<Span>::new(), move |_| {
                let nulls = DataBlock::AllNull(AllNullDataBlock { num_values: rows });
                array(
                    nulls,
                    &pages.field,
                    usize::try_from(rows)?,
                    None,
                    &pages.session,
                )
            })
            .with_evidence(Evidence::zones(table)),
        );
    };
    let nullable = pages.dtype.is_nullable() && definitions.is_some();
    let codes = Plan::array(
        rows,
        DType::Primitive(PType::U8, nullable.into()),
        definitions,
        move |data| {
            let Some(data) = data else {
                return Ok(ConstantArray::new(0u8, usize::try_from(rows)?).into_array());
            };
            let levels = match &encoding {
                Some(encoding) => levels(
                    &**encoding,
                    LanceBuffer::from_bytes(data.clone().into_bytes(), 2),
                    rows,
                )?,
                None => raw_levels(data),
            };
            vortex_ensure!(
                levels.len() as u64 == rows,
                "Lance levels do not cover their page"
            );
            if !nullable {
                vortex_ensure!(
                    levels.iter().all(|&l| l == 0),
                    "null in required Lance column"
                );
                return Ok(ConstantArray::new(0u8, usize::try_from(rows)?).into_array());
            }
            Ok(
                PrimitiveArray::from_option_iter(levels.iter().map(|&l| (l == 0).then_some(0u8)))
                    .into_array(),
            )
        },
    );
    let entries = Plan::array(1, pages.dtype.clone(), value.clone(), |a| {
        Ok(a.as_ref().clone())
    });
    let plan = Plan::dict(Arc::new(codes), Arc::new(entries))?;
    // Definition levels can hide every occurrence of the sole entry.
    if definitions.is_some() || away {
        return Ok(plan);
    }
    let table = Cell::zones(value, move |a| {
        let mut ctx = ExecutionCtx::new(session.clone());
        let scalar = a.execute_scalar(0, &mut ctx)?;
        let nan = dtype.is_float() && scalar.as_primitive().is_nan();
        let zone = Zone {
            min: Some(scalar.clone()),
            upper: Some(InclusiveUpper(scalar)),
            min_exact: true,
            max_exact: true,
            null_count: Some(0),
            nan_count: Some(if nan { rows } else { 0 }),
            ..Zone::default()
        };
        ZoneTable::from_zones(dtype.clone(), [rows].into(), &[zone], &mut ctx)
    });
    Ok(plan.with_evidence(Evidence::zones(table)))
}

fn scalar(
    pages: &Pages,
    page: &PageInfo,
    layout: &ConstantLayout,
) -> VortexResult<(Option<Cell<ArrayRef>>, bool)> {
    let buffers = page.buffer_offsets_and_sizes.len();
    // The value, unless it is in the metadata, then repetition and definition levels or neither.
    let away = layout.inline_value.is_none() && buffers % 2 == 1;
    let value = match &layout.inline_value {
        Some(bytes) => {
            let of = pages.clone();
            Some(Cell::read(Cell::ready(bytes.clone()), move |bytes| {
                let value = value(&of, bytes.as_ref().clone())?;
                let weight =
                    usize::try_from(value.nbytes()).vortex_expect("buffer fits the address space");
                Ok(Step::Ready(value, weight))
            }))
        }
        None if away => {
            let of = pages.clone();
            Some(Cell::read(pages.buffer(page, 0)?, move |data| {
                let value = stored(&of, Bytes::copy_from_slice(data))?;
                let weight =
                    usize::try_from(value.nbytes()).vortex_expect("buffer fits the address space");
                Ok(Step::Ready(value, weight))
            }))
        }
        None => None,
    };
    Ok((value, away))
}

pub(crate) fn nested(
    pages: &Pages,
    page: &PageInfo,
    layout: &ConstantLayout,
) -> VortexResult<Cell<Parts>> {
    let rows = page.num_rows;
    let mut required = pages.clone();
    required.dtype = pages.dtype.as_nonnullable();
    required.field = pages.field.clone().with_nullable(false);
    let (value, away) = scalar(&required, page, layout)?;
    let stream = |i: usize| {
        if i >= page.buffer_offsets_and_sizes.len() {
            return Ok(None);
        }
        pages
            .buffer(page, i)
            .map(|span| (span.len != 0).then_some(span))
    };
    let inputs = (stream(usize::from(away))?, stream(usize::from(away) + 1)?);
    let strategy = DefaultDecompressionStrategy::default();
    let rep = layout
        .rep_compression
        .as_ref()
        .map(|e| strategy.create_block_decompressor(e))
        .transpose()
        .map_err(external)?;
    let def = layout
        .def_compression
        .as_ref()
        .map(|e| strategy.create_block_decompressor(e))
        .transpose()
        .map_err(external)?;
    let (nr, nd) = (layout.num_rep_values, layout.num_def_values);
    let pages = pages.clone();
    let layers = layout.layers.clone();
    let visible = max_visible_level(
        &layers
            .iter()
            .copied()
            .map(EncodingUtils::repdef_layer_to_def_interp)
            .collect::<Vec<_>>(),
    );
    Ok(Cell::read(inputs, move |(r, d)| {
        let read = |codec: &Option<Box<dyn lance_encoding::compression::BlockDecompressor>>,
                    buf: &vortex_buffer::ByteBuffer,
                    count| {
            match codec {
                Some(c) => levels(
                    &**c,
                    LanceBuffer::from_bytes(buf.clone().into_bytes(), 2),
                    count,
                ),
                None => Ok(raw_levels(buf)),
            }
        };
        let rep = r.map(|b| read(&rep, b, nr)).transpose()?;
        let mut def = d.map(|b| read(&def, b, nd)).transpose()?;
        if value.is_none() && def.is_none() {
            // Without an explicit definition stream the constant is null
            // at the outermost nullable item, once per repetition.
            let count = rep.as_ref().map_or(usize::try_from(rows)?, Vec::len);
            def = Some(vec![visible; count]);
        }
        let items = def.as_ref().map_or_else(
            || rep.as_ref().map_or(rows, |v| v.len() as u64),
            |v| v.iter().filter(|&&level| level <= visible).count() as u64,
        );
        let ty = required.dtype.clone();
        let values = match &value {
            Some(value) => {
                let session = required.session.clone();
                Plan::array(items, ty, value.clone(), move |v| {
                    let scalar = v.execute_scalar(0, &mut ExecutionCtx::new(session.clone()))?;
                    Ok(ConstantArray::new(scalar, usize::try_from(items)?).into_array())
                })
            }
            None => {
                let empty = ConstantArray::new(Scalar::default_value(&ty), usize::try_from(items)?)
                    .into_array();
                Plan::array(items, ty, Vec::<Span>::new(), move |_| Ok(empty.clone()))
            }
        };
        let parts = Parts::new(&pages, rows, &layers, rep, def, vec![values], None)?;
        Ok(Step::Ready(
            parts,
            (usize::try_from(rows)? + 1) * 8 + usize::try_from(items)?,
        ))
    }))
}
