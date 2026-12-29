//! Pages of large values, each of which can be read alone. A value follows a control word, which
//! says whether it is null, and its length if the type has no fixed width. A second buffer then
//! holds where each row ends.

use std::sync::Arc;
use vortex_error::VortexExpect;

use lance_encoding::buffer::LanceBuffer;
use lance_encoding::compression::{
    DecompressionStrategy, DefaultDecompressionStrategy, FixedPerValueDecompressor,
    VariablePerValueDecompressor,
};
use lance_encoding::data::{BlockInfo, DataBlock, FixedWidthDataBlock, VariableWidthBlock};
use lance_encoding::decoder::PageInfo;
use lance_encoding::format::metadata::FullZipLayout;
use lance_encoding::format::metadata::full_zip_layout::Details;
use lance_encoding::repdef::ControlWordParser;
use scandal_next::plan::{Bound, Cell, Codec, ColumnPlan as Plan, Opening, Run, Span, Step};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use crate::external;
use crate::nested::{Blocks, Parts};
use crate::page::{Pages, check_flat, part};
use crate::values::{Validity, array};

enum Kind {
    /// Every row has this many bytes, its control word included.
    Fixed {
        stride: usize,
        values: Box<dyn FixedPerValueDecompressor>,
    },
    /// Bytes of a length, and of an offset after unzipping.
    Variable {
        width: usize,
        values: Box<dyn VariablePerValueDecompressor>,
    },
}

/// One allocation per page and not per leaf, so that all its leaves decode together.
struct Zipped {
    pages: Pages,
    control: usize,
    words: ControlWordParser,
    kind: Kind,
}

fn word(bytes: &[u8]) -> u64 {
    match bytes {
        [a, b, c, d] => u64::from(u32::from_le_bytes([*a, *b, *c, *d])),
        [a, b, c, d, e, f, g, h] => u64::from_le_bytes([*a, *b, *c, *d, *e, *f, *g, *h]),
        _ => bytes
            .iter()
            .rev()
            .fold(0, |sum, &b| sum << 8 | u64::from(b)),
    }
}

impl Zipped {
    #[inline]
    fn record<'a>(
        &self,
        bytes: &'a [u8],
        at: &mut usize,
        repetition: &mut Vec<u16>,
        definition: &mut Vec<u16>,
        visible: u16,
    ) -> VortexResult<Option<&'a [u8]>> {
        let cut = || vortex_err!("a truncated Lance value");
        let rest = bytes
            .get(*at..)
            .filter(|rest| rest.len() >= self.control)
            .ok_or_else(cut)?;
        let level = if self.control == 0 {
            0
        } else {
            self.words.parse(rest, repetition, definition);
            *at += self.control;
            definition.last().copied().unwrap_or_default()
        };
        if level > visible {
            return Ok(None);
        }
        let rest = &rest[self.control..];
        let value = match self.kind {
            Kind::Fixed { stride, .. } => rest.get(..stride - self.control).ok_or_else(cut)?,
            Kind::Variable { .. } if level != 0 => &[][..],
            Kind::Variable { width, .. } => {
                let len = usize::try_from(word(rest.get(..width).ok_or_else(cut)?))?;
                let value = rest[width..].get(..len).ok_or_else(cut)?;
                *at += width;
                value
            }
        };
        *at += value.len();
        Ok(Some(value))
    }
}

impl Codec for Zipped {
    type Inputs = Span;
    type Opened = bytes::Bytes;
    fn dtype(&self) -> DType {
        self.pages.dtype.clone()
    }

    fn open(&self, rows: u32, data: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let bytes = data.clone().into_bytes();
        // A refined variable-width run must cover exactly its declared rows,
        // even when the first batch selects only a prefix of the run.
        if rows != 0 {
            let (mut at, mut repetition, mut definition) = (0, vec![], vec![]);
            for _ in 0..rows {
                self.record(&bytes, &mut at, &mut repetition, &mut definition, u16::MAX)?;
                definition.clear();
            }
            vortex_ensure!(
                at == bytes.len(),
                "trailing data in a Lance run of {rows} rows"
            );
        }
        let weight = bytes.len();
        Ok(Step::Ready(bytes, weight))
    }

    fn decode(&self, run: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let (mut rows, mut validity, mut data, mut offsets) =
            (0_u64, Validity::default(), vec![], vec![]);
        let (mut repetition, mut definition) = (vec![], vec![]);
        // The fixed payload is known exactly. Spare capacity from geometric
        // growth would follow the vectors into scatter or force another copy.
        let selected = run
            .iter()
            .try_fold(0usize, |n, p| n.checked_add(p.mask.true_count()))
            .ok_or_else(|| vortex_err!("Lance selection overflow"))?;
        if let Kind::Fixed { stride, .. } = self.kind {
            let bytes = selected
                .checked_mul(stride - self.control)
                .ok_or_else(|| vortex_err!("Lance vector size overflow"))?;
            data.try_reserve_exact(bytes).map_err(external)?;
        } else if let Kind::Variable { width, .. } = self.kind {
            let bytes = selected
                .checked_add(1)
                .and_then(|n| n.checked_mul(width))
                .ok_or_else(|| vortex_err!("Lance offsets overflow"))?;
            offsets.try_reserve_exact(bytes).map_err(external)?;
        }
        for piece in run.iter() {
            let bytes = piece.opened;
            let mut at = 0;
            let all = piece.mask.all_true();
            if self.control == 0
                && all
                && let Kind::Fixed { stride, .. } = self.kind
            {
                let start = byte_offset(piece.rows.start, stride)?;
                let end = byte_offset(piece.rows.end, stride)?;
                data.extend_from_slice(
                    bytes
                        .get(start..end)
                        .ok_or_else(|| vortex_err!("short Lance run"))?,
                );
                rows += piece.rows.end - piece.rows.start;
                continue;
            }
            for row in 0..piece.rows.end {
                let keep = row >= piece.rows.start
                    && (all || piece.mask.value(usize::try_from(row - piece.rows.start)?));
                if let Kind::Fixed { stride, .. } = self.kind {
                    if !keep {
                        continue;
                    }
                    at = byte_offset(row, stride)?;
                }
                let value =
                    self.record(bytes, &mut at, &mut repetition, &mut definition, u16::MAX)?;
                let null = definition.pop().is_some_and(|l| l != 0);
                if keep {
                    if let Kind::Variable { width, .. } = self.kind {
                        offsets.extend_from_slice(&(data.len() as u64).to_le_bytes()[..width])
                    }
                    data.extend_from_slice(value.vortex_expect("flat record"));
                    if self.control != 0 {
                        validity.levels(&[u16::from(null)]);
                    }
                    rows += 1;
                }
            }
        }
        if rows == 0 {
            return Ok(Canonical::empty(&self.pages.dtype).into_array());
        }
        self.values(rows, data, offsets, validity)
    }
}

impl Zipped {
    fn values(
        &self,
        rows: u64,
        data: Vec<u8>,
        mut offsets: Vec<u8>,
        validity: Validity,
    ) -> VortexResult<ArrayRef> {
        let block = match &self.kind {
            Kind::Fixed { stride, values } => {
                let bits_per_value = 8 * (stride - self.control) as u64;
                values.decompress(
                    FixedWidthDataBlock {
                        data: LanceBuffer::from(data),
                        bits_per_value,
                        num_values: rows,
                        block_info: BlockInfo::new(),
                    },
                    rows,
                )
            }
            Kind::Variable { width, values } => {
                vortex_ensure!(
                    *width == 8 || i32::try_from(data.len()).is_ok(),
                    "more than 2 GB of strings in one batch"
                );
                offsets.extend_from_slice(&(data.len() as u64).to_le_bytes()[..*width]);
                values.decompress(VariableWidthBlock {
                    data: LanceBuffer::from(data),
                    offsets: LanceBuffer::from(offsets),
                    bits_per_offset: 8 * u8::try_from(*width)?,
                    num_values: rows,
                    block_info: BlockInfo::new(),
                })
            }
        };
        let block: DataBlock = block.map_err(external)?;
        array(
            block,
            &self.pages.field,
            usize::try_from(rows)?,
            validity.finish(),
            &self.pages.session,
        )
    }
}

pub(crate) fn plan(pages: &Pages, page: &PageInfo, layout: &FullZipLayout) -> VortexResult<Plan> {
    check_flat(&layout.layers)?;
    let rows = page.num_rows;
    let codec = Arc::new(zipped(pages, layout)?);
    let data = pages.buffer(page, 0)?;
    let stride = if let Kind::Fixed { stride, .. } = codec.kind {
        // Bound all refined row offsets before building the per-row layout.
        vortex_ensure!(
            byte_offset(rows, stride)? <= data.len as usize,
            "short Lance fixed page"
        );
        Some(stride as u64)
    } else {
        None
    };
    let dtype = pages.dtype.clone();
    let leaf = move |rows, span, indexed_rows| Plan::leaf(rows, codec.leaf(indexed_rows, span));
    let whole = leaf(rows, data, 0);
    if let Some(stride) = stride {
        // Fixed records need no offset index. The engine can still read the whole page.
        return whole.with_refine(Cell::read(Cell::ready(stride), move |stride| {
            let stride = *stride;
            let row_ends: Arc<[u64]> = (1..=rows).collect();
            let weight = size_of_val(&*row_ends);
            let leaf = leaf.clone();
            let plan = Plan::lazy(dtype.clone(), row_ends, move |i| {
                let start = i as u64;
                let end = start + 1;
                Ok(Arc::new(leaf(
                    end - start,
                    part(data, start * stride..end * stride)?,
                    0,
                )))
            })?;
            Ok(Step::Ready(Arc::new(plan), weight))
        }));
    }
    if page.buffer_offsets_and_sizes.len() < 2 {
        return Ok(whole);
    }
    let index = pages.buffer(page, 1)?;
    let width = u64::from(index.len) / (rows + 1);
    vortex_ensure!(
        (1..=8).contains(&width) && width * (rows + 1) == u64::from(index.len),
        "a Lance index of {} bytes for {rows} rows",
        index.len
    );
    let words =
        Cell::read(index, |b| Ok(Step::Ready(b.clone(), b.len()))).keyed_range::<Zipped>(index, 0);
    whole.with_refine(Cell::read(words, move |words| {
        // One offset per row, and the end of the last.
        let mut offsets = words.chunks_exact(usize::try_from(width)?).map(word);
        vortex_ensure!(
            offsets.next() == Some(0),
            "a Lance index must start at zero"
        );
        let mut previous = 0;
        for offset in offsets.clone() {
            vortex_ensure!(
                offset > previous && offset <= u64::from(data.len),
                "invalid Lance row end {offset}"
            );
            previous = offset;
        }
        vortex_ensure!(
            previous == u64::from(data.len),
            "a Lance index does not cover its page"
        );
        let ends: Vec<_> = offsets.collect();
        let row_ends: Arc<[u64]> = (1..=rows).collect();
        let weight = size_of_val(&*ends) + size_of_val(&*row_ends);
        let leaf = leaf.clone();
        let children = move |i: usize| {
            let start = i.checked_sub(1).map_or(0, |prev| ends[prev]);
            Ok(Arc::new(leaf(1, part(data, start..ends[i])?, 1)))
        };
        Ok(Step::Ready(
            Arc::new(Plan::lazy(dtype.clone(), row_ends, children)?),
            weight,
        ))
    }))
}

fn zipped(pages: &Pages, layout: &FullZipLayout) -> VortexResult<Zipped> {
    let strategy = DefaultDecompressionStrategy::default();
    let words = ControlWordParser::new(layout.bits_rep.try_into()?, layout.bits_def.try_into()?);
    let control = words.bytes_per_word();
    let (Some(encoding), Some(details)) = (&layout.value_compression, &layout.details) else {
        vortex_bail!("a Lance page without an encoding")
    };
    let kind = match details {
        Details::BitsPerValue(_) => {
            let values = strategy
                .create_fixed_per_value_decompressor(encoding)
                .map_err(external)?;
            let bits = values.bits_per_value();
            vortex_ensure!(
                bits > 0 && bits % 8 == 0,
                "Lance values of {bits} bits in a zipped page"
            );
            Kind::Fixed {
                stride: control + usize::try_from(bits / 8)?,
                values,
            }
        }
        Details::BitsPerOffset(bits) => {
            vortex_ensure!([32, 64].contains(bits), "Lance lengths of {bits} bits");
            Kind::Variable {
                width: *bits as usize / 8,
                values: strategy
                    .create_variable_per_value_decompressor(encoding)
                    .map_err(external)?,
            }
        }
    };
    Ok(Zipped {
        pages: pages.clone(),
        control,
        words,
        kind,
    })
}

pub(crate) fn nested(
    pages: &Pages,
    page: &PageInfo,
    layout: &FullZipLayout,
) -> VortexResult<Cell<Blocks>> {
    let rows = page.num_rows;
    let required = pages.required();
    let codec = Arc::new(zipped(&required, layout)?);
    let layers: Arc<[i32]> = layout.layers.clone().into();
    let visible = Parts::visible(&layers);
    let data = pages.buffer(page, 0)?;
    let index = (page.buffer_offsets_and_sizes.len() > 1)
        .then(|| pages.buffer(page, 1))
        .transpose()?;
    Ok(Cell::read(index, move |index| {
        let offsets = if let Some(index) = index {
            let width = index.len() / usize::try_from(rows.saturating_add(1))?;
            vortex_ensure!(matches!(width, 1 | 2 | 4 | 8), "invalid Lance row index");
            index.chunks_exact(width).map(word).collect::<Vec<_>>()
        } else if let Kind::Fixed { stride, .. } = codec.kind {
            (0..=rows).map(|i| i * stride as u64).collect()
        } else {
            vortex_bail!("missing Lance row index")
        };
        vortex_ensure!(
            offsets.len() as u64 == rows + 1
                && offsets.first() == Some(&0)
                && offsets.is_sorted()
                && offsets.last() == Some(&u64::from(data.len)),
            "invalid Lance full zip extent"
        );
        let weight = size_of_val(offsets.as_slice());
        let (codec, layers, required) = (Arc::clone(&codec), Arc::clone(&layers), required.clone());
        let records = Blocks::Records(Box::new(move |rows| {
            let start = offsets[usize::try_from(rows.start)?];
            let end = offsets[usize::try_from(rows.end)?];
            let (codec, layers, required) =
                (Arc::clone(&codec), Arc::clone(&layers), required.clone());
            let parts = Cell::read(part(data, start..end)?, move |data| {
                let (mut rep, mut def, mut at) = (Vec::new(), Vec::new(), 0);
                let mut ranges = Vec::new();
                while at < data.len() {
                    if let Some(value) = codec.record(data, &mut at, &mut rep, &mut def, visible)? {
                        ranges.push(at - value.len()..at);
                    }
                }
                vortex_ensure!(at == data.len(), "incorrect Lance full zip extent");
                let items = ranges.len() as u64;
                let bytes = data.clone();
                let codec = Arc::clone(&codec);
                let values = Plan::array(
                    items,
                    required.dtype.clone(),
                    Vec::<Span>::new(),
                    move |_| {
                        let (mut data, mut offsets) = (vec![], vec![]);
                        for range in &ranges {
                            if let Kind::Variable { width, .. } = codec.kind {
                                offsets
                                    .extend_from_slice(&(data.len() as u64).to_le_bytes()[..width]);
                            }
                            data.extend_from_slice(&bytes[range.clone()]);
                        }
                        codec.values(items, data, offsets, Validity::default())
                    },
                );
                let levels = |v: Vec<u16>| (!v.is_empty()).then_some(v);
                let parts = Parts::new(&layers, levels(rep), levels(def), values, None)?;
                Ok(Step::Ready(
                    parts,
                    data.len() + usize::try_from(items)? * 16,
                ))
            });
            Ok(parts)
        }));
        Ok(Step::Ready(records, weight))
    }))
}

fn byte_offset(row: u64, stride: usize) -> VortexResult<usize> {
    usize::try_from(row)?
        .checked_mul(stride)
        .ok_or_else(|| vortex_err!("Lance byte offset overflow"))
}

#[test]
fn fixed_range_cannot_wrap_into_a_short_page() {
    assert!(byte_offset((usize::MAX / 8) as u64 + 1, 8).is_err());
}
