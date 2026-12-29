//! Pages of small values: chunks of a few KB that decompress on their own, after a buffer that
//! holds the size of each. Values may be indices into a dictionary of the page.

use std::sync::Arc;
use vortex_error::VortexExpect;

use lance_encoding::buffer::LanceBuffer;
use lance_encoding::compression::{
    BlockDecompressor, DecompressionStrategy, DefaultDecompressionStrategy, MiniBlockDecompressor,
};
use lance_encoding::data::{DataBlock, DataBlockBuilder};
use lance_encoding::decoder::PageInfo;
use lance_encoding::format::metadata::MiniBlockLayout;
use scandal_next::plan::{Bound, Cell, Codec, ColumnPlan as Plan, Opening, Run, Span, Step};
use vortex_array::dtype::{DType, PType};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::external;
use crate::nested::{Block as NestedBlock, Blocks, Parts};
use crate::page::{Pages, check_flat, part};
use crate::values::{Validity, array, coded, levels};
use bytes::Buf;

const ALIGN: usize = 8;

type ChunkLayout = (
    Arc<Decoder>,
    Cell<Index>,
    Span,
    Option<Arc<Plan>>,
    Option<PType>,
);

type DecodedChunk = (Vec<LanceBuffer>, Option<Vec<u16>>, Option<Vec<u16>>);

/// Where each chunk ends, in rows and in bytes.
struct Index(Vec<(u64, u64)>);

impl Index {
    /// A word is the size of the chunk in units of 8 bytes, less one, and 4 bits of the logarithm
    /// of its rows. The last chunk has the rows that remain.
    fn parse(words: &[u8], large: bool, rows: u64, len: u64) -> VortexResult<Self> {
        let words: Vec<u32> = if large {
            words
                .as_chunks()
                .0
                .iter()
                .map(|&word| u32::from_le_bytes(word))
                .collect()
        } else {
            words
                .as_chunks()
                .0
                .iter()
                .map(|&word| u16::from_le_bytes(word).into())
                .collect()
        };
        let (mut ends, mut at) = (Vec::with_capacity(words.len()), (0, 0));
        for (i, word) in words.iter().enumerate() {
            let last = i + 1 == words.len();
            vortex_ensure!(last || word & 15 != 0, "a Lance chunk without rows");
            at = (
                if last {
                    rows
                } else {
                    at.0 + (1 << (word & 15))
                },
                at.1 + (u64::from(word >> 4) + 1) * ALIGN as u64,
            );
            vortex_ensure!(
                at.0 <= rows && at.1 <= len,
                "Lance chunk {i} ends after its page"
            );
            ends.push(at);
        }
        vortex_ensure!(
            at.0 == rows,
            "Lance chunks of {} rows in a page of {rows}",
            at.0
        );
        Ok(Self(ends))
    }

    fn start(&self, chunk: usize) -> (u64, u64) {
        chunk.checked_sub(1).map_or((0, 0), |prev| self.0[prev])
    }
}

/// Of one page.
#[derive(Debug)]
struct Decoder {
    repetition: Option<Box<dyn BlockDecompressor>>,
    levels: Option<Box<dyn BlockDecompressor>>,
    values: Box<dyn MiniBlockDecompressor>,
    buffers: usize,
    large: bool,
}

impl Decoder {
    /// A header with the number of levels and the size of each buffer, then the buffers. All are aligned.
    fn split(&self, chunk: &LanceBuffer) -> VortexResult<DecodedChunk> {
        let mut at = 0;
        let word = |cursor: &mut usize, large: bool| {
            let at = *cursor;
            let width = if large { 4 } else { 2 };
            let word = chunk
                .get(at..at + width)
                .ok_or_else(|| vortex_err!("a truncated Lance chunk"))?;
            *cursor += width;
            VortexResult::Ok(
                word.iter()
                    .rev()
                    .fold(0, |sum, &byte| sum << 8 | usize::from(byte)),
            )
        };
        let count = word(&mut at, false)? as u64;
        let rep = self
            .repetition
            .as_ref()
            .map(|_| word(&mut at, false))
            .transpose()?;
        let nulls = self
            .levels
            .as_ref()
            .map(|_| word(&mut at, false))
            .transpose()?;
        // The size table ends where the aligned payload begins. Walk
        // the two cursors together instead of allocating a sizes vector.
        let width = if self.large { 4 } else { 2 };
        vortex_ensure!(
            self.buffers <= (chunk.len() - at) / width,
            "a truncated Lance header"
        );
        let mut payload = at + self.buffers * width;
        let mut next = |len: usize| {
            let start = payload.next_multiple_of(ALIGN);
            vortex_ensure!(start + len <= chunk.len(), "a truncated Lance chunk");
            payload = start + len;
            VortexResult::Ok(chunk.slice_with_length(start, len))
        };
        let rep = rep.map(&mut next).transpose()?;
        let nulls = nulls.map(&mut next).transpose()?;
        let buffers = (0..self.buffers)
            .map(|_| next(word(&mut at, self.large)?))
            .collect::<VortexResult<Vec<_>>>()?;
        // A legacy RLE frame can contain more levels than the 16-bit
        // count records. Both streams describe the same set of levels.
        let mut inferred = None;
        for (codec, bytes) in [(&self.repetition, &rep), (&self.levels, &nulls)] {
            if let (Some(codec), Some(bytes)) = (codec, bytes)
                && let Some(n) = codec.infer_num_values(bytes).map_err(external)?
            {
                // An eight-byte frame header, then a u16 value and u8 length per run.
                const MAX_LEVELS: u64 = ((u16::MAX as u64 - 8) / 3) * u8::MAX as u64;
                vortex_ensure!(
                    n <= MAX_LEVELS
                        && n % (u64::from(u16::MAX) + 1) == count
                        && inferred.is_none_or(|prev| n == prev),
                    "inconsistent Lance level counts"
                );
                inferred = Some(n);
            }
        }
        let count = inferred.unwrap_or(count);
        let stream = |encoding: &Option<Box<dyn BlockDecompressor>>, bytes| {
            encoding
                .as_ref()
                .zip(bytes)
                .map(|(codec, bytes)| levels(&**codec, bytes, count))
                .transpose()
        };
        Ok((
            buffers,
            stream(&self.repetition, rep)?,
            stream(&self.levels, nulls)?,
        ))
    }

    fn chunk(&self, chunk: &LanceBuffer, rows: u64) -> VortexResult<(DataBlock, Option<Vec<u16>>)> {
        let (buffers, _, nulls) = self.split(chunk)?;
        vortex_ensure!(
            nulls.as_ref().is_none_or(|v| v.len() as u64 == rows),
            "wrong Lance level count"
        );
        Ok((
            self.values.decompress(buffers, rows).map_err(external)?,
            nulls,
        ))
    }
}

/// Decodes a whole page as one leaf, or individual chunks once the index is known.
struct Chunks {
    codes: Option<PType>,
    pages: Pages,
    decoder: Arc<Decoder>,
    index: Option<Arc<Index>>,
}

struct Block {
    bytes: LanceBuffer,
    index: Arc<Index>,
    first: usize,
    end: usize,
}

impl Codec for Chunks {
    type Inputs = (Span, Option<Cell<Index>>);
    type Opened = Block;

    fn block_end(&self, part: u32, row: u64) -> Option<u64> {
        // Before the index arrives assume every row can be skipped.
        let Some(index) = &self.index else {
            return Some(row + 1);
        };
        let i = part as usize;
        Some(index.0[i].0 - index.start(i).0)
    }

    fn dtype(&self) -> DType {
        if let Some(ptype) = self.codes {
            DType::Primitive(ptype, self.pages.dtype.nullability())
        } else {
            self.pages.dtype.clone()
        }
    }

    fn open(
        &self,
        part: u32,
        (data, index): Bound<'_, Self::Inputs>,
    ) -> VortexResult<Opening<Self>> {
        let part = part as usize;
        let (index, first, end) = match &self.index {
            Some(index) => (Arc::clone(index), part, part + 1),
            None => {
                let index = index.ok_or_else(|| vortex_err!("missing chunk index"))?;
                let end = index.0.len();
                (index, 0, end)
            }
        };
        let bytes = LanceBuffer::from_bytes(data.clone().into_bytes(), 1);
        let weight = bytes.len();
        Ok(Step::Ready(
            Block {
                bytes,
                index,
                first,
                end,
            },
            weight,
        ))
    }

    fn decode(&self, run: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let estimate = run
            .iter()
            .map(|piece| piece.opened.bytes.len())
            .sum::<usize>()
            * 2;
        let mut out = DataBlockBuilder::with_capacity_estimate(estimate as u64);
        let (mut validity, mut keep, mut rows) = (Validity::default(), vec![], 0);
        for piece in run.iter() {
            let block = piece.opened;
            let (base, from) = block.index.start(block.first);
            let wanted = base + piece.rows.start..base + piece.rows.end;
            let chunks = &block.index.0[..block.end];
            // Only chunks that hold a selected row are decompressed.
            let first = block
                .first
                .max(chunks.partition_point(|end| end.0 <= wanted.start));
            for (chunk, &(end, to)) in chunks.iter().enumerate().skip(first) {
                let (start, at) = block.index.start(chunk);
                if start >= wanted.end {
                    break;
                }
                let covered = start.max(wanted.start)..end.min(wanted.end);
                let mask = piece.mask.slice(
                    usize::try_from(covered.start - wanted.start)?
                        ..usize::try_from(covered.end - wanted.start)?,
                );
                if mask.all_false() {
                    continue;
                }
                let bytes = block
                    .bytes
                    .slice_with_length(usize::try_from(at - from)?, usize::try_from(to - at)?);
                let (values, nulls) = self.decoder.chunk(&bytes, end - start)?;
                let inside = covered.start - start..covered.end - start;
                out.append(&values, inside.clone()).map_err(external)?;
                match nulls {
                    Some(nulls) => validity.levels(
                        &nulls[usize::try_from(inside.start)?..usize::try_from(inside.end)?],
                    ),
                    None => validity.valid(mask.len()),
                }
                rows += mask.len();
                keep.push(mask);
            }
        }
        if rows == 0 {
            return Ok(Canonical::empty(&self.dtype()).into_array());
        }
        let (keep, nulls) = (Mask::concat(keep.iter())?, validity.finish());
        self.pages
            .chunk(out.finish(), rows, nulls, keep, self.codes.is_some())
    }
}

impl Pages {
    fn chunk(
        &self,
        values: DataBlock,
        rows: usize,
        nulls: Option<arrow::buffer::NullBuffer>,
        keep: Mask,
        codes: bool,
    ) -> VortexResult<ArrayRef> {
        if codes {
            return coded(values, rows, nulls, keep, &self.field, &self.session);
        }
        let array = array(values, &self.field, rows, nulls, &self.session)?;
        if keep.all_true() {
            Ok(array)
        } else {
            array.filter(keep)
        }
    }
}

pub(crate) fn plan(pages: &Pages, page: &PageInfo, layout: &MiniBlockLayout) -> VortexResult<Plan> {
    check_flat(&layout.layers)?;
    let rows = page.num_rows;
    let (decoder, index, data, dictionary, codes) = setup(pages, page, layout, rows)?;
    let codec = Arc::new(Chunks {
        codes,
        pages: pages.clone(),
        decoder: Arc::clone(&decoder),
        index: None,
    });
    let whole = codec.leaf(0, (data, Some(index.clone())));
    let dtype = codec.dtype();
    let pages = pages.clone();
    let refine = Cell::read(index, move |index| {
        let row_ends: Arc<[u64]> = index.0.iter().map(|chunk| chunk.0).collect();
        let weight = size_of_val(&*row_ends);
        let codec = Arc::new(Chunks {
            codes,
            pages: pages.clone(),
            decoder: Arc::clone(&decoder),
            index: Some(Arc::clone(&index)),
        });
        let children = move |i: usize| {
            let (start, end) = (index.start(i), index.0[i]);
            let bytes = part(data, start.1..end.1)?;
            let leaf = codec.leaf(u32::try_from(i)?, (bytes, None));
            let rows = end.0 - start.0;
            Ok(Arc::new(Plan::leaf(rows, leaf)))
        };
        Ok(Step::Ready(
            Arc::new(Plan::lazy(dtype.clone(), row_ends, children)?),
            weight,
        ))
    });
    let plan = Plan::leaf(rows, whole).with_refine(refine)?;
    match dictionary {
        Some(values) => Plan::dict(Arc::new(plan), values),
        None => Ok(plan),
    }
}

fn setup(
    pages: &Pages,
    page: &PageInfo,
    layout: &MiniBlockLayout,
    rows: u64,
) -> VortexResult<ChunkLayout> {
    let large = layout.has_large_chunk;
    let strategy = DefaultDecompressionStrategy::default();
    let Some(encoding) = &layout.value_compression else {
        vortex_bail!("a Lance page without an encoding")
    };
    let decoder = Arc::new(Decoder {
        repetition: layout
            .rep_compression
            .as_ref()
            .map(|encoding| strategy.create_block_decompressor(encoding))
            .transpose()
            .map_err(external)?,
        levels: layout
            .def_compression
            .as_ref()
            .map(|encoding| strategy.create_block_decompressor(encoding))
            .transpose()
            .map_err(external)?,
        values: strategy
            .create_miniblock_decompressor(encoding, &strategy)
            .map_err(external)?,
        buffers: usize::try_from(layout.num_buffers)?,
        large,
    });
    let (words, data) = (pages.buffer(page, 0)?, pages.buffer(page, 1)?);
    let index = Cell::read(words, move |words| {
        let index = Index::parse(words, large, rows, data.len.into())?;
        let weight = index.0.len() * 16;
        Ok(Step::Ready(index, weight))
    })
    .keyed_range::<Index>(words, 0);
    let dictionary = layout
        .dictionary
        .as_ref()
        .map(|encoding| {
            let decompressor = strategy
                .create_block_decompressor(encoding)
                .map_err(external)?;
            let (items, pages) = (layout.num_dictionary_items, pages.clone());
            let span = pages.buffer(page, 2)?;
            let dtype = pages.dtype.clone();
            let values = Cell::read(span, move |data| {
                let block = decompressor
                    .decompress(
                        Some(LanceBuffer::from_bytes(data.clone().into_bytes(), 64)),
                        items,
                    )
                    .map_err(external)?;
                let values = array(
                    block,
                    &pages.field,
                    usize::try_from(items)?,
                    None,
                    &pages.session,
                )?;
                let weight =
                    usize::try_from(values.nbytes()).vortex_expect("buffer fits the address space");
                Ok(Step::Ready(values, weight))
            })
            .keyed_range::<MiniBlockLayout>(span, usize::from(dtype.is_nullable()));
            VortexResult::Ok(Arc::new(Plan::array(items, dtype, values, |a| {
                Ok(a.as_ref().clone())
            })))
        })
        .transpose()?;

    let codes = if dictionary.is_some() {
        // Eight values occupy as many bytes as there are bits in one index.
        Some(match decoder.values.decoded_size_bytes(8) {
            Some(8) => PType::U8,
            Some(16) => PType::U16,
            Some(32) => PType::U32,
            Some(64) => PType::U64,
            bits => vortex_bail!("unsupported Lance dictionary index width {bits:?}"),
        })
    } else {
        None
    };
    Ok((decoder, index, data, dictionary, codes))
}

pub(crate) fn nested(
    pages: &Pages,
    page: &PageInfo,
    layout: &MiniBlockLayout,
) -> VortexResult<Cell<Blocks>> {
    let required = pages.required();
    let (decoder, index, data, dictionary, codes) =
        setup(&required, page, layout, layout.num_items)?;
    let layers: Arc<[i32]> = layout.layers.clone().into();
    let stride = (usize::try_from(layout.repetition_index_depth)? + 1) * 8;
    let repetition = (stride > 8)
        .then(|| pages.buffer(page, 2 + usize::from(dictionary.is_some())))
        .transpose()?;
    let rows = page.num_rows;
    Ok(Cell::read((index, repetition), move |(index, rep)| {
        vortex_ensure!(
            rep.is_none_or(|b| b.len() == index.0.len() * stride),
            "bad Lance repetition index"
        );
        let mut blocks = Vec::new();
        let mut finished = 0;
        for (i, &(end, to)) in index.0.iter().enumerate() {
            let (start, at) = index.start(i);
            let count = end - start;
            let first = finished;
            // A row crossing a block boundary belongs to both ranges.
            let partial = if let Some(rep) = rep {
                let mut index = &rep[i * stride..];
                finished += index.get_u64_le();
                index.get_u64_le() != 0
            } else {
                finished = end;
                false
            };
            let decoder = Arc::clone(&decoder);
            let required = required.clone();
            let dictionary = dictionary.clone();
            let layers = Arc::clone(&layers);
            let parts = Cell::read(part(data, at..to)?, move |bytes| {
                let block = LanceBuffer::from_bytes(bytes.clone().into_bytes(), 1);
                let (buffers, rep, def) = decoder.split(&block)?;
                let decoder = Arc::clone(&decoder);
                let required = required.clone();
                let ty = codes
                    .map(|p| DType::Primitive(p, false.into()))
                    .unwrap_or_else(|| required.dtype.clone());
                let values = Plan::array(count, ty, Vec::<Span>::new(), move |_| {
                    let buffers = buffers
                        .iter()
                        .map(|b| b.slice_with_length(0, b.len()))
                        .collect();
                    let values = decoder
                        .values
                        .decompress(buffers, count)
                        .map_err(external)?;
                    let rows = usize::try_from(count)?;
                    required.chunk(values, rows, None, Mask::new_true(rows), codes.is_some())
                });
                let parts = Parts::new(&layers, rep, def, values, dictionary.clone())?;
                Ok(Step::Ready(parts, bytes.len()))
            });
            blocks.push(NestedBlock {
                rows: first..finished + u64::from(partial),
                parts,
            });
        }
        vortex_ensure!(
            finished == rows,
            "Lance chunk index covers {finished} of {rows} rows"
        );
        let weight = size_of_val(blocks.as_slice());
        Ok(Step::Ready(Blocks::Chunks(blocks), weight))
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use lance_encoding::compression::BlockCompressor;
    use lance_encoding::data::{BlockInfo, FixedWidthDataBlock};
    use lance_encoding::encodings::physical::rle::{RleDecompressor, RleEncoder};
    use lance_encoding::encodings::physical::value::ValueDecompressor;
    use lance_encoding::format::metadata;

    #[test]
    fn wrapped_repetition_count() {
        let levels = vec![1u16; 65536 + 7];
        let block = DataBlock::FixedWidth(FixedWidthDataBlock {
            data: LanceBuffer::reinterpret_slice(Arc::from(levels.clone())),
            bits_per_value: 16,
            num_values: levels.len() as u64,
            block_info: BlockInfo::new(),
        });
        let rep = BlockCompressor::compress(&RleEncoder::new(), block)
            .unwrap()
            .0
            .unwrap();
        let mut chunk = vec![7, 0];
        chunk.extend((rep.len() as u16).to_le_bytes());
        chunk.resize(ALIGN, 0);
        chunk.extend_from_slice(&rep);
        let decoder = Decoder {
            repetition: Some(Box::new(RleDecompressor::new(16))),
            levels: None,
            values: Box::new(ValueDecompressor::from_flat(&metadata::Flat {
                bits_per_value: 16,
                data: None,
            })),
            buffers: 0,
            large: false,
        };
        let (_, actual, _) = decoder.split(&LanceBuffer::from(chunk)).unwrap();
        assert_eq!(actual.unwrap(), levels);
    }
}
