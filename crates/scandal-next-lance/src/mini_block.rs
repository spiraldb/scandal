//! Pages of small values: chunks of a few KB that decompress on their own, after a buffer that
//! holds the size of each. Values may be indices into a dictionary of the page.

use std::sync::Arc;

use lance_encoding::buffer::LanceBuffer;
use lance_encoding::compression::{BlockDecompressor, DecompressionStrategy, DefaultDecompressionStrategy, MiniBlockDecompressor};
use lance_encoding::data::{DataBlock, DataBlockBuilder};
use lance_encoding::decoder::PageInfo;
use lance_encoding::format::metadata::MiniBlockLayout;
use scandal_next::plan::{Cell, Children, Codec, Evidence, Inputs, Leaf, Need, Opened, Piece, Plan, Step};
use smallvec::smallvec;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexExpect, VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::external;
use crate::file::bytes;
use crate::page::{Pages, check_flat, part, runs};
use crate::values::{Validity, array, coded, levels};

const ALIGN: usize = 8;

/// Where each chunk ends, in rows and in bytes.
struct Index(Vec<(u64, u64)>);

impl Index {
    /// A word is the size of the chunk in units of 8 bytes, less one, and 4 bits of the logarithm
    /// of its rows. The last chunk has the rows that remain.
    fn parse(words: &[u8], large: bool, rows: u64, len: u64) -> VortexResult<Self> {
        let words: Vec<u32> = if large {
            words.as_chunks().0.iter().map(|&word| u32::from_le_bytes(word)).collect()
        } else {
            words.as_chunks().0.iter().map(|&word| u16::from_le_bytes(word).into()).collect()
        };
        let (mut ends, mut at) = (Vec::with_capacity(words.len()), (0, 0));
        for (i, word) in words.iter().enumerate() {
            let last = i + 1 == words.len();
            vortex_ensure!(last || word & 15 != 0, "a Lance chunk without rows");
            at = (if last { rows } else { at.0 + (1 << (word & 15)) }, at.1 + (u64::from(word >> 4) + 1) * ALIGN as u64);
            vortex_ensure!(at.0 <= rows && at.1 <= len, "Lance chunk {i} ends after its page");
            ends.push(at);
        }
        vortex_ensure!(at.0 == rows, "Lance chunks of {} rows in a page of {rows}", at.0);
        Ok(Self(ends))
    }

    fn start(&self, chunk: usize) -> (u64, u64) { chunk.checked_sub(1).map_or((0, 0), |prev| self.0[prev]) }
}

/// Of one page.
#[derive(Debug)]
struct Decoder {
    levels: Option<Box<dyn BlockDecompressor>>,
    values: Box<dyn MiniBlockDecompressor>,
    buffers: usize,
    large: bool,
}

impl Decoder {
    /// A header with the number of levels and the size of each buffer, then the buffers. All are aligned.
    fn chunk(&self, chunk: &LanceBuffer, rows: u64) -> VortexResult<(DataBlock, Option<Vec<u16>>)> {
        let mut at = 0;
        let mut word = |large: bool| {
            let width = if large { 4 } else { 2 };
            let word = chunk.get(at..at + width).ok_or_else(|| vortex_err!("a truncated Lance chunk"))?;
            at += width;
            VortexResult::Ok(word.iter().rev().fold(0, |sum, &byte| sum << 8 | usize::from(byte)))
        };
        let count = word(false)?;
        let nulls = self.levels.as_ref().map(|_| word(false)).transpose()?;
        let sizes = (0..self.buffers).map(|_| word(self.large)).collect::<VortexResult<Vec<_>>>()?;
        let mut next = |len: usize| {
            let start = at.next_multiple_of(ALIGN);
            vortex_ensure!(start + len <= chunk.len(), "a truncated Lance chunk");
            at = start + len;
            VortexResult::Ok(chunk.slice_with_length(start, len))
        };
        let nulls = nulls.map(&mut next).transpose()?;
        let buffers = sizes.into_iter().map(next).collect::<VortexResult<Vec<_>>>()?;
        let values = self.values.decompress(buffers, rows).map_err(external)?;
        let nulls = match (&self.levels, nulls) {
            (Some(levels_of), Some(nulls)) => {
                vortex_ensure!(count as u64 == rows, "{count} Lance levels for {rows} rows");
                Some(levels(&**levels_of, nulls, rows)?)
            }
            _ => None,
        };
        Ok((values, nulls))
    }
}

/// Decodes a whole page as one leaf, or its runs of chunks once the index is known.
struct Chunks {
    pages: Pages,
    decoder: Arc<Decoder>,
    coded: bool,
    /// The chunk at which each run ends. None for the whole page, whose index is an input.
    runs: Option<(Arc<Index>, Vec<usize>)>,
}

struct Block { bytes: LanceBuffer, index: Arc<Index>, first: usize, end: usize, values: Option<Arc<ArrayRef>> }

impl Codec for Chunks {
    fn open(&self, part: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let part = part as usize;
        let (index, first, end) = match &self.runs {
            Some((index, ends)) => (Arc::clone(index), part.checked_sub(1).map_or(0, |prev| ends[prev]), ends[part]),
            None => { let index = inputs.value::<Index>(1); let end = index.0.len(); (index, 0, end) }
        };
        let bytes = LanceBuffer::from_bytes(bytes(inputs, 0), 1);
        let weight = bytes.len();
        let values = self.coded.then(|| inputs.value::<ArrayRef>(inputs.len() - 1));
        Ok(Step::Ready(Arc::new(Block { bytes, index, first, end, values }), weight))
    }

    fn decode(&self, run: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let estimate = run.iter().map(|piece| piece.opened.downcast_ref::<Block>().map_or(0, |block| block.bytes.len())).sum::<usize>() * 2;
        let mut out = DataBlockBuilder::with_capacity_estimate(estimate as u64);
        let (mut validity, mut keep, mut rows, mut values) = (Validity::default(), vec![], 0, None);
        for piece in run {
            let block = piece.opened.downcast_ref::<Block>().vortex_expect("opened by this codec");
            values = values.or(block.values.as_deref());
            let (base, from) = block.index.start(block.first);
            let wanted = base + piece.rows.start..base + piece.rows.end;
            let chunks = &block.index.0[..block.end];
            // Only chunks that hold a selected row are decompressed.
            for chunk in block.first.max(chunks.partition_point(|end| end.0 <= wanted.start))..block.end {
                let ((start, at), (end, to)) = (block.index.start(chunk), chunks[chunk]);
                if start >= wanted.end {
                    break;
                }
                let covered = start.max(wanted.start)..end.min(wanted.end);
                let mask = piece.mask.slice((covered.start - wanted.start) as usize..(covered.end - wanted.start) as usize);
                if mask.all_false() {
                    continue;
                }
                let bytes = block.bytes.slice_with_length((at - from) as usize, (to - at) as usize);
                let (values, nulls) = self.decoder.chunk(&bytes, end - start)?;
                let inside = covered.start - start..covered.end - start;
                out.append(&values, inside.clone()).map_err(external)?;
                match nulls {
                    Some(nulls) => validity.levels(&nulls[inside.start as usize..inside.end as usize]),
                    None => validity.valid(mask.len()),
                }
                rows += mask.len();
                keep.push(mask);
            }
        }
        if rows == 0 {
            return Ok(Canonical::empty(&self.pages.dtype).into_array());
        }
        let (keep, nulls) = (Mask::concat(keep.iter())?, validity.finish());
        if let Some(values) = values {
            return coded(out.finish(), values, rows, nulls, keep, &self.pages.field, &self.pages.session);
        }
        let array = array(out.finish(), &self.pages.field, rows, nulls, &self.pages.session)?;
        if keep.all_true() { Ok(array) } else { array.filter(keep) }
    }
}

pub(crate) fn plan(pages: &Pages, page: &PageInfo, layout: &MiniBlockLayout) -> VortexResult<Plan> {
    check_flat(&layout.layers)?;
    let (rows, large) = (page.num_rows, layout.has_large_chunk);
    let strategy = DefaultDecompressionStrategy::default();
    let Some(encoding) = &layout.value_compression else { vortex_bail!("a Lance page without an encoding") };
    let decoder = Arc::new(Decoder {
        levels: layout.def_compression.as_ref().map(|encoding| strategy.create_block_decompressor(encoding)).transpose().map_err(external)?,
        values: strategy.create_miniblock_decompressor(encoding, &strategy).map_err(external)?,
        buffers: usize::try_from(layout.num_buffers)?,
        large,
    });
    let (words, data) = (pages.buffer(page, 0)?, pages.buffer(page, 1)?);
    let index = Cell::new(vec![Need::Bytes(words)], move |inputs| {
        let index = Index::parse(inputs.bytes(0), large, rows, data.len.into())?;
        let weight = index.0.len() * 16;
        Ok(Step::Ready(index, weight))
    });
    let dictionary = layout.dictionary.as_ref().map(|encoding| {
        let decompressor = strategy.create_block_decompressor(encoding).map_err(external)?;
        let (items, pages) = (layout.num_dictionary_items, pages.clone());
        VortexResult::Ok(Cell::new(vec![Need::Bytes(pages.buffer(page, 2)?)], move |inputs| {
            let block = decompressor.decompress(Some(LanceBuffer::from_bytes(bytes(inputs, 0), 64)), items).map_err(external)?;
            let values = array(block, &pages.field, usize::try_from(items)?, None, &pages.session)?;
            let weight = values.nbytes() as usize;
            Ok(Step::Ready(values, weight))
        }))
    }).transpose()?;

    let coded = dictionary.is_some();
    let shared = dictionary.as_ref().map(|values: &Cell<ArrayRef>| Need::Value(values.erase()));
    let mut inputs = smallvec![Need::Bytes(data), Need::Value(index.erase())];
    inputs.extend(shared.clone());
    let codec = Arc::new(Chunks { pages: pages.clone(), decoder: Arc::clone(&decoder), coded, runs: None });
    let whole = Leaf { part: 0, inputs, likely: smallvec![], codec };

    let pages = pages.clone();
    let dtype = pages.dtype.clone();
    let refine = Cell::new(vec![Need::Value(index.erase())], move |inputs| {
        let index = inputs.value::<Index>(0);
        let runs = runs(index.0.iter().copied());
        let row_ends: Arc<[u64]> = runs.iter().map(|run| run.0).collect();
        let ends = row_ends.iter().map(|&row| index.0.partition_point(|end| end.0 < row) + 1).collect();
        let weight = index.0.len() * 16 + runs.len() * 24;
        let codec: Arc<dyn Codec> = Arc::new(Chunks { pages: pages.clone(), decoder: Arc::clone(&decoder), coded, runs: Some((index, ends)) });
        let (dtype, shared) = (pages.dtype.clone(), shared.clone());
        let children = Children::new(move |i| {
            let (start, end) = (i.checked_sub(1).map_or((0, 0), |prev| runs[prev]), runs[i]);
            let mut inputs = smallvec![Need::Bytes(part(data, start.1..end.1)?)];
            inputs.extend(shared.clone());
            let leaf = Leaf { part: u32::try_from(i)?, inputs, likely: smallvec![], codec: Arc::clone(&codec) };
            Ok(Arc::new(Plan::leaf(end.0 - start.0, dtype.clone(), leaf)))
        });
        Ok(Step::Ready(Arc::new(Plan::concat(pages.dtype.clone(), row_ends, children)), weight))
    });
    let plan = Plan::leaf(rows, dtype, whole).with_refine(refine);
    Ok(match dictionary {
        Some(values) => plan.with_evidence(Evidence::Values(Arc::new(move |path| path.is_empty().then(|| values.clone())))),
        None => plan,
    })
}
