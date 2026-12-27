//! Leaf coordinates stay fixed across cuts. Only the masks and array ranks change.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{Chunked, ChunkedArray, Dict, DictArray};
use vortex_array::dtype::DType;
use vortex_array::optimizer::ArrayOptimizer;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use super::{Region, Rows};
use crate::condition::{Condition, ConditionId};
use crate::explore::Packed;
use crate::plan::{Dictionary, ErasedCodec, Opened, Piece};
use crate::resolve::{Request, Slot};
use crate::scan::Shared;

#[derive(Clone)]
pub struct LeafRef {
    pub rows: Range<u64>,
    pub input_bytes: usize,
    pub away: usize,
    pub slot: Request,
    pub dictionaries: Vec<Request>,
    pub packed: Option<Arc<Packed>>,
}

pub struct Column<W = ()> {
    pub field: usize,
    pub walk: W,
    pub leaves: VecDeque<LeafRef>,
    pub(super) decoded: Option<Decoded>,
}

#[derive(Clone)]
pub(super) struct Decoded {
    pub rows: RowSet,
    pub array: ArrayRef,
}

impl<W> Column<W> {
    pub fn new(field: usize, walk: W) -> Self {
        Self {
            field,
            walk,
            leaves: VecDeque::new(),
            decoded: None,
        }
    }

    pub(super) fn split<T>(
        &mut self,
        at: u64,
        walk: &mut impl FnMut(&mut Self, u64) -> T,
    ) -> Column<T> {
        let mut leaves = VecDeque::new();
        while let Some(leaf) = self.leaves.front().filter(|l| l.rows.start < at) {
            if leaf.rows.end > at {
                leaves.push_back(leaf.clone());
                break;
            }
            leaves.push_back(self.leaves.pop_front().unwrap());
        }
        // Both views keep the original rank map until compacted.
        Column {
            field: self.field,
            walk: walk(self, at),
            leaves,
            decoded: self.decoded.clone(),
        }
    }

    pub(super) fn pieces<'a>(
        &'a self,
        span: &Range<u64>,
        rows: &'a RowSet,
    ) -> impl Iterator<Item = (&'a LeafRef, Range<u64>, Mask)> {
        let span = span.clone();
        self.leaves.iter().filter_map(move |leaf| {
            let part = span.start.max(leaf.rows.start)..span.end.min(leaf.rows.end);
            let mask = rows
                .slice_to_mask(part.clone())
                .filter(|mask| !mask.all_false())?;
            Some((
                leaf,
                part.start - leaf.rows.start..part.end - leaf.rows.start,
                mask,
            ))
        })
    }
}

impl LeafRef {
    pub fn slots(&self) -> impl Iterator<Item = &Arc<Slot>> {
        std::iter::once(&self.slot)
            .chain(&self.dictionaries)
            .map(|slot| &**slot)
    }

    pub fn fraction(&self, from: u64, end: u64) -> f64 {
        (end - self.rows.start.max(from)) as f64 / (self.rows.end - self.rows.start) as f64
    }
}

impl Region {
    #[cfg(test)]
    pub fn assert_compact(&self) {
        for d in self.columns.iter().filter_map(|c| c.decoded.as_ref()) {
            assert_eq!(
                d.array.len() as u64,
                self.rows
                    .parts
                    .iter()
                    .map(|s| s.known.candidates.len())
                    .sum::<u64>()
            );
        }
    }

    /// A packed leaf reveals its pages only once the batch asks for it.
    pub fn expand(
        &mut self,
        next: Option<ConditionId>,
        open: &RowSet,
        shared: &Shared,
    ) -> VortexResult<bool> {
        let mut expanded = false;
        for column in &mut self.columns {
            if !column.leaves.iter().any(|l| l.packed.is_some()) {
                continue;
            }
            // A completed speculative read, including a failure, has no
            // bearing on a stage that does not need these rows.
            let residual;
            let needed = match next {
                Some(id) if !shared.takes(id).contains(&column.field) => continue,
                None if column.field >= shared.query.projected => continue,
                None if !shared.query.measures.is_empty() => {
                    residual = shared.residual(&self.rows, column.field);
                    &residual
                }
                _ => open,
            };
            for leaf in std::mem::take(&mut column.leaves) {
                if let Some(packed) = &leaf.packed
                    && needed.overlaps_range(leaf.rows.clone())
                {
                    packed.expand(
                        &leaf,
                        &self.rows,
                        &self.rows.span,
                        shared,
                        &mut column.leaves,
                    )?;
                    expanded = true;
                } else {
                    column.leaves.push_back(leaf);
                }
            }
        }
        Ok(expanded)
    }

    pub fn park(
        &mut self,
        keep: impl Fn(usize, &Rows) -> bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        self.columns.retain(|c| keep(c.field, &self.rows));
        self.prune();
        let live = self.live();
        for d in self.columns.iter_mut().filter_map(|c| c.decoded.as_mut()) {
            d.keep(&live, ctx)?;
        }
        Ok(())
    }

    pub fn filter(
        &mut self,
        shared: &Shared,
        condition: &Condition,
        rows: &RowSet,
        all: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Mask> {
        if let [field] = condition.input.columns.as_slice()
            && condition.decided_by().is_some()
            && !condition.fields[0].dtype.is_struct()
            && let Some(c) = self.columns.iter_mut().find(|c| c.field == *field)
            && c.leaves.iter().any(|l| !l.dictionaries.is_empty())
        {
            return Ok(c
                .decode(
                    &self.rows.span,
                    shared.query.columns[*field].column_dtype(),
                    rows,
                    all,
                    Some(condition),
                    ctx,
                )?
                .1
                .unwrap());
        }
        let input = condition.input.build(rows.len() as usize, |column| {
            self.value(
                column,
                shared.query.columns[column].column_dtype(),
                rows,
                all,
                ctx,
            )
        })?;
        condition.filter(&input, ctx)
    }

    pub fn value(
        &mut self,
        field: usize,
        dtype: &DType,
        rows: &RowSet,
        all: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let c = self
            .columns
            .iter_mut()
            .find(|c| c.field == field)
            .ok_or_else(|| vortex_err!("column {field} was not demanded"))?;
        if let Some(d) = &mut c.decoded {
            if !all {
                return d.array.filter(d.rows.subset_positional_mask(rows));
            }
            d.keep(rows, ctx)?;
            return Ok(d.array.clone());
        }
        c.decode(&self.rows.span, dtype, rows, all, None, ctx)
            .map(|(array, _)| array)
    }
}

impl Decoded {
    fn keep(&mut self, rows: &RowSet, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        if rows.len() < self.rows.len() {
            self.array = compact(&self.array, self.rows.subset_positional_mask(rows), ctx)?;
            self.rows = rows.clone();
        }
        Ok(())
    }
}

impl Column {
    /// Selected rows of consecutive leaves, one codec call for each run that shares a codec.
    fn decode(
        &mut self,
        batch: &Range<u64>,
        dtype: &DType,
        rows: &RowSet,
        all: bool,
        filter: Option<&Condition>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<(ArrayRef, Option<Mask>)> {
        #[cfg(feature = "counters")]
        let _sample = crate::counters::sample(crate::counters::Phase::Decode);
        let mut arrays = vec![];
        let mut masks = vec![];
        let mut run = vec![];
        let mut current: Option<(&Arc<dyn ErasedCodec>, &[Request])> = None;
        let mut flush = |codec: &Arc<dyn ErasedCodec>,
                         dictionaries: &[Request],
                         run: &mut Vec<Piece>|
         -> VortexResult<()> {
            let len: usize = run.iter().map(|piece| piece.mask.true_count()).sum();
            #[cfg(feature = "counters")]
            crate::counters::recipe();
            #[cfg(feature = "counters")]
            let _sample = crate::counters::codec();
            let mut array = codec.decode_erased(run, ctx)?;
            vortex_ensure!(
                array.len() == len,
                "a codec returned {} rows for {len}",
                array.len()
            );
            let mut residual = filter;
            for (i, slot) in dictionaries.iter().enumerate() {
                let dict = slot.typed::<Dictionary>()?;
                let codes = dict.checked(array, ctx)?;
                if i + 1 == dictionaries.len()
                    && let Some(condition) = filter
                    && let Some(mask) = dict.filter(condition, &codes, ctx)?
                {
                    masks.push(mask);
                    residual = None;
                }
                array = dict.select(codes)?;
            }
            vortex_ensure!(
                array.dtype() == dtype,
                "decoded column has type {}, expected {dtype}",
                array.dtype()
            );
            if let Some(condition) = residual {
                let input = condition.input.build(len, |_| Ok(array.clone()))?;
                masks.push(condition.filter(&input, ctx)?);
            }
            arrays.push(array);
            run.clear();
            Ok(())
        };
        let (mut end, mut total) = (0, 0);
        for (leaf, local, mask) in self.pieces(batch, rows) {
            vortex_ensure!(leaf.rows.start >= end, "overlapping or unordered leaves");
            end = leaf.rows.end;
            total += mask.true_count() as u64;
            let Some(source) = leaf.slot.source.leaf() else {
                unreachable!("columns hold leaves")
            };
            let dict = &leaf.dictionaries;
            if let Some((codec, prev)) = current
                && (!Arc::ptr_eq(codec, &source.codec)
                    || !prev
                        .iter()
                        .map(|s| Arc::as_ptr(s))
                        .eq(dict.iter().map(|s| Arc::as_ptr(s))))
            {
                flush(codec, prev, &mut run)?;
            }
            current = Some((&source.codec, dict));
            let opened: Opened = Arc::clone(leaf.slot.value()?);
            run.push(Piece {
                opened,
                rows: local,
                mask,
            });
        }
        vortex_ensure!(total == rows.len(), "incomplete leaf coverage");
        let (codec, dict) =
            current.ok_or_else(|| vortex_err!("internal: no leaf holds the selected rows"))?;
        flush(codec, dict, &mut run)?;
        let mask = match masks.len() {
            0 => None,
            1 => masks.pop(),
            _ => Some(Mask::concat(masks.iter())?),
        };
        let array = if arrays.len() == 1 {
            arrays.pop().unwrap()
        } else {
            ChunkedArray::try_new(arrays, dtype.clone())?.into_array()
        };
        if all {
            self.decoded = Some(Decoded {
                rows: rows.clone(),
                array: array.clone(),
            });
            Slot::release(self.leaves.drain(..).map(|leaf| leaf.slot));
        }
        Ok((array, mask))
    }
}

/// Release rejected rows without copying a shared dictionary into every batch.
fn compact(array: &ArrayRef, mask: Mask, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    if let Some(chunks) = array.as_opt::<Chunked>()
        && !mask.all_false()
    {
        let mut kept = vec![];
        for (i, range) in chunks.chunk_offset_values().windows(2).enumerate() {
            let part = mask.slice(range[0]..range[1]);
            if part.all_false() {
                continue;
            }
            let chunk = chunks.chunk(i);
            kept.push(if part.all_true() {
                chunk.clone()
            } else {
                compact(chunk, part, ctx)?
            });
        }
        if kept.len() == 1 {
            return Ok(kept.pop().unwrap());
        }
        return Ok(ChunkedArray::try_new(kept, array.dtype().clone())?.into_array());
    }
    // Push a filter through lazy slices before deciding whether the codes pay.
    let selected = array.filter(mask)?.optimize_ctx(ctx)?;
    if let Some(dict) = selected.as_opt::<Dict>()
        && dict.len() >= dict.values().len()
    {
        let codes = dict.codes().clone().execute::<Canonical>(ctx)?.into_array();
        return Ok(DictArray::try_new(codes, dict.values().clone())?.into_array());
    }
    Ok(selected.execute::<Canonical>(ctx)?.into_array())
}
