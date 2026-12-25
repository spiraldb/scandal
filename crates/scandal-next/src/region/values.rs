//! Leaf coordinates stay fixed across cuts. Only the masks and array ranks change.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_array::arrays::ChunkedArray;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use super::{Known, Region};
use crate::plan::{ErasedCodec, Opened, Piece};
use crate::resolve::{Request, Slot};

#[derive(Clone)]
pub struct LeafRef {
    pub rows: Range<u64>,
    pub input_bytes: usize,
    pub away: usize,
    pub slot: Request,
}

pub struct Column<W = ()> {
    pub field: usize,
    pub walk: W,
    pub leaves: VecDeque<LeafRef>,
    pub(super) decoded: Option<Decoded>,
}

#[derive(Clone)]
pub(super) struct Decoded { pub rows: RowSet, pub array: ArrayRef }

impl<W> Column<W> {
    pub fn new(field: usize, walk: W) -> Self { Self { field, walk, leaves: VecDeque::new(), decoded: None } }

    pub(super) fn split<T>(&mut self, at: u64, walk: &mut impl FnMut(&mut Self, u64) -> T) -> Column<T> {
        let mut leaves = VecDeque::new();
        while let Some(leaf) = self.leaves.front().filter(|l| l.rows.start < at) {
            if leaf.rows.end > at {
                leaves.push_back(leaf.clone());
                break;
            }
            leaves.push_back(self.leaves.pop_front().unwrap());
        }
        // Both views keep the original rank map until compacted.
        Column { field: self.field, walk: walk(self, at), leaves, decoded: self.decoded.clone() }
    }

    pub(super) fn pieces<'a>(&'a self, span: &Range<u64>, rows: &'a RowSet) -> impl Iterator<Item = (&'a LeafRef, Range<u64>, Mask)> {
        let span = span.clone();
        self.leaves.iter().filter_map(move |leaf| {
            let part = span.start.max(leaf.rows.start)..span.end.min(leaf.rows.end);
            let mask = rows.slice_to_mask(part.clone()).filter(|mask| !mask.all_false())?;
            Some((leaf, part.start - leaf.rows.start..part.end - leaf.rows.start, mask))
        })
    }
}

impl LeafRef {
    pub fn fraction(&self, from: u64, end: u64) -> f64 {
        (end - self.rows.start.max(from)) as f64 / (self.rows.end - self.rows.start) as f64
    }
}

impl Region {
    #[cfg(test)]
    pub fn assert_compact(&self) {
        for d in self.columns.iter().filter_map(|c| c.decoded.as_ref()) { assert_eq!(d.array.len() as u64, self.live().len()); }
    }

    pub fn park(&mut self, keep: impl Fn(usize, &Known) -> bool, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        self.columns.retain(|c| keep(c.field, &self.rows.known));
        self.prune();
        let live = self.live();
        for d in self.columns.iter_mut().filter_map(|c| c.decoded.as_mut()) {
            d.keep(&live, ctx)?;
        }
        Ok(())
    }

    pub fn whole(&self, fields: &[usize], open: &RowSet) -> RowSet {
        let of = |c: &Column| match &c.decoded {
            Some(decoded) => decoded.rows.intersect(&RowSet::from_range(self.span().clone())),
            None => RowSet::from_ranges(c.leaves.iter().filter(|l| open.overlaps_range(l.rows.clone()))
                .map(|l| l.rows.start.max(self.span().start)..l.rows.end.min(self.span().end))),
        };
        self.columns.iter().filter(|c| fields.contains(&c.field)).map(of).reduce(|a, b| a.intersect(&b)).unwrap_or_else(|| open.clone())
    }

    pub fn values(&mut self, fields: &[usize], rows: &RowSet, ctx: &mut ExecutionCtx) -> VortexResult<Vec<(usize, ArrayRef)>> {
        let live = self.live();
        let all = rows.len() >= live.len() && live.difference(rows).is_empty();
        fields.iter().map(|&field| {
            let c = self.columns.iter_mut().find(|c| c.field == field).ok_or_else(|| vortex_err!("column {field} was not demanded"))?;
            let array = match &mut c.decoded {
                Some(d) if all => { d.keep(rows, ctx)?; d.array.clone() }
                Some(d) => d.array.filter(d.rows.subset_positional_mask(rows))?,
                None => {
                    let array = c.decode(&self.rows.span, rows, ctx)?;
                    if all {
                        c.decoded = Some(Decoded { rows: rows.clone(), array: array.clone() });
                        Slot::release(c.leaves.drain(..).map(|leaf| leaf.slot));
                    }
                    array
                }
            };
            Ok((field, array))
        }).collect()
    }
}

impl Decoded {
    fn keep(&mut self, rows: &RowSet, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        if rows.len() < self.rows.len() {
            self.array = self.array.filter(self.rows.subset_positional_mask(rows))?.execute::<Canonical>(ctx)?.into_array();
            self.rows = rows.clone();
        }
        Ok(())
    }
}

impl Column {
    /// Selected rows of consecutive leaves, one codec call for each run that shares a codec.
    fn decode(&self, batch: &Range<u64>, rows: &RowSet, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut arrays = vec![];
        let mut run: Vec<Piece> = vec![];
        let mut codec: Option<&Arc<dyn ErasedCodec>> = None;
        let mut flush = |codec: Option<&Arc<dyn ErasedCodec>>, run: &mut Vec<Piece>| -> VortexResult<()> {
            if let Some(codec) = codec && !run.is_empty() {
                let len: usize = run.iter().map(|piece| piece.mask.true_count()).sum();
                let array = codec.decode_erased(run, ctx)?;
                vortex_ensure!(array.len() == len, "a codec returned {} rows for {len}", array.len());
                arrays.push(array);
                run.clear();
            }
            Ok(())
        };
        let (mut end, mut total) = (0, 0);
        for (leaf, local, mask) in self.pieces(batch, rows) {
            vortex_ensure!(leaf.rows.start >= end, "overlapping or unordered leaves");
            end = leaf.rows.end;
            total += mask.true_count() as u64;
            let Some(source) = leaf.slot.source.leaf() else { unreachable!("columns hold leaves") };
            if codec.is_some_and(|codec| !Arc::ptr_eq(codec, &source.codec)) {
                flush(codec, &mut run)?;
            }
            codec = Some(&source.codec);
            let opened: Opened = Arc::clone(leaf.slot.value()?);
            run.push(Piece { opened, rows: local, mask });
        }
        vortex_ensure!(total == rows.len(), "incomplete leaf coverage");
        flush(codec, &mut run)?;
        let dtype = arrays.first().ok_or_else(|| vortex_err!("no leaf holds the selected rows"))?.dtype().clone();
        if arrays.len() == 1 { return Ok(arrays.pop().unwrap()) }
        Ok(ChunkedArray::try_new(arrays, dtype)?.into_array())
    }
}
