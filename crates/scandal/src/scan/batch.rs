//! Physical root positions stay attached to the values, including through
//! an expansion whose parent runs can straddle host batches.
use crate::kernel::RowSet;
use std::ops::Range;
use vortex_array::ArrayRef;
use vortex_array::arrays::Primitive;
use vortex_array::dtype::PType;
use vortex_error::VortexResult;

#[derive(Clone)]
pub struct Batch {
    /// Distinct root positions in array order. Empty for aggregates.
    pub rows: Positions,
    /// Projected fields, or a row per partial group with keys k0.. and
    /// states a0.. in request order. A global reduction over no surviving
    /// rows emits one identity row. The host merges before finalizing.
    pub array: ArrayRef,
    /// First row of the region the batch came from.
    pub start: u64,
    /// Counts the batches of a scan from zero without gaps. It is the output order, for a host whose
    /// workers get batches out of order.
    pub sequence: u64,
}

#[derive(Clone)]
pub struct Positions {
    parents: RowSet,
    /// Exclusive run ends shared with the repeated parent columns and the
    /// position of this slice in the full expansion.
    runs: Option<(ArrayRef, u64)>,
}

impl std::ops::Deref for Positions {
    type Target = RowSet;
    fn deref(&self) -> &RowSet {
        &self.parents
    }
}

impl Positions {
    pub fn into_parents(self) -> RowSet {
        self.parents
    }

    pub(crate) fn repeat(&mut self, ends: ArrayRef) {
        self.runs = Some((ends, 0));
    }

    pub(crate) fn ends(&self) -> Option<&ArrayRef> {
        self.runs.as_ref().map(|(ends, offset)| {
            debug_assert_eq!(*offset, 0);
            ends
        })
    }

    pub(crate) fn select(
        &mut self,
        mask: &vortex_mask::Mask,
        ends: Option<ArrayRef>,
    ) -> VortexResult<()> {
        self.parents = self.parents.try_intersect_by_rank(mask)?;
        self.runs = ends.map(|a| (a, 0));
        Ok(())
    }
}

impl Batch {
    /// A batch before expansion or sequencing.
    pub fn new(start: u64, rows: RowSet, array: ArrayRef) -> Self {
        Self {
            start,
            rows: Positions {
                parents: rows,
                runs: None,
            },
            array,
            sequence: 0,
        }
    }

    /// Materialize the virtual address column only when requested by a host.
    pub fn positions(&self) -> Vec<u64> {
        if self.rows.is_empty() {
            return Vec::new();
        }
        let mut ids = Vec::with_capacity(self.array.len());
        if let Some((ends, offset)) = &self.rows.runs {
            let mut i = run_index(ends, *offset);
            self.rows.visit_runs(|run| {
                for parent in run {
                    let end = (run_end(ends, i) - offset).min(self.array.len() as u64);
                    ids.resize(end as usize, parent);
                    i += 1;
                }
            });
        } else {
            self.rows.visit_runs(|run| ids.extend(run));
        }
        ids
    }

    pub(crate) fn expanded_slice(&self, range: Range<usize>) -> VortexResult<Self> {
        let (ends, offset) = self.rows.runs.as_ref().unwrap();
        let start = offset + range.start as u64;
        let end = offset + range.end as u64;
        let parents = if range.is_empty() {
            RowSet::empty()
        } else if range.len() == self.array.len() {
            self.rows.parents.clone()
        } else {
            let first = run_index(ends, start);
            let last = run_index(ends, end - 1) + 1;
            let origin = run_index(ends, *offset);
            self.rows
                .delivery_prefix((last - origin) as u64, false)
                .delivery_prefix((last - first) as u64, true)
        };
        Ok(Self {
            rows: Positions {
                parents,
                runs: Some((ends.clone(), start)),
            },
            array: self.array.slice(range)?,
            ..*self
        })
    }
}
fn run_end(ends: &ArrayRef, i: usize) -> u64 {
    let a = ends.as_opt::<Primitive>().unwrap();
    match a.ptype() {
        PType::U32 => a.as_slice::<u32>()[i].into(),
        _ => a.as_slice::<u64>()[i],
    }
}
fn run_index(ends: &ArrayRef, at: u64) -> usize {
    let a = ends.as_opt::<Primitive>().unwrap();
    match a.ptype() {
        PType::U32 => a.as_slice::<u32>().partition_point(|&x| u64::from(x) <= at),
        _ => a.as_slice::<u64>().partition_point(|&x| x <= at),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::{IntoArray, arrays::PrimitiveArray};

    #[test]
    fn empty_expansion_slice() -> VortexResult<()> {
        let mut batch = Batch::new(
            7,
            RowSet::from_range(7..8),
            PrimitiveArray::from_iter([1, 2]).into_array(),
        );
        batch
            .rows
            .repeat(PrimitiveArray::from_iter([2u32]).into_array());
        for i in 0..=2 {
            let slice = batch.expanded_slice(i..i)?;
            assert!(slice.rows.is_empty() && slice.positions().is_empty());
        }
        Ok(())
    }
}
