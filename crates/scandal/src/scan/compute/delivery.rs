//! Prepare the physical decode for publication in the same CPU turn. Only
//! the worker knows the winning LIMIT prefix, so leave that final view to it.

use std::ops::Range;

use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::{Chunked, PrimitiveArray};
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::VortexResult;

use super::{ComputeBindings, DecodedOutput, MorselExecution};
use crate::sync::ByteWeighted;

impl ComputeBindings {
    pub(super) fn in_delivery_order(&self, array: ArrayRef) -> VortexResult<ArrayRef> {
        if self.reverse_rows && array.len() > 1 {
            array.take(PrimitiveArray::from_iter((0..array.len() as u64).rev()).into_array())
        } else {
            Ok(array)
        }
    }

    pub(super) fn project_output(
        &self,
        array: ArrayRef,
        execution: &MorselExecution,
    ) -> VortexResult<DecodedOutput> {
        // The cache key is independent of order and chunking. Retain the
        // physical result only for a write, before preparing the host view.
        let physical = execution
            .pending_result_cache
            .as_ref()
            .map(|_| array.clone());
        Ok(DecodedOutput::Project(
            self.prepare_delivery(array)?,
            physical,
        ))
    }

    pub(super) fn prepare_delivery(&self, array: ArrayRef) -> VortexResult<OutputBatch> {
        let array = self.in_delivery_order(array)?;
        Ok(match self.output_max_rows {
            Some(max_rows) => OutputBatch::bounded(array, max_rows, self.split_chunked_output),
            None => array.into(),
        })
    }
}

/// One backing page and its remaining range, held at the ordered head
/// or in the worker's transferable backlog. Even a single packed list
/// can produce millions of output batches.
#[derive(Debug)]
pub(crate) struct OutputBatch {
    array: ArrayRef,
    rows: Range<usize>,
    max_rows: Option<usize>,
}

impl From<ArrayRef> for OutputBatch {
    fn from(array: ArrayRef) -> Self {
        Self {
            rows: 0..array.len(),
            array,
            max_rows: None,
        }
    }
}

impl ByteWeighted for OutputBatch {
    fn byte_weight(&self) -> usize {
        // The order buffer charges the entire page until its last claim.
        self.array.byte_weight()
    }
}

impl OutputBatch {
    fn bounded(array: ArrayRef, max_rows: usize, split_chunked: bool) -> Self {
        let split = array.len() > max_rows || (split_chunked && array.is::<Chunked>());
        Self {
            max_rows: split.then_some(max_rows),
            ..array.into()
        }
    }

    #[cfg(test)]
    fn unnest(array: ArrayRef, max_rows: usize) -> Self {
        Self::bounded(array, max_rows, true)
    }

    pub(in crate::scan) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(in crate::scan) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub(in crate::scan) fn is_whole(&self) -> bool {
        self.max_rows.is_none() && self.len() == self.array.len()
    }

    pub(in crate::scan) fn into_whole(self) -> ArrayRef {
        debug_assert!(self.is_whole());
        self.array
    }

    /// Reserve one output range without executing kernels under the order
    /// lock. Descend only the current chunk path, skipping empty siblings.
    /// Leave the last range in place for the terminal or end-page claim.
    pub(in crate::scan) fn take_prefix(&mut self) -> Option<Self> {
        let max_rows = self.max_rows?;
        if self.is_empty() {
            return None;
        }
        let mut array = self.array.clone();
        let mut start = self.rows.start;
        while let Some(chunked) = array.as_opt::<Chunked>() {
            let offsets = chunked.chunk_offset_values();
            let index = offsets.partition_point(|&offset| offset <= start) - 1;
            start -= offsets[index];
            array = chunked.chunk(index).clone();
        }
        let end = start.saturating_add(max_rows).min(array.len());
        let head = Self {
            array,
            rows: start..end,
            max_rows: None,
        };
        if head.len() == self.len() {
            *self = head;
            None
        } else {
            self.rows.start += head.len();
            Some(head)
        }
    }

    /// Slice once, outside the order lock, after the shared LIMIT claim.
    pub(in crate::scan) fn into_view(self, take: usize) -> VortexResult<ArrayRef> {
        debug_assert!(take <= self.len());
        if take == self.array.len() {
            Ok(self.array)
        } else {
            self.array.slice(self.rows.start..self.rows.start + take)
        }
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::arrays::slice::SliceArraySlotsExt;
    use vortex_array::arrays::{ChunkedArray, ConstantArray, Slice};
    use vortex_array::scalar::Scalar;

    use super::*;

    #[test]
    fn one_row_claims_keep_one_encoded_page_until_limit() -> VortexResult<()> {
        let rows = 1 << 24;
        let page = ConstantArray::new(Scalar::from(7_u64), rows).into_array();
        let mut pending = OutputBatch::unnest(page.clone(), 1);
        // A short consumer must be able to stop without allocating or
        // executing a slice for any of the millions of unclaimed rows.
        for offset in 0..3 {
            let first = pending.take_prefix().unwrap();
            assert_eq!(first.rows, offset..offset + 1);
            let view = first.into_view(1)?;
            assert!(ArrayRef::ptr_eq(view.as_::<Slice>().child(), &page));
            assert_eq!(pending.rows, offset + 1..rows);
            assert!(ArrayRef::ptr_eq(&pending.array, &page));
            assert_eq!(pending.byte_weight(), page.byte_weight());
        }
        Ok(())
    }

    #[test]
    fn nested_chunk_boundaries_skip_empty_siblings_and_keep_the_final_claim() -> VortexResult<()> {
        let chunk = |n| ConstantArray::new(Scalar::from(7_u64), n).into_array();
        let dtype = chunk(0).dtype().clone();
        let inner = ChunkedArray::try_new(vec![chunk(0), chunk(3), chunk(0)], dtype.clone())?;
        let page = ChunkedArray::try_new(vec![inner.into_array(), chunk(0), chunk(2)], dtype)?;
        let mut pending = OutputBatch::unnest(page.into_array(), 2);
        assert_eq!(pending.take_prefix().unwrap().len(), 2);
        assert_eq!(pending.take_prefix().unwrap().len(), 1);
        assert!(pending.take_prefix().is_none());
        assert_eq!(pending.len(), 2);
        assert_eq!(pending.into_view(1)?.len(), 1);
        Ok(())
    }
}
