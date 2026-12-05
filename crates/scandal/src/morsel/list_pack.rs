//! Vortex `ListPack` (`NestedNode` impl) with `ListReadState` and cross-domain list pruning.

use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use crate::plan::{FieldMask, IoCx, NestedNode, Plan, RowSet};

use super::state::ListRegime;

/// Vortex `ListPack` (`0..N_parent -> 0..N_elem`) implementing `NestedNode`.
#[derive(Debug)]
pub struct ListPack {
    row_count: u64,
    total_elems: u64,
    dtype: DType,
    offsets: Arc<Plan>,
    elements: Arc<Plan>,
}

impl ListPack {
    /// Creates a new `ListPack` over `offsets` and `elements`.
    #[must_use]
    pub fn new(
        row_count: u64,
        total_elems: u64,
        dtype: DType,
        offsets: Arc<Plan>,
        elements: Arc<Plan>,
    ) -> Self {
        Self {
            row_count,
            total_elems,
            dtype,
            offsets,
            elements,
        }
    }

    /// Classifies the list fanout regime ($f = N_{\text{elem}} / N_{\text{parent}}$).
    #[must_use]
    pub fn regime(&self) -> ListRegime {
        ListRegime::classify(self.total_elems, self.row_count)
    }

    /// Returns the underlying `offsets` plan.
    #[must_use]
    pub fn offsets(&self) -> &Arc<Plan> {
        &self.offsets
    }

    /// Returns the underlying `elements` plan.
    #[must_use]
    pub fn elements(&self) -> &Arc<Plan> {
        &self.elements
    }

    /// Translates a parent `RowSet` into an element `RowSet` given decoded `[start, end)` offsets.
    #[must_use]
    pub fn translate_parent_to_elems(offset_pairs: &[(u64, u64)]) -> RowSet {
        if offset_pairs.is_empty() {
            return RowSet::Empty;
        }
        let mut ranges = Vec::with_capacity(offset_pairs.len());
        for &(start, end) in offset_pairs {
            if start < end {
                ranges.push(start..end);
            }
        }
        if ranges.is_empty() {
            RowSet::empty()
        } else {
            RowSet::from_ranges(ranges)
        }
    }
}

impl NestedNode for ListPack {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn execute(
        &self,
        _rows: &RowSet,
        _masks: &[FieldMask],
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ArrayRef>> {
        Box::pin(async move {
            vortex_error::vortex_bail!("ListPack::execute requires wired format/IO runtime")
        })
    }
}
