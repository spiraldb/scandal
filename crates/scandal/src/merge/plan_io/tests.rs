use std::sync::{Arc, OnceLock};

use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_ensure};

use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::ListMapping;
use crate::plan::combinators::ConstantLeaf;
use crate::plan::{ColumnSelection, DecodeContext, IoRequest, LeafNode, Plan, ReadBuffers, RowSet};

use super::MergePlanIo;

/// A row-addressable leaf refuses to decode ordinals outside the requested span.
#[derive(Debug)]
struct RequestedRows {
    leaf: ConstantLeaf,
    requested: OnceLock<RowSet>,
}

impl RequestedRows {
    fn plan(value: Scalar, count: u64) -> Arc<Plan> {
        Arc::new(Plan::Leaf(Arc::new(Self {
            leaf: ConstantLeaf::new(value, count),
            requested: OnceLock::new(),
        })))
    }
}

impl LeafNode for RequestedRows {
    fn row_count(&self) -> u64 {
        self.leaf.row_count()
    }

    fn dtype(&self) -> &DType {
        self.leaf.dtype()
    }

    fn reads(&self, rows: &RowSet, _: &mut Vec<IoRequest>) {
        let _ = self.requested.set(rows.clone());
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        vortex_ensure!(
            self.requested
                .get()
                .is_some_and(|read| rows.difference(read).is_empty()),
            "List decode requested unfetched rows"
        );
        self.leaf.decode(rows, bufs, cx)
    }
}

#[test]
fn sparse_winners_fetch_every_offset_and_validity_row_used_by_list_decode() -> VortexResult<()> {
    let elements = ConstantLeaf::new(Scalar::from(0_i64), 0).into_plan();
    let list = Plan::List {
        row_count: 5,
        dtype: DType::List(Arc::new(elements.dtype().clone()), Nullability::Nullable),
        mapping: ListMapping::Offsets(RequestedRows::plan(Scalar::from(0_u32), 6)),
        elements,
        validity: Some(RequestedRows::plan(Scalar::from(true), 5)),
    };
    let winners = RowSet::from_indices(vec![1, 3]).unwrap();
    MergePlanIo::collect_plan_reads(
        &list,
        &winners,
        &ColumnSelection::all(),
        true,
        &mut Vec::new(),
    )?;
    let mut chunks = Vec::new();
    MergePlanIo::decode_scalar_col_chunks(
        &list,
        &winners,
        &ReadBuffers::empty(),
        &CanonicalSlots::new(),
        &mut ColumnCache::new(),
        &mut chunks,
    )?;
    assert_eq!(chunks[0].len(), 2);
    assert_eq!(chunks[0].dtype(), list.dtype());
    Ok(())
}
