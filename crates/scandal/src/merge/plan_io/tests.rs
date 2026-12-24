use std::sync::{Arc, OnceLock};

use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_ensure};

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

    fn reads(
        &self,
        rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        _: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        let _ = self.requested.set(rows.clone());
        Ok(crate::plan::ReadDiscovery::Complete)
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
    let mut lists = super::MergeListCache::default();
    MergePlanIo::collect_plan_reads_with_lists(
        &list,
        &winners,
        &ColumnSelection::all(),
        true,
        0,
        &mut lists,
        &ReadBuffers::empty(),
        &mut Vec::new(),
    )?;
    assert!(lists.has_unresolved());
    let mut ctx = vortex_array::ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
    assert!(MergePlanIo::resolve_plan_lists(
        &list,
        &winners,
        &ColumnSelection::all(),
        0,
        &mut lists,
        &ReadBuffers::empty(),
        &mut ctx,
    )?);
    lists.clear_unresolved();
    MergePlanIo::collect_plan_reads_with_lists(
        &list,
        &winners,
        &ColumnSelection::all(),
        true,
        0,
        &mut lists,
        &ReadBuffers::empty(),
        &mut Vec::new(),
    )?;
    assert!(!lists.has_unresolved());
    let mut out_cols = vec![Vec::new()];
    MergePlanIo::decode_projected_col_chunks(
        &list,
        &winners,
        &[crate::plan::FieldOrdinal(0)],
        &ColumnSelection::all(),
        true,
        0,
        &mut lists,
        &ReadBuffers::empty(),
        &mut ctx,
        &mut out_cols,
    )?;
    assert_eq!(out_cols[0][0].len(), 2);
    assert_eq!(out_cols[0][0].dtype(), list.dtype());
    Ok(())
}

#[test]
fn two_phase_list_window_reads_only_selected_offsets_and_elements() -> VortexResult<()> {
    use parking_lot::Mutex;
    use vortex_array::IntoArray;
    use vortex_array::arrays::list::ListArraySlotsExt;
    use vortex_array::arrays::{BoolArray, PrimitiveArray};

    #[derive(Debug)]
    struct TrackingArrayLeaf {
        arr: ArrayRef,
        reads: Mutex<Vec<RowSet>>,
    }

    impl TrackingArrayLeaf {
        fn plan(arr: ArrayRef) -> (Arc<Self>, Arc<Plan>) {
            let node = Arc::new(Self {
                arr,
                reads: Mutex::new(Vec::new()),
            });
            let plan = Arc::new(Plan::Leaf(Arc::clone(&node) as Arc<dyn LeafNode>));
            (node, plan)
        }
    }

    impl LeafNode for TrackingArrayLeaf {
        fn row_count(&self) -> u64 {
            self.arr.len() as u64
        }

        fn dtype(&self) -> &DType {
            self.arr.dtype()
        }

        fn reads(
            &self,
            rows: &RowSet,
            _: &crate::plan::ReadBuffers,
            _: &mut Vec<IoRequest>,
        ) -> VortexResult<crate::plan::ReadDiscovery> {
            self.reads.lock().push(rows.clone());
            Ok(crate::plan::ReadDiscovery::Complete)
        }

        fn decode(
            &self,
            rows: &RowSet,
            _: &ReadBuffers,
            _: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let Some(mask) = rows.slice_to_mask(0..self.arr.len() as u64) else {
                return Ok(vortex_array::Canonical::try_empty(self.arr.dtype())?.into_array());
            };
            if mask.all_true() {
                Ok(self.arr.clone())
            } else {
                self.arr.filter(mask)
            }
        }
    }

    // 5 parents with offsets [0, 3, 5, 9, 10, 14] and 14 elements 100..114.
    // Winners are {1, 3} -> offsets needed are {1, 2, 3, 4}, elements needed are {3, 4, 9} only!
    let (off_node, off_plan) =
        TrackingArrayLeaf::plan(PrimitiveArray::from_iter([0_u32, 3, 5, 9, 10, 14]).into_array());
    let (val_node, val_plan) =
        TrackingArrayLeaf::plan(BoolArray::from_iter([true, true, true, true, true]).into_array());
    let (elem_node, elem_plan) =
        TrackingArrayLeaf::plan(PrimitiveArray::from_iter(100_i64..114).into_array());

    let list = Plan::List {
        row_count: 5,
        dtype: DType::List(Arc::new(elem_plan.dtype().clone()), Nullability::Nullable),
        mapping: ListMapping::Offsets(off_plan),
        elements: elem_plan,
        validity: Some(val_plan),
    };

    let winners = RowSet::from_indices(vec![1, 3])?;
    let mut lists = super::MergeListCache::default();
    let mut phase1_reqs = Vec::new();
    MergePlanIo::collect_plan_reads_with_lists(
        &list,
        &winners,
        &ColumnSelection::all(),
        true,
        0,
        &mut lists,
        &ReadBuffers::empty(),
        &mut phase1_reqs,
    )?;
    assert!(lists.has_unresolved());
    assert_eq!(
        *off_node.reads.lock(),
        vec![RowSet::from_indices(vec![1, 2, 3, 4])?]
    );
    assert_eq!(*val_node.reads.lock(), vec![winners.clone()]);
    // Phase 1 must NOT touch elements at all!
    assert!(elem_node.reads.lock().is_empty());

    let mut ctx = vortex_array::ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
    assert!(MergePlanIo::resolve_plan_lists(
        &list,
        &winners,
        &ColumnSelection::all(),
        0,
        &mut lists,
        &ReadBuffers::empty(),
        &mut ctx,
    )?);
    lists.clear_unresolved();

    let mut phase2_reqs = Vec::new();
    MergePlanIo::collect_plan_reads_with_lists(
        &list,
        &winners,
        &ColumnSelection::all(),
        true,
        0,
        &mut lists,
        &ReadBuffers::empty(),
        &mut phase2_reqs,
    )?;
    assert!(!lists.has_unresolved());
    // Phase 2 touches ONLY elements for winners {1, 3}: 3..5 and 9..10!
    assert_eq!(
        *elem_node.reads.lock(),
        vec![RowSet::from_indices(vec![3, 4, 9])?]
    );

    let mut out_cols = vec![Vec::new()];
    MergePlanIo::decode_projected_col_chunks(
        &list,
        &winners,
        &[crate::plan::FieldOrdinal(0)],
        &ColumnSelection::all(),
        true,
        0,
        &mut lists,
        &ReadBuffers::empty(),
        &mut ctx,
        &mut out_cols,
    )?;
    assert_eq!(out_cols[0].len(), 1);
    let list_arr = out_cols[0][0]
        .as_opt::<vortex_array::arrays::List>()
        .expect("List array");
    assert_eq!(list_arr.len(), 2);
    let offsets = list_arr
        .offsets()
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(offsets.as_slice::<u32>(), &[0, 2, 3]);
    let elems = list_arr
        .elements()
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(elems.as_slice::<i64>(), &[103, 104, 109]);
    Ok(())
}
