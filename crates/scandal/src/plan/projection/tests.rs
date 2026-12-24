use std::sync::Arc;

use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::list::ListArraySlotsExt;
use vortex_array::arrays::listview::ListViewArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    Chunked, FixedSizeListArray, List, ListArray, ListView, ListViewArray, PrimitiveArray, Struct,
    StructArray,
};
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use crate::compile::ScanProgram;
use crate::io::IoRequest;
use crate::morsel::ConjunctEwmaTable;
use crate::operator::scan::ScanRequest;
use crate::plan::{DecodeContext, LeafNode, ListMapping, Plan, ReadBuffers, RowSet};
use crate::plan::{FieldMaskExt, masks_for_indices};
use crate::scan::Morsel;
use crate::scan::compute::{
    ComputeBindings, ComputeSnapshot, MorselExecution, decode_plan_with_masks, resolve_ready_lists,
};
use crate::scan::worker::WORKER_SESSION;

#[derive(Debug)]
struct Packed(ArrayRef);

impl LeafNode for Packed {
    fn row_count(&self) -> u64 {
        self.0.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.0.dtype()
    }

    fn reads(
        &self,
        _: &RowSet,
        _: &crate::plan::ReadBuffers,
        _: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        assert_eq!(rows.len(), self.row_count());
        Ok(self.0.clone())
    }
}

#[test]
fn mixed_list_partitions_project_x_without_remapping_elements() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let x = PrimitiveArray::from_iter([10_i32, 20, 30]).into_array();
    let y = PrimitiveArray::from_iter([1_i32, 2, 3]).into_array();
    let elements = StructArray::try_new(
        FieldNames::from(["x", "y"]),
        vec![x.clone(), y],
        3,
        Validity::from_iter([true, false, true]),
    )?
    .into_array();
    let fixed =
        FixedSizeListArray::try_new(elements.clone(), 3, Validity::NonNullable, 1)?.into_array();
    let fixed_masks = masks_for_indices(fixed.dtype(), &[0]);
    // The positional decoder can project fixed-size elements. Vortex's
    // expression ListTransform only accepts variable-size lists.
    assert!(ScanRequest::project_masks(fixed.dtype(), None, &fixed_masks).is_err());
    let expected = fixed_masks.project_dtype(fixed.dtype());
    let projected = crate::plan::projection::project_array(fixed, &expected, true, &mut ctx)?;
    assert_eq!(projected.dtype(), &expected);
    let offsets = PrimitiveArray::from_iter([0_u32, 1, 3]).into_array();
    let packed = ListArray::try_new(
        elements.clone(),
        offsets.clone(),
        Validity::AllValid,
        &mut ctx,
    )?
    .into_array();
    let starts = PrimitiveArray::from_iter([1_u32, 0, 0]).into_array();
    let sizes = PrimitiveArray::from_iter([2_u32, 1, 2]).into_array();
    let views = ListViewArray::try_new(
        elements.clone(),
        starts.clone(),
        sizes.clone(),
        Validity::from_iter([true, false, true]),
        &mut ctx,
    )?
    .into_array();
    let leaf = |array| Arc::new(Plan::Leaf(Arc::new(Packed(array))));
    let shredded = Arc::new(Plan::List {
        row_count: 2,
        dtype: packed.dtype().clone(),
        mapping: ListMapping::Offsets(leaf(offsets.clone())),
        elements: leaf(elements),
        validity: None,
    });
    let plan = Plan::try_from_partitions(
        packed.dtype().clone(),
        vec![leaf(packed), shredded, leaf(views)],
    )?;
    let masks = masks_for_indices(plan.dtype(), &[0]);
    let snapshot = ComputeSnapshot {
        bindings: Arc::new(ComputeBindings {
            evidence_observer: None,
            program: Arc::new(ScanProgram::project_all(plan.dtype(), None)),
            sample: None,
            ewma: Arc::new(ConjunctEwmaTable::new(2)),
            dictionaries: Default::default(),
            row_idx_offset: 0,
            reverse_rows: false,
            output_max_rows: None,
            split_chunked_output: false,
            session: WORKER_SESSION.clone(),
        }),
        conjunct_dyn_gens: None,
    };
    let rows = RowSet::from_range(0..7);
    let morsel = Morsel::new(0..7, rows.clone(), Arc::clone(&plan));
    let mut execution = MorselExecution::new(morsel, Default::default());
    let buffers = ReadBuffers::empty();
    resolve_ready_lists(
        &mut execution,
        &snapshot,
        &plan,
        &rows,
        &masks,
        false,
        &buffers,
        &mut ctx,
    )?;
    let result = decode_plan_with_masks(
        &mut execution,
        &snapshot,
        &plan,
        &rows,
        &buffers,
        &masks,
        false,
        &mut ctx,
    )?;
    let chunks = result.as_opt::<Chunked>().expect("three partitions");
    let list = chunks.chunk(0).as_opt::<List>().expect("packed list");
    let shredded = chunks.chunk(1).as_opt::<List>().expect("offset list");
    let view = chunks
        .chunk(2)
        .as_opt::<ListView>()
        .expect("overlapping views");
    assert!(ArrayRef::ptr_eq(list.offsets(), &offsets));
    assert!(ArrayRef::ptr_eq(view.offsets(), &starts));
    assert!(ArrayRef::ptr_eq(view.sizes(), &sizes));
    assert!(!chunks.chunk(2).validity()?.execute_is_valid(1, &mut ctx)?);
    for values in [list.elements(), shredded.elements(), view.elements()] {
        let st = values.as_opt::<Struct>().expect("projected elements");
        assert_eq!(st.names(), &FieldNames::from(["x"]));
        assert!(ArrayRef::ptr_eq(st.unmasked_field_by_name("x")?, &x));
        assert!(!values.validity()?.execute_is_valid(1, &mut ctx)?);
    }
    Ok(())
}
