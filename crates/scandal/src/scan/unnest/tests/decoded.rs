use std::sync::Arc;

use vortex_array::arrays::{ConstantArray, ListArray, ListViewArray, PrimitiveArray};
use vortex_array::dtype::FieldPath;
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use super::super::execute_unnest_on_decoded_batch;
use crate::compile::ScanProgram;
use crate::morsel::ConjunctEwmaTable;
use crate::plan::{Emit, RowSet, UnnestSpec, lit, not_eq, root};
use crate::scan::compute::{ComputeBindings, ComputeSnapshot};
use crate::scan::worker::WORKER_SESSION;

fn snapshot(spec: UnnestSpec) -> ComputeSnapshot {
    ComputeSnapshot {
        bindings: Arc::new(ComputeBindings {
            evidence_observer: None,
            program: Arc::new(ScanProgram::compile_emit(None, Emit::unnest(spec))),
            sample: None,
            ewma: Arc::new(ConjunctEwmaTable::new(2)),
            dictionaries: Default::default(),
            row_idx_offset: 0,
            reverse_rows: false,
            output_max_rows: None,
            split_chunked_output: false,
            delivery_row_ends: None,
            session: WORKER_SESSION.clone(),
        }),
        conjunct_dyn_gens: None,
    }
}

#[test]
fn contiguous_children_share_the_selected_buffer_even_across_empty_lists() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let values = PrimitiveArray::from_iter([90_i32, 10, 11, 12, 91]);
    let spec = UnnestSpec::new(FieldPath::root(), root().bind(values.dtype())?);
    let lists = ListArray::try_new(
        values.clone().into_array(),
        PrimitiveArray::from_iter([1_u32, 3, 3, 4]).into_array(),
        Validity::NonNullable,
        &mut ctx,
    )?;
    let rows = RowSet::from_ranges([2..3, 8..10]);
    let output =
        execute_unnest_on_decoded_batch(lists.into_array(), &rows, 100, &snapshot(spec), &mut ctx)?
            .unwrap()
            .execute::<PrimitiveArray>(&mut ctx)?;
    let selected = &values.as_slice::<i32>()[1..4];
    assert_eq!(output.as_slice::<i32>(), selected);
    assert_eq!(output.as_slice::<i32>().as_ptr(), selected.as_ptr());
    Ok(())
}

#[test]
fn filtered_views_repeat_overlaps_and_skip_the_physical_span_of_a_null() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let values = PrimitiveArray::from_iter([10_i32, 11, 12, 13, 14]);
    let spec = UnnestSpec::new(FieldPath::root(), root().bind(values.dtype())?)
        .with_element_filter(not_eq(root(), lit(12_i32)).bind(values.dtype())?);
    let views = ListViewArray::try_new(
        values.into_array(),
        PrimitiveArray::from_iter([1_u32, 4, 0]).into_array(),
        PrimitiveArray::from_iter([3_u32, 1, 3]).into_array(),
        Validity::from_iter([true, false, true]),
        &mut ctx,
    )?;
    let rows = RowSet::from_ranges([2..3, 8..10]);
    let output =
        execute_unnest_on_decoded_batch(views.into_array(), &rows, 100, &snapshot(spec), &mut ctx)?
            .unwrap()
            .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(output.as_slice::<i32>(), &[11, 13, 10, 11]);
    Ok(())
}

#[test]
fn two_distant_views_do_not_require_a_mask_over_the_backing_array() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let values = ConstantArray::new(7_i32, 1 << 28).into_array();
    let views = ListViewArray::try_new(
        values.clone(),
        PrimitiveArray::from_iter([4_u32, (1 << 28) - 1]).into_array(),
        PrimitiveArray::from_iter([1_u32, 1]).into_array(),
        Validity::NonNullable,
        &mut ctx,
    )?;
    let spec = UnnestSpec::new(FieldPath::root(), root().bind(values.dtype())?);
    let out = execute_unnest_on_decoded_batch(
        views.into_array(),
        &RowSet::from_range(0..2),
        0,
        &snapshot(spec),
        &mut ctx,
    )?
    .unwrap()
    .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(out.as_slice::<i32>(), &[7, 7]);
    Ok(())
}
