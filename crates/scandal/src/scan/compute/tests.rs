use vortex_array::arrays::list::ListArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    FixedSizeList, FixedSizeListArray, List, ListArray, PrimitiveArray, Struct, StructArray,
};
use vortex_array::dtype::{FieldNames, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;
use vortex_mask::Mask;

use crate::compile::EvidenceEvaluator;
use crate::plan::{Lambda, RowSet, col, get_item, list_transform, pack, var};

use super::project::contains_scalar_fn;
use super::{execute_projected_array, slice_and_shift_rows};

#[test]
fn slice_and_shift_rows_handles_bitmap_with_base_below_offset() {
    // Bitmap starts at base=0, but only rows 100..103 are true (`bounds == 100..103`).
    let mut bits = vec![false; 128];
    bits[100] = true;
    bits[101] = true;
    bits[102] = true;
    let rows = RowSet::from_mask(0, Mask::from_iter(bits));
    let bounds = rows.bounds().expect("non-empty bitmap bounds");
    assert_eq!(bounds, 100..103);

    // Child chunk covers `100..128` (`offset == 100 > base == 0`).
    let shifted = slice_and_shift_rows(&rows, &bounds, 100, 128);
    assert_eq!(shifted.len(), 3);
    assert_eq!(shifted.to_runs_vec(), vec![0..3]);

    // Runs and Indices inside child chunk shift without re-sorting.
    let runs = RowSet::from_ranges(vec![100..102, 105..107]);
    let runs_bounds = runs.bounds().unwrap();
    let shifted_runs = slice_and_shift_rows(&runs, &runs_bounds, 100, 128);
    assert_eq!(shifted_runs.to_runs_vec(), vec![0..2, 5..7]);
}

#[test]
fn execute_projected_array_preserves_list_and_fixed_size_list_encodings() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());

    let elem_struct = StructArray::try_new(
        FieldNames::from(["a", "b"]),
        vec![
            PrimitiveArray::from_iter([10_i32, 20, 30, 40]).into_array(),
            PrimitiveArray::from_iter([1_i64, 2, 3, 4]).into_array(),
        ],
        4,
        Validity::NonNullable,
    )?
    .into_array();

    let list = ListArray::try_new(
        elem_struct.clone(),
        PrimitiveArray::from_iter([0_u32, 2, 2, 4]).into_array(),
        Validity::from_iter([true, false, true]),
        &mut ctx,
    )?
    .into_array();

    let batch = StructArray::try_new(
        FieldNames::from(["items"]),
        vec![list],
        3,
        Validity::NonNullable,
    )?
    .into_array();

    let lambda = Lambda::new(
        ["x"],
        pack([("a", get_item("a", var("x")))], Nullability::NonNullable),
    )?;
    let proj = pack(
        [("items", list_transform(col("items"), lambda))],
        Nullability::NonNullable,
    );
    let lazy_projected = batch.apply(&proj)?;
    let executed = execute_projected_array(lazy_projected, &mut ctx)?;
    assert!(!contains_scalar_fn(&executed));

    let out_st = executed.as_opt::<Struct>().expect("outer StructArray");
    let out_items = out_st.unmasked_field(0);
    assert!(
        out_items.is::<List>(),
        "expected ListArray to stay List (not ListView), got {}",
        out_items.encoding_id()
    );
    let out_list = out_items.as_::<List>();
    assert_eq!(out_list.len(), 3);
    assert_eq!(
        out_list.validity()?.execute_mask(3, &mut ctx)?,
        Mask::from_iter([true, false, true])
    );
    let inner_elems = out_list
        .elements()
        .as_opt::<Struct>()
        .expect("projected inner StructArray");
    assert_eq!(inner_elems.names(), &FieldNames::from(["a"]));

    // Also verify FixedSizeListArray wrapping a lazy Pack element expression stays FixedSizeList.
    let lazy_elems = elem_struct.apply(&pack([("a", col("a"))], Nullability::NonNullable))?;
    let fsl = FixedSizeListArray::try_new(
        lazy_elems,
        2,
        Validity::from_iter([true, false]),
        2,
    )?
    .into_array();
    let executed_fsl = execute_projected_array(fsl, &mut ctx)?;
    assert!(!contains_scalar_fn(&executed_fsl));
    assert!(executed_fsl.is::<FixedSizeList>());
    assert_eq!(
        executed_fsl.validity()?.execute_mask(2, &mut ctx)?,
        Mask::from_iter([true, false])
    );
    Ok(())
}
