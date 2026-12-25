use vortex_array::arrays::list::ListArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    Dict, DictArray, FixedSizeList, FixedSizeListArray, List, ListArray, PrimitiveArray, Struct,
    StructArray, VarBinViewArray,
};
use vortex_array::dtype::{FieldNames, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;
use vortex_functions::expr::byte_length;
use vortex_mask::Mask;

use crate::compile::EvidenceEvaluator;
use crate::kernel::project::contains_scalar_fn;
use crate::plan::{Lambda, Plan, RowIdLeaf, RowSet, col, get_item, list_transform, pack, var};

use super::execute_projected_array;

#[test]
fn sparse_selection_rebases_bitmap_and_runs_after_skipped_partition() -> VortexResult<()> {
    let first = RowIdLeaf::new(0, 100).into_plan();
    let plan = Plan::try_from_partitions(
        first.dtype().clone(),
        vec![first, RowIdLeaf::new(100, 28).into_plan()],
    )?;
    let Plan::Concat(seq) = plan.as_ref() else {
        panic!("expected a row sequence");
    };

    // The bitmap base precedes the selected partition even though every set bit lies inside it.
    let bitmap = RowSet::from_mask(
        0,
        Mask::from_iter((0..128).map(|i| (100..103).contains(&i))),
    )
    .unwrap();
    let runs = RowSet::from_ranges(vec![100..102, 105..107]);
    for (rows, expected) in [
        (bitmap, std::iter::once(0..3).collect()),
        (runs, vec![0..2, 5..7]),
    ] {
        let mut selected = seq.selected(&rows);
        let part = selected.next().expect("one selected partition")?;
        assert_eq!(part.index, 1);
        assert_eq!(part.local_rows.to_runs_vec(), expected);
        assert!(selected.next().is_none());
    }
    Ok(())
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
    let fsl = FixedSizeListArray::try_new(lazy_elems, 2, Validity::from_iter([true, false]), 2)?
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

#[test]
fn runtime_dictionary_projection_rewraps_the_remaining_path_once() -> VortexResult<()> {
    let values = StructArray::try_new(
        FieldNames::from(["zip"]),
        vec![VarBinViewArray::from_iter_str(["abc", "x"]).into_array()],
        2,
        Validity::NonNullable,
    )?;
    let codes = PrimitiveArray::from_iter([1_u8, 0, 1]).into_array();
    let addresses = DictArray::try_new(codes, values.into_array())?.into_array();
    let table = StructArray::try_new(
        FieldNames::from(["address"]),
        vec![addresses],
        3,
        Validity::NonNullable,
    )?
    .into_array();
    let expr = byte_length(get_item("zip", col("address"))).bind(table.dtype())?;
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let result = super::project::try_eval_dict_pushdown_canonical(&table, &expr, &mut ctx)?
        .expect("nested dictionary pushdown");
    assert!(result.is::<Dict>());
    let lengths = result.execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(lengths.as_slice::<u64>(), &[1, 3, 1]);
    Ok(())
}
