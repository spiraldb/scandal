use super::*;
use crate::session::new_scan_session;
use std::sync::Arc;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::{BoolArray, DictArray};
use vortex_array::validity::Validity;
use vortex_buffer::buffer;
use vortex_expr::{ArrayExprExt, Lambda, ScalarFnExprExt, cast, eq, is_not_null, lit, root, var};
use vortex_functions::expr::{list_sum, list_transform};

#[test]
fn segmented_sums_match_list_expressions_on_overlapping_dictionary_views() -> VortexResult<()> {
    let mut ctx = new_scan_session().create_execution_ctx();
    let dict = DictArray::try_new(
        PrimitiveArray::from_option_iter::<u32, _>([Some(1), None, Some(0), Some(2), Some(0)])
            .into_array(),
        PrimitiveArray::from_option_iter::<i64, _>([Some(4), Some(-8), None]).into_array(),
    )?
    .into_array();
    let list = ListViewArray::try_new(
        dict,
        buffer![0u32, 1, 2, 4, 0, 3].into_array(),
        buffer![3u32, 1, 3, 0, 2, 2].into_array(),
        Validity::Array(BoolArray::from_iter([true, true, true, true, false, true]).into_array()),
        &mut ctx,
    )?
    .into_array();
    for (input, expected) in [
        (root(), [Some(-4.), None, Some(8.), None, None, Some(4.)]),
        (
            list_transform(root(), Lambda::new(["g"], is_not_null(var("g")))?),
            [Some(2.), Some(0.), Some(2.), None, None, Some(1.)],
        ),
        (
            list_transform(root(), Lambda::new(["g"], eq(var("g"), lit(4i64)))?),
            [Some(1.), None, Some(2.), None, None, Some(1.)],
        ),
    ] {
        let expr = list_sum(cast(
            input,
            DType::List(Arc::new(DType::Primitive(PType::F64, Nullable)), Nullable),
        ));
        let fused = ListReduce::fuse(&expr, || Some(list.dtype().clone())).unwrap();
        assert!(fused.is::<ListReduce>(), "{fused}");
        let result = list.clone().apply(&fused)?;
        for (i, want) in expected.into_iter().enumerate() {
            assert_eq!(
                result
                    .clone()
                    .execute_scalar(i, &mut ctx)?
                    .as_primitive()
                    .as_::<f64>(),
                want
            );
        }
    }
    let count = list.apply(&ListReduce.new_expr(Reduction::Count, [root()]))?;
    for (i, want) in [Some(2), Some(0), Some(2), Some(0), None, Some(1)]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            count
                .clone()
                .execute_scalar(i, &mut ctx)?
                .as_primitive()
                .as_::<i64>(),
            want
        );
    }
    Ok(())
}
