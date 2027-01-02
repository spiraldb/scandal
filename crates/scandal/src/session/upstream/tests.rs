use super::*;
use crate::plan::{NumericOperator, lit, numeric};
use crate::session::new_scan_session;
use vortex_array::aggregate_fn::session::AggregateFnSessionExt;
use vortex_array::aggregate_fn::{Accumulator, AggregateFnVTableExt, DynAccumulator};
use vortex_array::arrays::DictArray;
use vortex_array::{IntoArray, VortexSessionExecute};

#[test]
fn nested_encoded_sums_match_logical_rows() -> VortexResult<()> {
    let session = new_scan_session();
    let mut ctx = session.create_execution_ctx();
    let entries =
        PrimitiveArray::from_option_iter([Some(i64::MAX), None, Some(i64::MIN), Some(17)])
            .into_array();
    let codes = PrimitiveArray::from_option_iter([Some(0_u16), None, Some(1), Some(2), Some(0)])
        .into_array();
    let dict = DictArray::try_new(codes, entries)?.into_array();
    let runs = RunEnd::try_new_offset_length(
        PrimitiveArray::from_iter([4_u32, 6, 9, 11, 15]).into_array(),
        dict,
        1,
        12,
        &mut ctx,
    )?
    .into_array();
    let rows = [
        Some(i64::MAX),
        Some(i64::MAX),
        Some(i64::MAX),
        None,
        None,
        None,
        None,
        None,
        Some(i64::MIN),
        Some(i64::MIN),
        Some(i64::MAX),
        Some(i64::MAX),
    ];
    check(&runs, &rows, &mut ctx)?;
    let indices = [0_u8, 1, 1, 6, 9, 10, 11, 2, 3, 4, 8, 11];
    let dict =
        DictArray::try_new(PrimitiveArray::from_iter(indices).into_array(), runs)?.into_array();
    check(&dict, &indices.map(|i| rows[usize::from(i)]), &mut ctx)
}

fn check(input: &ArrayRef, rows: &[Option<i64>], ctx: &mut ExecutionCtx) -> VortexResult<()> {
    let function = IntegerSum.bind(SumWidth::Wide);
    let kernel = ctx
        .session()
        .aggregate_fns()
        .find_aggregate_kernel(input.encoding_id(), function.id())
        .unwrap();
    let expected = |slice: &[Option<i64>]| {
        slice
            .iter()
            .flatten()
            .copied()
            .map(i128::from)
            .reduce(i128::wrapping_add)
    };
    let wrapping = IntegerSum.bind(SumWidth::Wrapping);
    assert!(kernel.aggregate(&wrapping, input, ctx)?.is_none());
    let result = kernel.aggregate(&function, input, ctx)?.unwrap();
    assert_eq!(IntegerSum::wide_value(&result)?, expected(rows));
    for start in 0..rows.len() {
        for end in start..=rows.len() {
            let slice = input.slice(start..end)?;
            let mut acc = Accumulator::try_new(IntegerSum, SumWidth::Wide, slice.dtype().clone())?;
            acc.accumulate(&slice, ctx)?;
            assert_eq!(
                IntegerSum::wide_value(&acc.finish()?)?,
                expected(&rows[start..end])
            );
        }
    }
    Ok(())
}

#[test]
fn unused_fallible_entries_and_sparse_domains_defer_to_take() -> VortexResult<()> {
    let mut ctx = new_scan_session().create_execution_ctx();
    let divisors = PrimitiveArray::from_iter([2_i64, 0]).into_array();
    let expr =
        numeric(NumericOperator::Div, lit(12_i64), vortex_expr::root()).bind(divisors.dtype())?;
    let lazy = crate::fields::apply_bound_rebound(divisors.clone(), &expr)?;
    let function = IntegerSum.bind(SumWidth::Wide);
    for (values, codes) in [(lazy, vec![0_u8, 0]), (divisors, vec![0])] {
        let dict =
            DictArray::try_new(PrimitiveArray::from_iter(codes).into_array(), values)?.into_array();
        assert!(EncodedSum.aggregate(&function, &dict, &mut ctx)?.is_none());
    }
    Ok(())
}

#[test]
fn sliced_runs_of_codes_transfer_weights_to_dictionary_entries() -> VortexResult<()> {
    let mut ctx = new_scan_session().create_execution_ctx();
    let codes = RunEnd::try_new_offset_length(
        PrimitiveArray::from_iter([5_u16, 8, 14]).into_array(),
        PrimitiveArray::from_option_iter([Some(1_u8), None, Some(0)]).into_array(),
        2,
        8,
        &mut ctx,
    )?
    .into_array();
    let entries = PrimitiveArray::from_iter([i64::MIN, i64::MAX]).into_array();
    let input = DictArray::try_new(codes, entries)?.into_array();
    check(
        &input,
        &[
            Some(i64::MAX),
            Some(i64::MAX),
            Some(i64::MAX),
            None,
            None,
            None,
            Some(i64::MIN),
            Some(i64::MIN),
        ],
        &mut ctx,
    )
}
