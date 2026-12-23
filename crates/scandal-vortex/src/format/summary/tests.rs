use rustc_hash::FxHashMap;
use scandal::plan::LazyNode;
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnRef, AggregateFnVTableExt, FieldOrdinal,
    IntegerSum, NumericalAggregateOpts, SumWidth,
};
use vortex_array::IntoArray;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::Nullability;
use vortex_array::scalar::Scalar;
use vortex_array::stats::Stat;
use vortex_buffer::ByteBufferMut;
use vortex_error::VortexResult;
use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt};
use vortex_io::runtime::single::block_on;
use vortex_io::session::RuntimeSessionExt;

use super::VortexFileNode;
use crate::tests::make_vortex_session;

/// `a` (non-null i64) `[5, 1, 9, 3]` and `b` (nullable i32) `[4, null, -3, null]`; with
/// `file_stats` false the footer carries no whole-file statistics.
fn write_file(file_stats: bool) -> VortexResult<VortexFileNode> {
    write_with_stats((!file_stats).then(Vec::new))
}

fn write_with_stats(stats: Option<Vec<AggregateFnRef>>) -> VortexResult<VortexFileNode> {
    block_on(|handle| async move {
        let session = make_vortex_session().with_handle(handle);
        let a = PrimitiveArray::from_iter([5_i64, 1, 9, 3]).into_array();
        let b = PrimitiveArray::from_option_iter([Some(4_i32), None, Some(-3), None]).into_array();
        let table = StructArray::from_fields(&[("a", a), ("b", b)])?.into_array();
        let mut options = session.write_options().disable_editions();
        if let Some(stats) = stats {
            options = options.with_file_statistics(stats);
        }
        let mut out = ByteBufferMut::empty();
        options.write(&mut out, table.to_array_stream()).await?;
        let file = session.open_options().open_buffer(out.freeze())?;
        // Summaries read only the footer, so no zone-map segment is prefetched.
        Ok(VortexFileNode::new(
            scandal::io::ObjectSpec::nvme("test.vortex", None),
            file.footer().clone(),
            FxHashMap::default(),
            session.clone(),
        ))
    })
}

fn ask(file: &VortexFileNode, col: usize, func: AggregateFnRef) -> Option<Scalar> {
    let request = AggRequest::top_field(file.dtype(), FieldOrdinal(col), func).ok()?;
    (file as &dyn LazyNode).exact_summary(&request)
}

fn min() -> AggregateFnRef {
    Min.bind(NumericalAggregateOpts::default())
}

fn max() -> AggregateFnRef {
    Max.bind(NumericalAggregateOpts::default())
}

fn null_count() -> AggregateFnRef {
    NullCount.bind(AggregateEmptyOptions)
}

fn nullable<T: Into<Scalar>>(v: T) -> Scalar {
    v.into().into_nullable()
}

#[test]
fn answers_from_footer_statistics() -> VortexResult<()> {
    let file = write_file(true)?;
    assert_eq!(ask(&file, 0, min()), Some(nullable(1_i64)));
    assert_eq!(ask(&file, 0, max()), Some(nullable(9_i64)));
    assert_eq!(
        ask(&file, 0, null_count()),
        Some(Scalar::primitive(0_u64, Nullability::NonNullable))
    );
    assert_eq!(ask(&file, 1, min()), Some(nullable(-3_i32)));
    assert_eq!(ask(&file, 1, max()), Some(nullable(4_i32)));
    assert_eq!(
        ask(&file, 1, null_count()),
        Some(Scalar::primitive(2_u64, Nullability::NonNullable))
    );
    Ok(())
}

#[test]
fn absent_statistics_do_not_answer() -> VortexResult<()> {
    let file = write_file(false)?;
    assert_eq!(ask(&file, 0, min()), None);
    assert_eq!(ask(&file, 1, max()), None);
    assert_eq!(ask(&file, 1, null_count()), None);
    assert_eq!(
        (&file as &dyn LazyNode).exact_summary(&AggRequest::row_count()),
        Some(Scalar::primitive(4_u64, Nullability::NonNullable))
    );
    Ok(())
}

#[test]
fn nonzero_footer_sum_witnesses_non_null_input() -> VortexResult<()> {
    let sum = Stat::Sum.aggregate_fn().unwrap();
    let wide = IntegerSum.bind(SumWidth::Wide);
    let file = write_with_stats(Some(vec![sum.clone()]))?;
    assert_eq!(
        IntegerSum::wide_value(&ask(&file, 0, wide.clone()).unwrap())?,
        Some(18)
    );
    assert_eq!(
        IntegerSum::wide_value(&ask(&file, 1, wide.clone()).unwrap())?,
        Some(1)
    );
    let file = write_with_stats(Some(vec![sum, Stat::Min.aggregate_fn().unwrap()]))?;
    assert_eq!(
        IntegerSum::wide_value(&ask(&file, 1, wide).unwrap())?,
        Some(1)
    );
    Ok(())
}

#[test]
fn footer_answers_sum_from_footer_statistics() -> VortexResult<()> {
    let sum_fn = Sum.bind(NumericalAggregateOpts::default());
    let file = write_with_stats(Some(vec![sum_fn.clone(), min()]))?;
    assert_eq!(ask(&file, 0, sum_fn.clone()), Some(nullable(18_i64)));
    assert_eq!(ask(&file, 1, sum_fn), Some(nullable(1_i64)));
    Ok(())
}
