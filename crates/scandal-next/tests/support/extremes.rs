//! One set of hostile inputs for each Arrow-based file writer.
use std::sync::Arc;

use arrow_array::{
    ArrayRef, Decimal128Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    UInt64Array,
};
use scandal_next::kernel::RowSet;
use scandal_next::plan::Plan;
use scandal_next::plan::{AggRequest, FieldOrdinal, IntegerSum, SumWidth};
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min, sum_v2::SumV2};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::NumericOperator;
use vortex_expr::{and, binary, cast, col, gt_eq, lit, lt};
use vortex_session::VortexSession;

use crate::aggregate::reduce;

pub fn check(session: &VortexSession, write: impl Fn(RecordBatch) -> (Arc<Plan>, Vec<u8>)) {
    let column = |a: ArrayRef| write(RecordBatch::try_from_iter([("x", a)]).unwrap());
    let min = Min.bind(Default::default());
    let max = Max.bind(Default::default());
    let count = Count.bind(NumericalAggregateOpts::include_nans());
    let bounds = |plan: &Plan| {
        [min.clone(), max.clone(), count.clone()]
            .into_iter()
            .map(|func| AggRequest::top_field(plan.dtype(), FieldOrdinal(0), func).unwrap())
            .collect::<Vec<_>>()
    };

    let low = "a".repeat(150);
    let high = "z".repeat(150);
    for (lo, hi) in [(low.as_str(), "z"), ("a", high.as_str())] {
        let (plan, file) = column(Arc::new(StringArray::from(vec![hi, "b", lo])));
        let (v, _) = reduce(plan.clone(), session, &[file], bounds(&plan), None, None);
        assert_eq!(v, [lo.into(), hi.into(), 3u64.into()]);
    }

    let (plan, file) = column(Arc::new(Float64Array::from(vec![
        -0.0,
        -f64::NAN,
        f64::NAN,
        3.0,
    ])));
    let mut requests = bounds(&plan);
    requests.push(
        AggRequest::top_field(
            plan.dtype(),
            FieldOrdinal(0),
            Count.bind(Default::default()),
        )
        .unwrap(),
    );
    let (v, _) = reduce(plan, session, &[file], requests, None, None);
    assert_eq!(v[3], 2u64.into());
    assert_eq!(
        v[0].as_primitive().as_::<f64>().unwrap().to_bits(),
        (-0.0f64).to_bits()
    );
    assert_eq!(v[1], 3f64.into());
    assert_eq!(v[2], 4u64.into());

    let (plan, file) = column(Arc::new(UInt64Array::from(vec![u64::MAX, 0, 2])));
    let mut requests = bounds(&plan);
    requests.push(
        AggRequest::top_field(
            plan.dtype(),
            FieldOrdinal(0),
            IntegerSum.bind(SumWidth::Wrapping),
        )
        .unwrap(),
    );
    let (v, _) = reduce(plan, session, &[file], requests, None, None);
    assert_eq!(v, [0u64.into(), u64::MAX.into(), 3u64.into(), 1u64.into()]);

    let limit = 10i128.pow(38) - 1;
    let decimals = Decimal128Array::from(vec![limit, -limit, 1])
        .with_precision_and_scale(38, 2)
        .unwrap();
    let (plan, file) = column(Arc::new(decimals));
    let (v, _) = reduce(plan.clone(), session, &[file], bounds(&plan), None, None);
    for (value, expected) in v.iter().zip([-limit, limit]) {
        assert_eq!(
            value.as_decimal().decimal_value().unwrap().cast::<i128>(),
            Some(expected)
        );
    }

    let (plan, file) = column(Arc::new(Int64Array::from(vec![i64::MAX, 1, -1])));
    let mut requests = bounds(&plan);
    for func in [
        SumV2.bind(Default::default()),
        IntegerSum.bind(SumWidth::Wide),
    ] {
        requests.push(AggRequest::top_field(plan.dtype(), FieldOrdinal(0), func).unwrap());
    }
    let (v, stats) = reduce(plan, session, &[file], requests, None, None);
    assert!(v[3].is_null(), "checked prefix overflow {v:?}");
    assert_eq!(
        IntegerSum::wide_value(&v[4]).unwrap(),
        Some(i128::from(i64::MAX))
    );
    assert!(stats.pages_decoded > 0);

    // The same file occurs twice. The second occurrence lacks both extrema.
    let (plan, file) = column(Arc::new(Int32Array::from(vec![-100, 3, 4, 100])));
    let next = plan.rows();
    let plan = Arc::new(Plan::concat(plan.dtype().clone(), vec![plan.clone(), plan]).unwrap());
    let mut requests = bounds(&plan);
    let x = cast(
        col("x"),
        DType::Primitive(PType::I64, Nullability::Nullable),
    );
    let plus = binary(NumericOperator::Add, x, lit(10i64))
        .bind(plan.dtype())
        .unwrap();
    requests.push(AggRequest::expr(plus, IntegerSum.bind(SumWidth::Wide)));
    let rows = RowSet::from_ranges([0..4, next + 1..next + 3]);
    for (filter, lo, hi, n, total) in [
        (None, -100i32, 100i32, 6u64, 74),
        (
            Some(and(gt_eq(col("x"), lit(0i32)), lt(col("x"), lit(4i32)))),
            3,
            3,
            2,
            26,
        ),
    ] {
        let (v, _) = reduce(
            plan.clone(),
            session,
            std::slice::from_ref(&file),
            requests.clone(),
            Some(rows.clone()),
            filter,
        );
        assert_eq!(v[..3], [lo.into(), hi.into(), n.into()]);
        assert_eq!(IntegerSum::wide_value(&v[3]).unwrap(), Some(total));
    }
}
