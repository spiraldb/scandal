//! A count and a null test depend on the same physical flags.
use super::*;
use scandal_next::plan::AggRequest;
use scandal_next::plan::Span;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, fns::count::Count};
use vortex_array::arrays::BoolArray;
use vortex_functions::expr::is_null;

#[test]
fn counts_and_null_tests_read_only_the_flags_of_a_scalar_or_struct() {
    for nested in [false, true] {
        let flags = Arc::new(Plan::array(
            4,
            DType::Bool(Nullability::NonNullable),
            Span {
                object: 0,
                offset: 8000,
                len: 1,
            },
            |_| Ok(BoolArray::from_iter([true, false, true, true]).into_array()),
        ));
        let values = Arc::new(Plan::array(
            4,
            ints([0]).dtype().clone(),
            Span {
                object: 0,
                offset: 0,
                len: 32,
            },
            |_| Ok(PrimitiveArray::from_iter(0..4i64).into_array()),
        ));
        let column = if nested {
            let fields = StructFields::new(["x"].into(), vec![values.dtype().clone()]);
            ColumnPlan::structure(
                4,
                DType::Struct(fields, Nullability::Nullable),
                Children::resident(vec![values]),
                Some(flags),
            )
            .unwrap()
        } else {
            ColumnPlan::nullable(values, flags).unwrap()
        };
        let p = group(vec![Arc::new(column)]);
        let count =
            AggRequest::top_field(p.dtype(), FieldOrdinal(0), Count.bind(Default::default()))
                .unwrap();
        for (measure, filter, expected) in [
            (count, None, 3u64),
            (AggRequest::row_count(), Some(is_null(col("a"))), 1),
        ] {
            let (rows, reads) = run(
                p.clone(),
                Emit::scalar_aggregate(vec![measure]),
                filter,
                Wanted::All,
            );
            assert_eq!(rows, vec![vec![Scalar::from(expected)]]);
            assert_eq!(reads, [8000], "nested={nested}, expected={expected}");
        }
    }
}
