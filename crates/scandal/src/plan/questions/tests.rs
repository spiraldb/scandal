use std::sync::Arc;

use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::compile::ZoneStats;
use crate::compile::evidence::ZoneFacts;
use crate::plan::{
    AggRequest, BoundExpression, ConstantLeaf, MetadataRequest, NumericalAggregateOpts, Plan,
    RowSet, ValueBound, ZoneBounds, ZoneSource,
};
use crate::split::ResolvedDeleteSource;

const KEY: DType = DType::Primitive(PType::I64, Nullability::Nullable);

#[derive(Debug)]
struct Resident(Arc<ZoneFacts>);

impl ZoneSource for Resident {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 2,
            row_count: 2,
        }
    }

    fn resident_zone_facts(
        &self,
        _: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        Ok(Some(Arc::clone(&self.0)))
    }
}

#[test]
fn restricted_partitions_preserve_bounds_but_invalidate_exact_extrema() -> VortexResult<()> {
    let input = BoundExpression::new_root(KEY);
    let min = AggRequest::expr(input.clone(), Min.bind(NumericalAggregateOpts::default()));
    let lower = ValueBound {
        input: input.clone(),
        upper: false,
    };
    let upper = ValueBound {
        input: input.clone(),
        upper: true,
    };
    let partition = |n: i64, exact| -> VortexResult<Arc<Plan>> {
        let value = Scalar::from(n).into_nullable();
        let stats = ZoneStats {
            min: Some(if exact {
                value.clone()
            } else {
                Scalar::from(n - 1).into_nullable()
            }),
            max: Some(value.clone()),
            is_exact: exact,
            null_count: Some(0),
            nan_count: Some(0),
        };
        let facts = ZoneFacts::column(
            ZoneBounds::Fixed {
                rows_per_zone: 2,
                row_count: 2,
            },
            input.clone(),
            vec![Some(stats)],
        )?;
        Ok(Arc::new(Plan::zoned(
            ConstantLeaf::new(value, 2).into_plan(),
            Arc::new(Resident(Arc::new(facts))),
        )))
    };
    let left = partition(7, true)?;
    let right = partition(4, false)?;
    assert_eq!(
        left.exact_summary(&min),
        Some(Scalar::from(7_i64).into_nullable())
    );
    assert_eq!(right.exact_summary(&min), None);
    let selected = Plan::Selected {
        data: Arc::clone(&left),
        restriction: crate::RowRestriction::Exclude(RowSet::from_range(1..2)),
    };
    assert!(selected.exact_summary(&min).is_none());
    assert!(selected.exact_summary(&AggRequest::row_count()).is_none());
    assert_eq!(selected.value_bound(&lower), left.value_bound(&lower));
    let restricted = Arc::new(Plan::Deleted {
        data: left,
        deletes: Arc::new(ResolvedDeleteSource::new(
            RowSet::from_indices(vec![0]).unwrap(),
        )),
    });
    assert_eq!(restricted.exact_summary(&min), None);
    let table = Plan::from_partitions(KEY, vec![restricted, right]);
    assert_eq!(
        table.value_bound(&lower),
        Some(Scalar::from(3_i64).into_nullable())
    );
    assert_eq!(
        table.value_bound(&upper),
        Some(Scalar::from(7_i64).into_nullable())
    );
    assert_eq!(table.exact_summary(&min), None);
    Ok(())
}

/// A comparison of scalar sort keys could hide a NaN in one of the groups.
/// Merging statistics must obey the same NaN policy as the requested MIN.
#[test]
fn exact_summary_merges_nan_groups_in_either_order() {
    let dtype = DType::Primitive(PType::F64, Nullability::Nullable);
    let value = Scalar::primitive(5.0_f64, Nullability::Nullable);
    let nan = Scalar::primitive(f64::NAN, Nullability::Nullable);
    let request = MetadataRequest::Exact(AggRequest::expr(
        BoundExpression::new_root(dtype),
        Min.bind(NumericalAggregateOpts { skip_nans: false }),
    ));
    for parts in [[nan.clone(), value.clone()], [value, nan]] {
        let result = request
            .combine_summaries(parts.into_iter().map(Some))
            .expect("two exact minima");
        assert!(ZoneStats::is_nan_scalar(&result));
    }
}
