use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::future::BoxFuture;
use vortex_array::IntoArray;
use vortex_array::aggregate_fn::fns::{min::Min, null_count::NullCount, sum_v2::SumV2};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::compile::ZoneStats;
use crate::compile::evidence::ZoneFacts;
use crate::format::{ExpansionRequest, FileZone, FileZones, ZoneAnswers, ZoneGrain};
use crate::plan::{
    AggRequest, BoundExpression, ConstantLeaf, IoCx, LazyNode, MetadataRequest,
    NumericalAggregateOpts, Plan, RowDomain, RowSet, ValueBound, ZoneBounds, ZoneSource,
};
use crate::split::ResolvedDeleteSource;

const KEY: DType = DType::Primitive(PType::I64, Nullability::Nullable);

#[derive(Debug)]
struct File(RowDomain, ZoneAnswers, Option<Arc<AtomicU64>>);

impl LazyNode for File {
    fn row_domain(&self) -> RowDomain {
        self.2
            .as_ref()
            .map_or(self.0, |n| RowDomain::Exact(n.load(Ordering::Relaxed)))
    }

    fn dtype(&self) -> &DType {
        const { &KEY }
    }

    fn zone_aggregates(&self, _: &[MetadataRequest], _: ZoneGrain) -> Option<ZoneAnswers> {
        Some(self.1.clone())
    }

    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        unreachable!("resident zone lookup cannot expand files")
    }
}

fn file(domain: RowDomain, rows: &[u64]) -> Arc<Plan> {
    let unknown = Scalar::null(DType::Primitive(PType::U64, Nullability::Nullable));
    let answers = ZoneAnswers {
        zone_row_counts: rows.iter().copied().collect(),
        columns: vec![ConstantArray::new(unknown, rows.len()).into_array()],
        fine: true,
    };
    Arc::new(Plan::Lazy(Arc::new(File(domain, answers, None))))
}

#[test]
fn zone_boundaries_must_match_each_physical_file() {
    let request = [MetadataRequest::Exact(AggRequest::root(
        KEY,
        NullCount.bind(EmptyOptions),
    ))];
    let ask = |children| {
        Plan::from_partitions(KEY, children).zone_aggregates(&request, ZoneGrain::Finest)
    };
    let left = file(RowDomain::Exact(3), &[1, 2]);
    let right = file(RowDomain::Exact(4), &[4]);
    let empty = file(RowDomain::Exact(0), &[]);
    let valid = ask(vec![Arc::clone(&left), empty, Arc::clone(&right)]).expect("complete coverage");
    assert_eq!(valid.row_ranges().collect::<Vec<_>>(), [0..1, 1..3, 3..7]);

    let short = file(RowDomain::Exact(3), &[2]);
    let long = file(RowDomain::Exact(4), &[5]);
    assert!(ask(vec![short, long]).is_none());
    assert!(ask(vec![left, file(RowDomain::Estimated(0), &[]), right]).is_none());
    assert!(ask(vec![file(RowDomain::Estimated(3), &[3])]).is_none());
}

#[test]
fn malformed_zone_tables_cannot_prove_a_partition() {
    let request = [MetadataRequest::Exact(AggRequest::root(
        KEY,
        NullCount.bind(EmptyOptions),
    ))];
    let ask = |plan: &Plan| plan.zone_aggregates(&request, ZoneGrain::Reorderable);
    let full = RowDomain::Exact(u64::MAX);
    assert!(ask(&file(full, &[u64::MAX])).is_some());
    assert!(ask(&file(full, &[u64::MAX, 1])).is_none());
    assert!(ask(&file(full, &[0, u64::MAX])).is_none());
    assert!(ask(&file(full, &[])).is_none());

    let mut answers = ask(&file(full, &[u64::MAX])).expect("one valid zone");
    let malformed = |table| Plan::Lazy(Arc::new(File(full, table, None)));
    answers.zone_row_counts = [1, u64::MAX - 1].into_iter().collect();
    assert!(ask(&malformed(answers.clone())).is_none());
    answers.columns[0] = ConstantArray::new(Scalar::null(KEY), 2).into_array();
    assert!(ask(&malformed(answers.clone())).is_none());
    answers.columns.clear();
    assert!(ask(&malformed(answers)).is_none());
}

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
        deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_indices(vec![0]))),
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

#[test]
fn mixed_zone_table_finalizes_sum_without_losing_bounds() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I32, Nullability::Nullable);
    let input = BoundExpression::new_root(dtype.clone());
    let sum = MetadataRequest::Exact(AggRequest::expr(
        input.clone(),
        SumV2.bind(NumericalAggregateOpts::default()),
    ));
    let lower = MetadataRequest::Bound(ValueBound {
        input,
        upper: false,
    });
    let constant = Scalar::from(5_i32).into_nullable();
    let zone = FileZone {
        row_count: 3,
        sorted_descending: None,
        stats: ZoneStats {
            min: Some(constant.clone()),
            max: Some(constant.clone()),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        },
    };
    let expected = Scalar::from(15_i64).into_nullable();
    assert_eq!(zone.answer(&sum, &dtype), Some(expected));
    assert_eq!(zone.answer(&lower, &dtype), Some(constant));
    let questions = [sum, lower];
    let answers = FileZones {
        zones: vec![zone],
        fine: true,
    }
    .answer(&questions, &dtype)?;
    assert!(answers.covers(&questions, 3));
    Ok(())
}

#[test]
fn a_stable_total_cannot_move_a_cached_partition_boundary() {
    let request = [MetadataRequest::Exact(AggRequest::root(
        KEY,
        NullCount.bind(EmptyOptions),
    ))];
    let left = Arc::new(AtomicU64::new(3));
    let right = Arc::new(AtomicU64::new(4));
    let child = |extent, length| {
        let answer = file(RowDomain::Exact(length), &[length])
            .zone_aggregates(&request, ZoneGrain::Finest)
            .unwrap();
        Arc::new(Plan::Lazy(Arc::new(File(
            RowDomain::Estimated(0),
            answer,
            Some(extent),
        ))))
    };
    let plan = Plan::from_partitions(KEY, vec![child(left.clone(), 2), child(right.clone(), 5)]);
    left.store(2, Ordering::Relaxed);
    right.store(5, Ordering::Relaxed);
    assert!(plan.zone_aggregates(&request, ZoneGrain::Finest).is_none());
}
