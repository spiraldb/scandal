//! A secondary index can discharge a predicate without preserving whole physical zones.

#![allow(clippy::tests_outside_test_module)]

use parking_lot::Mutex;
use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::aggregate_fn::EmptyOptions;
use vortex_array::aggregate_fn::fns::first::First;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use scandal::compile::ScanProgram;
use scandal::io::IoRequest;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, SubtreeRanking, WorkerProgress};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, BoundExpression, EvidenceCost, IndexEvidence,
    LeafDecodeContext, LeafNode, NodeIo, NumericalAggregateOpts, Plan, ReadBuffers, RowSet,
    SecondaryIndex, ZoneBounds, ZoneSelection, ZoneSource, lit, lt, root,
};
use scandal::split::ResolvedDeleteSource;

#[derive(Debug)]
struct Values {
    array: ArrayRef,
    decoded: Mutex<Vec<u64>>,
}

impl LeafNode for Values {
    fn row_count(&self) -> u64 {
        self.array.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.array.dtype()
    }

    fn reads(&self, _: &RowSet, _: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        rows: &RowSet,
        _: &ReadBuffers,
        _: &mut LeafDecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let mask = rows
            .slice_to_mask(0..self.row_count())
            .ok_or_else(|| vortex_err!("empty decode"))?;
        self.decoded
            .lock()
            .extend(rows.to_runs_vec().into_iter().flatten());
        self.array.filter(mask)
    }
}

#[derive(Debug)]
struct LessThanTen {
    has_partial: bool,
}

impl ZoneSource for LessThanTen {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Ragged(Arc::from([0..3, 3..8, 8..10, 10..12]))
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        zones: &'a ZoneSelection,
        _: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        Box::pin(async move {
            assert!(req.func.is::<SumV2>());
            assert_eq!(zones.zone_count(), 4);
            assert!(zones.ordinals().eq([0, 3]));
            let first = if self.has_partial {
                Some(SumV2::partial_from_sum(
                    Scalar::primitive(6_u64, Nullability::Nullable),
                    false,
                )?)
            } else {
                None
            };
            // The last partial occupies slot 1 but belongs to physical zone 3.
            let last =
                SumV2::partial_from_sum(Scalar::primitive(16_u64, Nullability::Nullable), false)?;
            Ok(vec![first, Some(last)])
        })
    }
}

#[test]
fn exact_hits_survive_partial_zone_folding_and_missing_metadata() -> VortexResult<()> {
    // The first run crosses a zone boundary. The middle zone's two hits span
    // its entire extent, so checking just the endpoints would fold three holes.
    for has_partial in [true, false] {
        for delete in [false, true] {
            let values = Arc::new(Values {
                array: PrimitiveArray::from_iter([1_u64, 2, 3, 4, 40, 50, 60, 8, 80, 90, 7, 9])
                    .into_array(),
                decoded: Mutex::default(),
            });
            let filter = lt(root(), lit(10_u64)).bind(values.dtype())?;
            let sum = AggRequest::root(
                values.dtype().clone(),
                SumV2.bind(NumericalAggregateOpts::default()),
            );
            let query = ScanProgram::compile_aggregates(Some(filter), vec![sum]);
            let leaf = Arc::clone(&values);
            let source = Arc::new(LessThanTen { has_partial });
            let plan = Plan::Indexed {
                data: Arc::new(Plan::Zoned {
                    data: Arc::new(Plan::Leaf(leaf)),
                    zones: Arc::<LessThanTen>::clone(&source),
                }),
                index: source,
            };
            let plan = if delete {
                Plan::Deleted {
                    data: Arc::new(plan),
                    deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_range(3..4))),
                }
            } else {
                plan
            };
            let scan = Scan::open(
                Arc::new(plan),
                ScanRequest::from(Arc::new(query)),
                ScanOrder::Unordered,
            )?;
            let mut worker = scan.worker();
            for step in 0..256 {
                if matches!(worker.step()?, WorkerProgress::Done) {
                    break;
                }
                if step == 255 {
                    vortex_bail!("in-memory scan did not finish");
                }
            }
            let result = worker.take_accumulators()?.finish()?;
            assert_eq!(
                result,
                [Scalar::primitive(
                    if delete { 30_u64 } else { 34_u64 },
                    Nullability::Nullable
                )]
            );
            let mut decoded = values.decoded.lock();
            decoded.sort_unstable();
            let expected = [0, 1, 2, 3, 7]
                .into_iter()
                .filter(|&row| !(has_partial && row < 3 || delete && row == 3))
                .collect::<Vec<_>>();
            assert_eq!(*decoded, expected);
        }
    }
    Ok(())
}

/// The first zone must execute on data. An available answer for the second
/// zone cannot enter an order-sensitive accumulator before the first one.
#[derive(Debug)]
struct LaterFirst;

impl ZoneSource for LaterFirst {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 5,
            row_count: 10,
        }
    }

    fn eval_aggregate<'a>(
        &'a self,
        request: &'a AggRequest,
        selected: &'a ZoneSelection,
        _: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        assert!(request.func.is::<First>());
        Box::pin(async move {
            Ok(selected
                .ordinals()
                .map(|z| (z == 1).then(|| Scalar::primitive(6_i64, Nullability::Nullable)))
                .collect())
        })
    }
}

#[test]
fn later_metadata_does_not_win_first_over_earlier_data() -> VortexResult<()> {
    let values = Arc::new(Values {
        array: PrimitiveArray::from_iter(1_i64..=10).into_array(),
        decoded: Mutex::default(),
    });
    let first = AggRequest::root(values.dtype().clone(), First.bind(EmptyOptions));
    let query = ScanProgram::compile_aggregates(None, vec![first]);
    let plan = Plan::Zoned {
        data: Arc::new(Plan::Leaf(values)),
        zones: Arc::new(LaterFirst),
    };
    let scan = Scan::open(
        Arc::new(plan),
        ScanRequest::from(Arc::new(query)),
        ScanOrder::Unordered,
    )?;
    let mut worker = scan.worker();
    for _ in 0..256 {
        if matches!(worker.step()?, WorkerProgress::Done) {
            assert_eq!(
                worker.finish_aggregates()?,
                [Scalar::primitive(1_i64, Nullability::Nullable)]
            );
            return Ok(());
        }
    }
    vortex_bail!("in-memory scan did not finish")
}

#[derive(Debug)]
struct LaterSums;

impl ZoneSource for LaterSums {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: 3,
        }
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        selected: &'a ZoneSelection,
        _: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        Box::pin(async move {
            if req.func.is::<Min>() || req.func.is::<Max>() {
                return Ok(selected
                    .ordinals()
                    .map(|z| Some(Scalar::from([-1_i64, i64::MAX, 1][z])))
                    .collect());
            }
            let partial = |n: i64| {
                SumV2::partial_from_sum(Scalar::primitive(n, Nullability::Nullable), false)
            };
            selected
                .ordinals()
                .map(|z| match z {
                    0 => Ok(None),
                    1 => partial(i64::MAX).map(Some),
                    _ => partial(1).map(Some),
                })
                .collect()
        })
    }
}

#[test]
fn signed_sum_keeps_the_earlier_negative_term_before_the_overflow_boundary() -> VortexResult<()> {
    let values = Arc::new(Values {
        array: PrimitiveArray::from_iter([-1_i64, i64::MAX, 1]).into_array(),
        decoded: Mutex::default(),
    });
    let sum = AggRequest::root(
        values.dtype().clone(),
        SumV2.bind(NumericalAggregateOpts::default()),
    );
    let query = ScanProgram::compile_aggregates(None, vec![sum]);
    let plan = Plan::Zoned {
        data: Arc::new(Plan::Leaf(values)),
        zones: Arc::new(LaterSums),
    };
    let order = SubtreeRanking::descending(root().bind(plan.dtype())?).with_min_zone_rows(1);
    let plan = Arc::new(plan);
    let request = ScanRequest::from(Arc::new(query));
    for ranked in [false, true] {
        let builder = Scan::builder(Arc::clone(&plan), request.clone(), ScanOrder::Unordered)?;
        let scan = if ranked {
            builder.with_subtree_ranking(order.clone())
        } else {
            builder
        }
        .start();
        check_sum(&scan)?;
    }
    Ok(())
}

fn check_sum(scan: &Scan) -> VortexResult<()> {
    let mut worker = scan.worker();
    for _ in 0..256 {
        if matches!(worker.step()?, WorkerProgress::Done) {
            assert_eq!(
                worker.finish_aggregates()?,
                [Scalar::primitive(i64::MAX, Nullability::Nullable)]
            );
            return Ok(());
        }
    }
    vortex_bail!("in-memory scan did not finish")
}

impl SecondaryIndex for LessThanTen {
    fn index_cost(&self, _: &BoundExpression) -> Option<EvidenceCost> {
        Some(EvidenceCost::InMemory)
    }

    fn eval_index<'a>(
        &'a self,
        _: &'a BoundExpression,
        span: Range<u64>,
        _: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        Box::pin(async move {
            let hits = RowSet::from_ranges([0..4, 7..8, 10..12]);
            let selected = hits.intersect(&RowSet::from_range(span));
            Ok(IndexEvidence::Exact(selected))
        })
    }
}
