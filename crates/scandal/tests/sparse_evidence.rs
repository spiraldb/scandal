//! The size of a zone request follows the exact selection, even on a virtual leaf.

#![allow(clippy::tests_outside_test_module)]

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail};

use scandal::io::IoRequest;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::Emit;
use scandal::plan::{
    AggRequest, BoundExpression, DecodeContext, EvidenceCost, IndexEvidence, IoContext, LeafNode,
    Plan, ReadBuffers, RowSet, SecondaryIndex, ZoneBounds, ZoneSelection, ZoneSource, lit, lt,
    root,
};

const ID: DType = DType::Primitive(PType::U64, Nullability::NonNullable);

#[derive(Debug)]
struct SparseFile {
    zones: usize,
    decoded: AtomicUsize,
    answered: AtomicUsize,
}

impl LeafNode for SparseFile {
    fn row_count(&self) -> u64 {
        self.zones as u64
    }

    fn dtype(&self) -> &DType {
        &ID
    }

    fn reads(
        &self,
        _: &RowSet,
        _: &scandal::plan::ReadBuffers,
        _: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        assert!(rows.len() <= 2);
        self.decoded.fetch_add(1, Ordering::Relaxed);
        Ok(
            PrimitiveArray::from_iter(rows.to_runs_vec().into_iter().flatten().map(|r| {
                if r == 0 {
                    3_u64
                } else if r == self.row_count() - 1 {
                    7
                } else {
                    100
                }
            }))
            .into_array(),
        )
    }
}

impl ZoneSource for SparseFile {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: self.row_count(),
        }
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        zones: &'a ZoneSelection,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        Box::pin(async move {
            let mut out = Vec::with_capacity(requests.len());
            for req in requests {
                assert!(req.is_row_count());
                assert_eq!(zones.zone_count(), self.zones);
                assert!(zones.ordinals().eq([0, self.zones - 1]));
                self.answered
                    .fetch_add(zones.selected_count(), Ordering::Relaxed);
                out.push(vec![Some(Scalar::from(1_u64)); zones.selected_count()]);
            }
            Ok(out)
        })
    }
}

#[test]
fn two_hits_have_the_same_physical_work_at_any_distance() -> VortexResult<()> {
    for zones in [4, 1_000_000_000] {
        for order in [
            ScanOrder::Unordered,
            ScanOrder::RowOrdered,
            ScanOrder::ReverseRowOrdered,
        ] {
            let file = Arc::new(SparseFile {
                zones,
                decoded: AtomicUsize::new(0),
                answered: AtomicUsize::new(0),
            });
            let plan = Arc::new(Plan::zoned(
                Arc::new(Plan::Leaf(Arc::<SparseFile>::clone(&file))),
                Arc::<SparseFile>::clone(&file),
            ));
            let plan = Arc::new(Plan::indexed(plan, Arc::<SparseFile>::clone(&file)));
            let filter = lt(root(), lit(10_u64)).bind(&ID)?;
            let request = match order {
                ScanOrder::Unordered => ScanRequest::new(
                    Some(filter),
                    Emit::scalar_aggregate(vec![AggRequest::row_count()]),
                ),
                _ => ScanRequest::new(Some(filter), Emit::project_all(&ID)),
            };
            let scan = Scan::open(plan, request, order)?;
            let mut ctx = ExecutionCtx::new(scan.session().clone());
            let mut worker = scan.worker();
            let mut values = Vec::new();
            for turn in 0..128 {
                match worker.step()? {
                    ScanWorkerProgress::Compute(work) => {
                        worker.complete(work.execute())?;
                        continue;
                    }
                    ScanWorkerProgress::Batch(batch) => values.extend_from_slice(
                        batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>(),
                    ),
                    ScanWorkerProgress::Done => break,
                    ScanWorkerProgress::Yield => {}
                    ScanWorkerProgress::Blocked(_) => vortex_bail!("unexpected I/O"),
                }
                assert!(turn < 127);
            }
            if order == ScanOrder::Unordered {
                assert_eq!(worker.take_accumulators()?.finish()?, [Scalar::from(2_u64)]);
                assert_eq!(file.answered.load(Ordering::Relaxed), 2);
                assert_eq!(file.decoded.load(Ordering::Relaxed), 0);
            } else {
                assert_eq!(
                    values,
                    if order == ScanOrder::ReverseRowOrdered {
                        [7, 3]
                    } else {
                        [3, 7]
                    }
                );
                assert_eq!(file.decoded.load(Ordering::Relaxed), 1);
            }
        }
    }
    Ok(())
}

impl SecondaryIndex for SparseFile {
    fn bind_index(&self, _: &BoundExpression) -> Option<Box<dyn scandal::plan::BoundIndex>> {
        #[derive(Debug)]
        struct Bound(u64);
        impl scandal::plan::BoundIndex for Bound {
            fn cost(&self) -> Option<EvidenceCost> {
                Some(EvidenceCost::InMemory)
            }
            fn eval<'a>(
                &'a self,
                span: Range<u64>,
                _: &'a mut IoContext<'_>,
            ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
                Box::pin(async move {
                    let hits = RowSet::from_indices(vec![0, self.0 - 1])?;
                    Ok(IndexEvidence::Exact(
                        hits.intersect(&RowSet::from_range(span)),
                    ))
                })
            }
        }
        Some(Box::new(Bound(self.row_count())))
    }
}
