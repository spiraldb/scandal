//! Sans-IO evidence pruning driver for the splitter.

use std::ops::Range;
use std::sync::Arc;
use vortex_array::ExecutionCtx;
use vortex_mask::Mask;

use crate::compile::evidence::ProofBatch;
use crate::format::ExpansionRequest;
use crate::io::IoScheduler;
use crate::kernel::zone_set::ZoneSet;
use crate::plan::{
    EvidenceCost, IndexEvidence, NodeTask, Plan, RowSet, SecondaryIndex, ZoneBounds, ZoneSource,
};
use crate::scan::EvidenceAction;

/// Share the binding cache across conjuncts on a single physical partition.
/// Only whole zones can be removed here. Existing row restrictions narrow the
/// preview but must not split a segment into one task per sparse row.
pub(super) fn prune_zones(
    evidence: Arc<dyn ZoneSource>,
    bounds: ZoneBounds,
    data: Arc<Plan>,
    active: RowSet,
    request: Arc<ExpansionRequest>,
    scheduler: &Arc<IoScheduler>,
) -> NodeTask<Option<Vec<Range<u64>>>> {
    NodeTask::new(evidence, bounds, scheduler, move |source, bounds, io| {
        Box::pin(async move {
            let conjuncts = request.open_conjuncts();
            let mut batch = ProofBatch::new(source, bounds, conjuncts.len() > 1);
            let mut ctx = ExecutionCtx::new(request.session().clone());
            let mut rejected = Mask::new_false(bounds.len());
            for conjunct in conjuncts {
                let Some(proof) = &conjunct.falsify_proof else {
                    continue;
                };
                let action = EvidenceAction::for_split(
                    request.evidence_policy(),
                    source.zone_stat_cost(&conjunct.filter_cols),
                    &data,
                    conjunct,
                    || active.difference(&ZoneSet::from_mask(rejected.clone()).rows(bounds)),
                    io.scheduler(),
                );
                if !action.should_probe() {
                    continue;
                }
                let mask = batch.eval(proof, io, &mut ctx).await?;
                if mask.len() == bounds.len() {
                    rejected = &rejected | &mask;
                    if rejected.all_true() {
                        return Ok(Some(Vec::new()));
                    }
                }
            }
            Ok((!rejected.all_false())
                .then(|| ZoneSet::from_mask(!&rejected).rows(bounds).to_runs_vec()))
        })
    })
}

/// Only resident lookups can reduce a split. The resulting restriction
/// survives slicing in child coordinates. Each split runs its own residual,
/// even if the lookup happened to be exact for the original request.
pub(super) fn lookup_rows(
    indexes: Vec<Arc<dyn SecondaryIndex>>,
    request: Arc<ExpansionRequest>,
    rows: u64,
    scheduler: &Arc<IoScheduler>,
) -> NodeTask<Option<RowSet>> {
    NodeTask::new(request, indexes, scheduler, move |request, indexes, io| {
        Box::pin(async move {
            let mut candidates: Option<RowSet> = None;
            for conjunct in request.open_conjuncts() {
                for source in indexes {
                    let Some(bound) = source.bind_index(&conjunct.eval) else {
                        continue;
                    };
                    if bound.cost() != Some(EvidenceCost::InMemory) {
                        continue;
                    }
                    let answer = bound.eval(0..rows, io).await?;
                    let (hits, exact) = match answer.within_child(rows) {
                        IndexEvidence::Unknown => continue,
                        IndexEvidence::Candidates(hits) => (hits, false),
                        IndexEvidence::Exact(hits) => (hits, true),
                    };
                    let hits = match candidates.take() {
                        Some(previous) => previous.intersect(&hits),
                        None => hits,
                    };
                    if hits.is_empty() {
                        return Ok(Some(hits));
                    }
                    candidates = Some(hits);
                    if exact {
                        break;
                    }
                }
            }
            Ok(candidates)
        })
    })
}

#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};

    use futures::future::BoxFuture;
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_error::{VortexResult, vortex_err};

    use super::{lookup_rows, prune_zones};
    use crate::compile::EvidenceEvaluator;
    use crate::io::{ByteRead, IoLimits, IoScheduler, ObjectSpec, ReadTarget};
    use crate::operator::scan::{EvidencePolicy, ScanRequest};
    use crate::plan::{
        BoundExpression, BoundIndex, ColumnSelection, ConstantLeaf, Emit, EvidenceCost,
        IndexEvidence, IoContext, RowSet, SecondaryIndex, ZoneBounds, ZoneSource, ZoneStatRequest,
        col, eq, lit,
    };
    use vortex_array::ArrayRef;

    #[derive(Debug)]
    struct ColdZones(ReadTarget);

    impl ZoneSource for ColdZones {
        fn zone_bounds(&self) -> ZoneBounds {
            ZoneBounds::Fixed {
                rows_per_zone: 5,
                row_count: 10,
            }
        }

        fn zone_stat_cost(&self, _: &ColumnSelection) -> Option<EvidenceCost> {
            Some(EvidenceCost::RequiresIo {
                estimated_bytes: 1024,
            })
        }

        fn bind_zone_stats<'a>(
            &'a self,
            requests: &'a [ZoneStatRequest<'a>],
            io: &'a mut IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
            Box::pin(async move {
                io.fetch([self.0]).await?;
                Ok(vec![None; requests.len()])
            })
        }
    }

    #[test]
    fn split_defers_cold_zones_when_filter_needs_no_payload() -> VortexResult<()> {
        let dtype = DType::Struct(
            StructFields::new(
                FieldNames::from(["k"]),
                vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
            ),
            Nullability::NonNullable,
        );
        let filter = eq(col("k"), lit(7_i64)).bind(&dtype)?;
        let request = ScanRequest::new(Some(filter), Emit::project_all(&dtype))
            .for_expansion(EvidenceEvaluator::default_session());
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let object = scheduler.register(ObjectSpec::nvme("zones", Some(1024)));
        let zones = Arc::new(ColdZones(ReadTarget::new(object, ByteRead::range(0, 1024))));
        let mut cx = Context::from_waker(Waker::noop());
        for policy in [EvidencePolicy::Adaptive, EvidencePolicy::WaitForEvidence] {
            let mut task = prune_zones(
                zones.clone(),
                zones.zone_bounds(),
                ConstantLeaf::null(dtype.clone(), 10).into_plan(),
                RowSet::from_range(0..10),
                Arc::new(request.clone().with_evidence_policy(policy)),
                &scheduler,
            );
            let result = task.poll(&mut cx);
            let mut reads = Vec::new();
            if policy == EvidencePolicy::Adaptive {
                assert!(matches!(result, Poll::Ready(Ok(None))));
                assert_eq!(scheduler.take_reads(1, &mut reads), 0);
            } else {
                assert!(result.is_pending());
                assert_eq!(scheduler.take_reads(1, &mut reads), 1);
                scheduler.complete(reads[0].id, Err(Arc::new(vortex_err!("failed zone read"))));
                assert!(matches!(task.poll(&mut cx), Poll::Ready(Err(_))));
            }
        }
        Ok(())
    }

    #[derive(Debug, Clone)]
    struct FixedIndex(IndexEvidence);

    impl SecondaryIndex for FixedIndex {
        fn bind_index(&self, _: &BoundExpression) -> Option<Box<dyn BoundIndex>> {
            Some(Box::new(self.clone()))
        }
    }

    impl BoundIndex for FixedIndex {
        fn cost(&self) -> Option<EvidenceCost> {
            Some(EvidenceCost::InMemory)
        }

        fn eval<'a>(
            &'a self,
            _: Range<u64>,
            _: &'a mut IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
            let answer = self.0.clone();
            Box::pin(async move { Ok(answer) })
        }
    }

    #[test]
    fn lookup_rows_continues_past_unknown_and_intersects_candidates() -> VortexResult<()> {
        let dtype = DType::Struct(
            StructFields::new(
                FieldNames::from(["k"]),
                vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
            ),
            Nullability::NonNullable,
        );
        let filter = eq(col("k"), lit(7_i64)).bind(&dtype)?;
        let request = Arc::new(
            ScanRequest::new(Some(filter), Emit::project_all(&dtype))
                .for_expansion(EvidenceEvaluator::default_session()),
        );
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));

        // Unknown from index 0 must NOT short-circuit index 1 (`Candidates`) or index 2 (`Exact`).
        let indexes: Vec<Arc<dyn SecondaryIndex>> = vec![
            Arc::new(FixedIndex(IndexEvidence::Unknown)),
            Arc::new(FixedIndex(IndexEvidence::Candidates(RowSet::from_indices(
                vec![1, 3, 5],
            )?))),
            Arc::new(FixedIndex(IndexEvidence::Exact(RowSet::from_indices(
                vec![3, 5, 7],
            )?))),
        ];
        let mut task = lookup_rows(indexes, request, 10, &scheduler);
        let Poll::Ready(res) = task.poll(&mut Context::from_waker(Waker::noop())) else {
            panic!("in-memory lookup_rows must resolve immediately");
        };
        assert_eq!(res?, Some(RowSet::from_indices(vec![3, 5])?));
        Ok(())
    }
}
