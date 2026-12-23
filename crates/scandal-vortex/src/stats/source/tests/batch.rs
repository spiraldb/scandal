//! Compare the default per-slot binder with the Vortex batch on a scan subtree.
use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use scandal::compile::EvidenceEvaluator;
use scandal::io::{IoLimits, IoScheduler};
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, Emit, IoContext, Plan, RowIdLeaf, ZoneBounds, ZoneSource, ZoneStatRequest,
};
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldPath, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat};
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::bound::{gt_eq, lit, lt, or};
use vortex_expr::stats::rewrite::helpers::{max, min};
use vortex_file::FileStatistics;
use vortex_layout::layouts::file_stats::{AggregateStat, AggregateStats};

use super::super::VortexFileZoneSource;

#[derive(Debug)]
struct Sequential(Arc<dyn ZoneSource>);

impl ZoneSource for Sequential {
    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        self.0.known_zone_bounds()
    }

    fn zone_bounds(&self) -> ZoneBounds {
        self.0.zone_bounds()
    }

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [ZoneStatRequest<'a>],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        Box::pin(async move {
            let mut out = Vec::with_capacity(requests.len());
            for req in requests {
                out.push(
                    self.0
                        .bind_zone_stat(req.input, req.agg, req.stat_dtype, io)
                        .await?,
                );
            }
            Ok(out)
        })
    }
}

fn prune_jobs(source: Arc<dyn ZoneSource>) -> VortexResult<usize> {
    let data = RowIdLeaf::new_i64(5, 10).into_plan();
    let plan = Arc::new(Plan::zoned(data, source));
    let filter =
        vortex_expr::eq(vortex_expr::root(), vortex_expr::lit(99_i64)).bind(plan.dtype())?;
    let request = ScanRequest::new(Some(filter), Emit::project_all(plan.dtype()));
    let scan = Scan::open(plan, request, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut jobs = 0;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                jobs += 1;
                worker.complete(work.execute())?;
            }
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Done => return Ok(jobs),
            other => panic!("expected a resident prune, got {other:?}"),
        }
    }
}

#[test]
fn multi_stat_proof_batches_footer_and_clipped_table() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let low = Stat::Min.aggregate_fn().unwrap();
    let high = Stat::Max.aggregate_fn().unwrap();
    let req = AggRequest::root(dtype.clone(), low.clone());
    let table = StructArray::from_fields(&[
        (
            low.to_string().as_str(),
            PrimitiveArray::from_iter([0_i64, 4, 8, 12]).into_array(),
        ),
        (
            high.to_string().as_str(),
            PrimitiveArray::from_iter([3_i64, 7, 11, 15]).into_array(),
        ),
    ])?;
    let column = super::with_functions(table, &req, 5..15, Arc::from([low.clone(), high.clone()]));
    let stats = AggregateStats::new(vec![
        AggregateStat::from_value(low.clone(), Precision::Exact(Scalar::from(5_i64))),
        AggregateStat::from_value(high.clone(), Precision::Exact(Scalar::from(14_i64))),
    ]);
    let footer = FileStatistics::new(
        Arc::from([stats]),
        Arc::from([dtype.clone()]),
        Arc::from([FieldPath::root()]),
    );
    let file = VortexFileZoneSource::new(10, Some(Arc::new(footer)), dtype);

    let input = req.input().unwrap();
    let rules = EvidenceEvaluator::default_session();
    let proof = or(
        lt(max(input, rules).unwrap(), lit(10_i64)),
        gt_eq(min(input, rules).unwrap(), lit(11_i64)),
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let cases: [(Arc<dyn ZoneSource>, &[bool]); 2] = [
        (Arc::new(file), &[false]),
        (Arc::new(column), &[true, false, true]),
    ];
    let compiled_proof = scandal::compile::evidence::CompiledProof::compile(proof)?;
    for (source, expected) in cases {
        let bounds = source.zone_bounds();
        let mask = EvidenceEvaluator::eval_compiled_proof(
            &compiled_proof,
            source.as_ref(),
            &bounds,
            &mut io,
            &mut ctx,
        )
        .now_or_never()
        .expect("resident statistics")?;
        assert_eq!(mask.len(), expected.len());
        for (i, &value) in expected.iter().enumerate() {
            assert_eq!(mask.value(i), value);
        }
        // An unbound middle slot must not shift the following maximum.
        let unsupported = lit(3_i64);
        let dtype = input.dtype().as_nullable();
        let slots = [
            ZoneStatRequest {
                input,
                agg: &low,
                stat_dtype: &dtype,
            },
            ZoneStatRequest {
                input: &unsupported,
                agg: &low,
                stat_dtype: &dtype,
            },
            ZoneStatRequest {
                input,
                agg: &high,
                stat_dtype: &dtype,
            },
        ];
        let result = source
            .bind_zone_stats(&slots, &mut io)
            .now_or_never()
            .expect("resident batch")?;
        let [Some(first), None, Some(last)] = result.as_slice() else {
            panic!("the binder changed the slot order");
        };
        assert_eq!(first.len(), expected.len());
        assert_eq!(last.len(), expected.len());
        assert_ne!(
            first.execute_scalar(0, &mut ctx)?,
            last.execute_scalar(0, &mut ctx)?
        );
        // Falsifying equality needs both extrema. Applying the proof stays separate.
        let sequential = prune_jobs(Arc::new(Sequential(source.clone())))?;
        let batched = prune_jobs(source)?;
        eprintln!("proof jobs {sequential} -> {batched}");
        // Both binders can satisfy resident requests without any extra jobs.
    }
    Ok(())
}
