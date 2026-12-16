use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::all_non_null::AllNonNull;
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::bound::{and, eq, gt_eq, lit, lt};
use vortex_expr::stats::bound::{all_non_null, null_count};
use vortex_expr::stats::rewrite::helpers::{max, min};
use vortex_functions::expr::bound_dynamic;
use vortex_mask::Mask;

use crate::compile::ZoneStats;
use crate::io::{IoLimits, IoScheduler};
use crate::plan::{
    FormatDispatch, FormatQueue, IoContext, ZoneBounds, ZoneSource, ZoneStatRequest,
};

use super::{CompiledProof, EvidenceEvaluator, ProofBatch};

#[derive(Debug, Default)]
struct Source {
    binds: AtomicUsize,
    short_cache: Option<bool>,
}

impl ZoneSource for Source {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 4,
            row_count: 10,
        }
    }

    fn try_cached_proof(&self, _: &BoundExpression, _: &ZoneBounds) -> Option<Mask> {
        (self.short_cache == Some(true)).then(|| Mask::new_true(1))
    }

    fn eval_proof_cached<'a>(
        &'a self,
        _: &'a BoundExpression,
        _: &'a ZoneBounds,
        _: &'a mut IoContext<'_>,
        _: &'a mut ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<Mask>>>> {
        (self.short_cache == Some(false)).then(|| ready(Ok(Some(Mask::new_true(4)))).boxed())
    }

    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        dtype: &'a DType,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        self.binds.fetch_add(1, Ordering::Relaxed);
        if agg.is::<AllNonNull>() {
            // Force synthesis from NullCount.
            return ready(Ok(None)).boxed();
        }
        let zone = |lo: i32, hi: i32, nulls| {
            Some(ZoneStats {
                min: Some(Scalar::from(lo)),
                max: Some(Scalar::from(hi)),
                null_count: Some(nulls),
                nan_count: None,
                is_exact: true,
            })
        };
        ready(ZoneStats::bind_stat_array(
            &[zone(0, 7, 1), zone(10, 14, 0), None],
            &self.zone_bounds(),
            input.dtype(),
            agg,
            dtype,
        ))
        .boxed()
    }
}

#[test]
fn mixed_hits_preserve_slot_order_unknown_zones_and_dynamic_rebinding() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let source = Source::default();
    let bounds = source.zone_bounds();
    let mut batch = ProofBatch::new(&source, &bounds, true);
    let rules = EvidenceEvaluator::default_session();
    let dtype = DType::Primitive(PType::I32, Nullability::Nullable);
    let root = || BoundExpression::new_root(dtype.clone());
    let falsify = CompiledProof::compile(lt(max(&root(), rules).expect("max"), lit(9_i32)))?;
    let satisfy = CompiledProof::compile(and(
        gt_eq(min(&root(), rules).expect("min"), lit(10_i32)),
        and(
            lt(max(&root(), rules).expect("max"), lit(20_i32)),
            all_non_null(root()),
        ),
    ))?;
    let next = CompiledProof::compile(and(
        all_non_null(root()),
        gt_eq(min(&root(), rules).expect("min"), lit(5_i32)),
    ))?;
    let counts = CompiledProof::compile(eq(null_count(root()), lit(0_u64)))?;
    for (proof, expected, binds) in [
        (&falsify, [true, false, false], 1),
        (&satisfy, [false, true, false], 4),
        (&next, [false, true, false], 4),
        (&counts, [false, true, false], 4),
    ] {
        let mask = batch
            .eval_now(proof, &mut io, &mut ctx)
            .expect("resident")?;
        assert_eq!(std::array::from_fn(|z| mask.value(z)), expected);
        assert_eq!(source.binds.load(Ordering::Relaxed), binds);
    }

    let dynamic = CompiledProof::compile(all_non_null(bound_dynamic(
        CompareOperator::Gt,
        || None,
        dtype.clone(),
        true,
        root(),
    )))?;
    for binds in [6, 8] {
        let mask = batch
            .eval_now(&dynamic, &mut io, &mut ctx)
            .expect("resident")?;
        assert_eq!(std::array::from_fn(|z| mask.value(z)), [false, true, false]);
        assert_eq!(source.binds.load(Ordering::Relaxed), binds);
    }
    Ok(())
}

#[test]
fn wrong_window_cache_hits_cannot_discard_a_zone() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let root = BoundExpression::new_root(DType::Primitive(PType::I32, Nullability::Nullable));
    let proof = CompiledProof::compile(lt(
        max(&root, EvidenceEvaluator::default_session()).unwrap(),
        lit(0_i32),
    ))?;
    for short_cache in [false, true] {
        let source = Source {
            short_cache: Some(short_cache),
            ..Source::default()
        };
        let bounds = source.zone_bounds();
        for mask in [
            EvidenceEvaluator::eval_proof_now(
                &proof.raw_proof,
                &source,
                &bounds,
                &mut io,
                &mut ctx,
            ),
            EvidenceEvaluator::eval_compiled_proof_now(&proof, &source, &bounds, &mut io, &mut ctx),
        ] {
            let mask = mask.expect("resident")?;
            assert_eq!((mask.len(), mask.true_count()), (3, 0));
        }
        assert_eq!(source.binds.load(Ordering::Relaxed), 2);
    }
    Ok(())
}

#[derive(Debug)]
struct MissingFirst;

impl ZoneSource for MissingFirst {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: 3,
        }
    }

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [ZoneStatRequest<'a>],
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        assert_eq!(requests.len(), 2);
        ready(Ok(vec![Some(ConstantArray::new(1_i32, 3).into_array())])).boxed()
    }
}

#[test]
fn missing_first_stat_cannot_change_the_identity_of_the_second() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let input = BoundExpression::new_root(DType::Primitive(PType::I32, Nullability::Nullable));
    let rules = EvidenceEvaluator::default_session();
    let proof = CompiledProof::compile(vortex_expr::bound::or(
        lt(max(&input, rules).expect("max"), lit(3_i32)),
        gt_eq(min(&input, rules).expect("min"), lit(10_i32)),
    ))?;
    let mask = EvidenceEvaluator::eval_compiled_proof_now(
        &proof,
        &MissingFirst,
        &MissingFirst.zone_bounds(),
        &mut io,
        &mut ctx,
    )
    .expect("resident")?;
    assert!(mask.all_false());
    Ok(())
}

#[test]
fn one_shot_operator_inspection_cannot_run_or_orphan_proof_work() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let mut scope = scheduler.scope();
    let queue = Arc::new(FormatQueue::default());
    scope.format_dispatch = FormatDispatch::Operator(Arc::downgrade(&queue));
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let root = BoundExpression::new_root(DType::Primitive(PType::I32, Nullability::Nullable));
    let proof = CompiledProof::compile(lt(
        max(&root, EvidenceEvaluator::default_session()).unwrap(),
        lit(0_i32),
    ))?;
    let source = Source::default();
    let bounds = source.zone_bounds();
    assert!(
        EvidenceEvaluator::eval_proof_now(&proof.raw_proof, &source, &bounds, &mut io, &mut ctx,)
            .is_none()
    );
    assert!(
        EvidenceEvaluator::eval_compiled_proof_now(&proof, &source, &bounds, &mut io, &mut ctx,)
            .is_none()
    );
    assert_eq!(queue.ready(), 0);
    assert!(!queue.awaiting_reply());
    Ok(())
}
