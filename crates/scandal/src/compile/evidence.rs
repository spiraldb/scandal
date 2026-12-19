//! Vectorized `ZoneSource` proof compiler and evaluator built on `vortex_expr::stats`.

mod batch;
mod facts;
mod membership;
mod resident;
pub use membership::IntegerMembership;
pub use resident::{ProofColumn, ResidentProof, ZoneTable};

pub(crate) use batch::ProofBatch;

pub use facts::ZoneFacts;

use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll, Waker};

use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, FieldName, FieldNames, Nullability, StructFields};
use vortex_array::expr::{BoundExpression, ExactBoundExpr};
use vortex_array::scalar::StringLike;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::{CompareOperator, FloatOrder};
use vortex_array::scalar_fn::{ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::bound::{
    and as bound_and, compare_with_mode as bound_cmp_mode, eq as bound_eq, gt_eq as bound_gt_eq,
    lit as bound_lit, lt as bound_lt, or_collect as bound_or_collect,
};
use vortex_expr::stats::StatsSession;
use vortex_expr::stats::bind::{StatBinder, bind_stats};
use vortex_expr::stats::rewrite::helpers::{
    max as stat_max, min as stat_min, null_count as stat_null_count,
};
use vortex_expr::stats::rewrite::{BoundExpressionPruneExt, StatsRewriteRule};
use vortex_expr::stats::session::StatsSessionExt;
use vortex_expr::stats::stat_fn::StatFn;
use vortex_expr::traversal::{TraversalOrder, pre_order_visit_down};
use vortex_functions::like::Like;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::plan::{DynamicExprUpdates, IoContext, ZoneBounds, ZoneSource};

pub(crate) static PRUNE_SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
    let session = VortexSession::empty()
        .with::<vortex_array::dtype::session::DTypeSession>()
        .with::<vortex_array::session::ArraySession>()
        .with::<vortex_array::optimizer::kernels::KernelSession>()
        .with::<vortex_array::scalar_fn::session::ScalarFnSession>()
        .with::<vortex_array::aggregate_fn::session::AggregateFnSession>()
        .with::<vortex_array::memory::MemorySession>()
        .with::<StatsSession>();
    vortex_expr::initialize(&session);
    vortex_functions::initialize(&session);
    EvidenceEvaluator::register_rules(&session);
    session
});

/// Sound IEEE-754 float falsification without requiring `NanCount` (`R6` Parquet):
/// under `FloatOrder::Ieee754`, any `<`, `<=`, `>`, `>=`, `==` against a `NaN` row evaluates to
/// `false`, so non-`NaN` `[min, max]` outer bounds (with `±0.0` widened) falsify soundly even when
/// `nan_count` is unknown (`None`). `NotEq`, `TotalOrder`, and `satisfy` still require `NanCount`.
#[derive(Debug)]
struct Ieee754FloatFalsifyRule;

impl StatsRewriteRule for Ieee754FloatFalsifyRule {
    fn scalar_fn_id(&self) -> ScalarFnId {
        Compare.id()
    }

    fn falsify(
        &self,
        expr: &BoundExpression,
        session: &VortexSession,
    ) -> VortexResult<Option<BoundExpression>> {
        let options = expr.as_::<Compare>();
        if options.compare_mode().float_order() != FloatOrder::Ieee754
            || options.operator() == CompareOperator::NotEq
        {
            return Ok(None);
        }
        let lhs = expr.child(0);
        let rhs = expr.child(1);
        if !lhs.dtype().is_float() && !rhs.dtype().is_float() {
            return Ok(None);
        }
        let cmp = |op, a, b| bound_cmp_mode(op, options.compare_mode(), a, b);
        Ok(match options.operator() {
            CompareOperator::Eq => {
                let left = stat_min(lhs, session)
                    .zip(stat_max(rhs, session))
                    .map(|(a, b)| cmp(CompareOperator::Gt, a, b));
                let right = stat_min(rhs, session)
                    .zip(stat_max(lhs, session))
                    .map(|(a, b)| cmp(CompareOperator::Gt, a, b));
                bound_or_collect(left.into_iter().chain(right))
            }
            CompareOperator::Gt => stat_max(lhs, session)
                .zip(stat_min(rhs, session))
                .map(|(a, b)| cmp(CompareOperator::Lte, a, b)),
            CompareOperator::Gte => stat_max(lhs, session)
                .zip(stat_min(rhs, session))
                .map(|(a, b)| cmp(CompareOperator::Lt, a, b)),
            CompareOperator::Lt => stat_min(lhs, session)
                .zip(stat_max(rhs, session))
                .map(|(a, b)| cmp(CompareOperator::Gte, a, b)),
            CompareOperator::Lte => stat_min(lhs, session)
                .zip(stat_max(rhs, session))
                .map(|(a, b)| cmp(CompareOperator::Gt, a, b)),
            CompareOperator::NotEq => None,
        })
    }
}

/// Satisfy + `\u{10FFFF}` max-Unicode falsify rule for non-negated case-sensitive SQL `LIKE`.
#[derive(Debug)]
struct LikePrefixSatisfyRule;

enum PureLikePattern {
    Exact(String),
    PurePrefix(String),
    LeadingPrefixOnly(String),
}

impl PureLikePattern {
    fn parse(pattern: &str) -> Option<Self> {
        let mut prefix = String::with_capacity(pattern.len());
        let mut chars = pattern.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '\\' => match chars.next() {
                    Some(escaped) => prefix.push(escaped),
                    None => prefix.push('\\'),
                },
                '%' => {
                    while chars.peek() == Some(&'%') {
                        let _ = chars.next();
                    }
                    return if chars.peek().is_none() {
                        Some(Self::PurePrefix(prefix))
                    } else if !prefix.is_empty() {
                        Some(Self::LeadingPrefixOnly(prefix))
                    } else {
                        None
                    };
                }
                '_' => {
                    return (!prefix.is_empty()).then_some(Self::LeadingPrefixOnly(prefix));
                }
                other => prefix.push(other),
            }
        }
        Some(Self::Exact(prefix))
    }
}

impl StatsRewriteRule for LikePrefixSatisfyRule {
    fn scalar_fn_id(&self) -> ScalarFnId {
        Like.id()
    }

    fn falsify(
        &self,
        expr: &BoundExpression,
        session: &VortexSession,
    ) -> VortexResult<Option<BoundExpression>> {
        let opts = expr.as_::<Like>();
        if opts.negated || opts.case_insensitive {
            return Ok(None);
        }
        let Some(pat_lit) = expr.child(1).as_opt::<Literal>() else {
            return Ok(None);
        };
        let Some(pat_utf8) = pat_lit.as_utf8_opt() else {
            return Ok(None);
        };
        let Some(pat_str) = pat_utf8.value() else {
            return Ok(Some(bound_lit(true)));
        };
        let source = expr.child(0);
        // Handle `\u{10FFFF}%` overflow where `String::increment()` returns `Err`:
        // `max(source) < prefix` is still a sound lower-side falsifier!
        match PureLikePattern::parse(pat_str.as_str()) {
            Some(PureLikePattern::PurePrefix(p) | PureLikePattern::LeadingPrefixOnly(p))
                if !p.is_empty() && p.clone().increment().is_err() =>
            {
                Ok(stat_max(source, session)
                    .map(|src_max| bound_lt(src_max, bound_lit(p.as_str()))))
            }
            _ => Ok(None),
        }
    }

    fn satisfy(
        &self,
        expr: &BoundExpression,
        session: &VortexSession,
    ) -> VortexResult<Option<BoundExpression>> {
        let opts = expr.as_::<Like>();
        if opts.negated || opts.case_insensitive {
            return Ok(None);
        }
        let Some(pat_lit) = expr.child(1).as_opt::<Literal>() else {
            return Ok(None);
        };
        let Some(pat_utf8) = pat_lit.as_utf8_opt() else {
            return Ok(None);
        };
        let Some(pat_str) = pat_utf8.value() else {
            return Ok(None);
        };
        let source = expr.child(0);
        let Some(nc) = stat_null_count(source, session) else {
            return Ok(None);
        };
        let non_null = bound_eq(nc, bound_lit(0_u64));

        Ok(match PureLikePattern::parse(pat_str.as_str()) {
            Some(PureLikePattern::Exact(text)) => stat_min(source, session)
                .zip(stat_max(source, session))
                .map(|(s_min, s_max)| {
                    bound_and(
                        non_null,
                        bound_and(
                            bound_eq(s_min, bound_lit(text.as_str())),
                            bound_eq(s_max, bound_lit(text.as_str())),
                        ),
                    )
                }),
            Some(PureLikePattern::PurePrefix(prefix)) => {
                if prefix.is_empty() {
                    // `LIKE '%'` matches every non-null string!
                    return Ok(Some(non_null));
                }
                let Some(s_min) = stat_min(source, session) else {
                    return Ok(None);
                };
                let lo_ok = bound_gt_eq(s_min, bound_lit(prefix.as_str()));
                match prefix.increment() {
                    Ok(succ) => stat_max(source, session).map(|s_max| {
                        bound_and(
                            non_null,
                            bound_and(lo_ok, bound_lt(s_max, bound_lit(succ.as_str()))),
                        )
                    }),
                    // Prefix is all `\u{10FFFF}`: every valid UTF-8 string `>= prefix` starts with `prefix`!
                    Err(_) => Some(bound_and(non_null, lo_ok)),
                }
            }
            Some(PureLikePattern::LeadingPrefixOnly(_)) | None => None,
        })
    }
}

struct TableStatBinder<'a> {
    stats_scope: &'a DType,
    map: &'a FxHashMap<(ExactBoundExpr, AggregateFnRef), FieldName>,
}

impl StatBinder for TableStatBinder<'_> {
    fn bind_aggregate(
        &self,
        input: &BoundExpression,
        aggregate_fn: &AggregateFnRef,
        _stat_dtype: &DType,
    ) -> VortexResult<Option<BoundExpression>> {
        let key = (ExactBoundExpr(input.clone()), aggregate_fn.clone());
        let Some(field_name) = self.map.get(&key) else {
            return Ok(None);
        };
        Ok(Some(vortex_expr::bound::get_item(
            field_name.clone(),
            BoundExpression::new_root(self.stats_scope.clone()),
        )))
    }
}

/// A pre-compiled stat slot extracted from a proof expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledStatSlot {
    pub input: BoundExpression,
    pub agg: AggregateFnRef,
    pub stat_dtype: DType,
    pub nullable_stat_dtype: DType,
    pub field_name: FieldName,
    pub(crate) shareable: bool,
}

/// A pre-compiled `falsify` or `satisfy` proof expression with its stat slots,
/// `stats_scope` struct dtype, and pre-lowered expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledProof {
    pub raw_proof: BoundExpression,
    pub stat_slots: Arc<[CompiledStatSlot]>,
    pub stats_scope: DType,
    pub lowered_expr: BoundExpression,
}

impl CompiledProof {
    fn evaluate_bound(
        &self,
        bounds: &ZoneBounds,
        mut bind: impl FnMut(&CompiledStatSlot, &mut ExecutionCtx) -> VortexResult<Option<ArrayRef>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Mask> {
        let nzones = bounds.len();
        if nzones == 0 {
            return Ok(Mask::new_false(0));
        }

        let mut fields = Vec::with_capacity(self.stat_slots.len());
        for slot in self.stat_slots.iter() {
            let column = bind(slot, ctx)?;
            fields.push(slot.column(column, nzones));
        }
        self.apply(fields, bounds, &mut None, ctx)
    }

    /// Pre-compiles a `falsify` or `satisfy` proof expression once so per-zone
    /// evaluation avoids AST walks, `FxHashMap`s, `format!`s, and `bind_stats` rewrites.
    pub fn compile(proof: BoundExpression) -> VortexResult<Self> {
        let mut requests: Vec<(ExactBoundExpr, AggregateFnRef, DType)> = Vec::new();
        let _ = pre_order_visit_down(&proof, |node: &BoundExpression| {
            if let Some(opts) = node.as_opt::<StatFn>() {
                let key = ExactBoundExpr(node.child(0).clone());
                let agg = opts.aggregate_fn().clone();
                if !requests.iter().any(|(k, a, _)| k == &key && a == &agg) {
                    requests.push((key, agg, node.dtype().clone()));
                }
                return Ok(TraversalOrder::Skip);
            }
            Ok(TraversalOrder::Continue)
        });

        let mut stat_slots = Vec::with_capacity(requests.len());
        let mut field_names = Vec::with_capacity(requests.len());
        let mut field_dtypes = Vec::with_capacity(requests.len());
        #[allow(clippy::mutable_key_type)]
        let mut bound_map: FxHashMap<(ExactBoundExpr, AggregateFnRef), FieldName> =
            FxHashMap::default();

        for (idx, (key, agg, stat_dtype)) in requests.into_iter().enumerate() {
            let nullable_stat_dtype = stat_dtype.as_nullable();
            let field_name = FieldName::from(format!("__s_{idx}"));
            field_names.push(field_name.clone());
            field_dtypes.push(nullable_stat_dtype.clone());
            bound_map.insert((key.clone(), agg.clone()), field_name.clone());
            stat_slots.push(CompiledStatSlot {
                shareable: DynamicExprUpdates::new(&key.0).is_none(),
                input: key.0,
                agg,
                stat_dtype,
                nullable_stat_dtype,
                field_name,
            });
        }

        let stats_scope = DType::Struct(
            StructFields::new(FieldNames::from(field_names), field_dtypes),
            Nullability::NonNullable,
        );
        let binder = TableStatBinder {
            stats_scope: &stats_scope,
            map: &bound_map,
        };
        let lowered_expr = bind_stats(proof.clone(), &binder)?;

        Ok(Self {
            raw_proof: proof,
            stat_slots: stat_slots.into(),
            stats_scope,
            lowered_expr,
        })
    }
}

/// Compiler and vectorized evaluator for `vortex_expr::stats` `falsify` & `satisfy` proofs.
#[derive(Debug, Default)]
pub struct EvidenceEvaluator;

impl EvidenceEvaluator {
    /// Returns the shared initialized `VortexSession` with all built-in + Scandal stats rewrite rules.
    #[must_use]
    pub fn default_session() -> &'static VortexSession {
        &PRUNE_SESSION
    }

    /// Install float, prefix LIKE and integer membership proofs once per session.
    /// Vortex provides equality and inequality satisfaction, including null and NaN guards.
    pub fn register_rules(session: &VortexSession) {
        use vortex_session::SessionExt;
        let guard = session.get::<crate::session::ScanSession>();
        guard.ensure_prune_rules_once(|| {
            let stats = session.stats();
            stats.register_rewrite(Ieee754FloatFalsifyRule);
            stats.register_rewrite(LikePrefixSatisfyRule);
            membership::register(session);
            crate::morsel::Shared::register_kernels(session);
        });
    }

    /// Install proofs only when the caller configured statistics.
    pub fn ensure_rules_registered(session: &VortexSession) {
        use vortex_session::SessionExt;
        if session.get_opt::<StatsSession>().is_some() {
            Self::register_rules(session);
        }
    }

    /// Compiles an optional `falsify` proof for `predicate` using the default `PRUNE_SESSION`.
    #[must_use]
    pub fn compile_falsify(predicate: &BoundExpression) -> Option<BoundExpression> {
        predicate.falsify(&PRUNE_SESSION).ok().flatten()
    }

    /// Compiles an optional `falsify` proof for `predicate` using caller `session` (with Scan v3
    /// rules registered once idempotently alongside extension rules such as `vortex-spatial`),
    /// falling back to `PRUNE_SESSION` only when `session` lacks `StatsSession`.
    #[must_use]
    pub fn compile_falsify_with_session(
        predicate: &BoundExpression,
        session: &VortexSession,
    ) -> Option<BoundExpression> {
        use vortex_session::SessionExt;
        if session.get_opt::<StatsSession>().is_some() {
            Self::register_rules(session);
            predicate.falsify(session).ok().flatten()
        } else {
            predicate.falsify(&PRUNE_SESSION).ok().flatten()
        }
    }

    /// Compiles an optional `satisfy` proof for `predicate` using the default `PRUNE_SESSION`.
    #[must_use]
    pub fn compile_satisfy(predicate: &BoundExpression) -> Option<BoundExpression> {
        predicate.satisfy(&PRUNE_SESSION).ok().flatten()
    }

    /// Compiles an optional `satisfy` proof for `predicate` using caller `session` (with Scan v3
    /// rules registered once idempotently alongside extension rules), falling back to
    /// `PRUNE_SESSION` only when `session` lacks `StatsSession`.
    #[must_use]
    pub fn compile_satisfy_with_session(
        predicate: &BoundExpression,
        session: &VortexSession,
    ) -> Option<BoundExpression> {
        use vortex_session::SessionExt;
        if session.get_opt::<StatsSession>().is_some() {
            Self::register_rules(session);
            predicate.satisfy(session).ok().flatten()
        } else {
            predicate.satisfy(&PRUNE_SESSION).ok().flatten()
        }
    }

    /// Evaluates a pre-compiled `falsify` or `satisfy` `proof` vector-wise across all zones of
    /// `evidence` in a single pass (`true` at index `z` => zone `z` is proven), using any
    /// source-level file-wide proof cache when available.
    pub fn eval_compiled_proof<'a>(
        proof: &'a CompiledProof,
        evidence: &'a dyn ZoneSource,
        bounds: &'a ZoneBounds,
        io: &'a mut IoContext<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> BoxFuture<'a, VortexResult<Mask>> {
        Box::pin(async move {
            ProofBatch::new(evidence, bounds, false)
                .eval(proof, io, ctx)
                .await
        })
    }

    /// Synchronously evaluates a pre-compiled `falsify` or `satisfy` `proof` using an in-memory
    /// stat binder closure (`(input, agg, stat_dtype) -> VortexResult<Option<ArrayRef>>`).
    pub fn eval_compiled_proof_in_memory<F>(
        proof: &CompiledProof,
        bounds: &ZoneBounds,
        mut bind_stat: F,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Mask>
    where
        F: FnMut(&BoundExpression, &AggregateFnRef, &DType) -> VortexResult<Option<ArrayRef>>,
    {
        proof.evaluate_bound(
            bounds,
            |slot, _| bind_stat(&slot.input, &slot.agg, &slot.stat_dtype),
            ctx,
        )
    }

    /// Polls [`Self::eval_compiled_proof`] synchronously once (`0` I/O wait), returning `Some(res)`
    /// when `evidence` resolves immediately from in-memory / preloaded metadata or `None` if `Pending`.
    pub fn eval_compiled_proof_now(
        proof: &CompiledProof,
        evidence: &dyn ZoneSource,
        bounds: &ZoneBounds,
        io: &mut IoContext<'_>,
        ctx: &mut ExecutionCtx,
    ) -> Option<VortexResult<Mask>> {
        ProofBatch::new(evidence, bounds, false).eval_now(proof, io, ctx)
    }

    /// Evaluates a `falsify` or `satisfy` `proof` vector-wise across all zones of `evidence`
    /// in a single pass (`true` at index `z` => zone `z` is proven), using any source-level
    /// file-wide proof cache when available.
    pub fn eval_proof<'a>(
        proof: &'a BoundExpression,
        evidence: &'a dyn ZoneSource,
        bounds: &'a ZoneBounds,
        io: &'a mut IoContext<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> BoxFuture<'a, VortexResult<Mask>> {
        Box::pin(async move {
            let mut batch = ProofBatch::new(evidence, bounds, false);
            if let Some(mask) = batch.cached(proof, io, ctx).await? {
                return Ok(mask);
            }
            let compiled = CompiledProof::compile(proof.clone())?;
            batch.eval_uncached(&compiled, io, ctx).await
        })
    }

    /// Evaluates a `falsify` or `satisfy` `proof` directly against `evidence` without consulting
    /// [`ZoneSource::eval_proof_cached`] (used both as the default path and by sources
    /// populating a file-wide cache).
    pub fn eval_proof_uncached<'a>(
        proof: &'a BoundExpression,
        evidence: &'a dyn ZoneSource,
        bounds: &'a ZoneBounds,
        io: &'a mut IoContext<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> BoxFuture<'a, VortexResult<Mask>> {
        Box::pin(async move {
            if bounds.is_empty() {
                return Ok(Mask::new_false(0));
            }
            let compiled = CompiledProof::compile(proof.clone())?;
            ProofBatch::new(evidence, bounds, false)
                .eval_uncached(&compiled, io, ctx)
                .await
        })
    }

    /// Polls [`Self::eval_proof`] synchronously once (`0` I/O wait), returning `Some(res)` when
    /// `evidence` resolves immediately from in-memory / preloaded metadata or `None` if `Pending`.
    pub fn eval_proof_now(
        proof: &BoundExpression,
        evidence: &dyn ZoneSource,
        bounds: &ZoneBounds,
        io: &mut IoContext<'_>,
        ctx: &mut ExecutionCtx,
    ) -> Option<VortexResult<Mask>> {
        let waker = Waker::noop();
        let mut task_cx = Context::from_waker(waker);
        let mut immediate = io.immediate_proof();
        let mut fut = Self::eval_proof(proof, evidence, bounds, &mut immediate, ctx);
        match fut.as_mut().poll(&mut task_cx) {
            Poll::Ready(res) => Some(res),
            Poll::Pending => None,
        }
    }

    /// Creates a pre-initialized [`ExecutionCtx`] backed by Scandal's pruning `VortexSession`.
    #[must_use]
    pub fn pruning_execution_ctx() -> ExecutionCtx {
        ExecutionCtx::new(PRUNE_SESSION.clone())
    }

    fn build_row_counts(bounds: &ZoneBounds) -> ArrayRef {
        let nzones = bounds.len();
        PrimitiveArray::from_iter((0..nzones).map(|z| {
            bounds
                .zone_row_range(z)
                .map_or(0_u64, |r| r.end.saturating_sub(r.start))
        }))
        .into_array()
    }
}
