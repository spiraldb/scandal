//! Vectorized `EvidenceSource` proof compiler and evaluator built on `vortex_expr::stats`.

mod facts;

pub use facts::ZoneFacts;

use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll, Waker};

use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::all_nan::AllNan;
use vortex_array::aggregate_fn::fns::all_non_nan::AllNonNan;
use vortex_array::aggregate_fn::fns::all_non_null::AllNonNull;
use vortex_array::aggregate_fn::fns::all_null::AllNull;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnVTableExt, EmptyOptions};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, PrimitiveArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldName, FieldNames, Nullability, PType, StructFields};
use vortex_array::expr::{BoundExpression, ExactBoundExpr};
use vortex_array::scalar::{Scalar, StringLike};
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::{CompareOperator, FloatOrder};
use vortex_array::scalar_fn::{ScalarFnId, ScalarFnVTable};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;
use vortex_expr::bound::{
    and as bound_and, and_collect as bound_and_collect, compare_with_mode as bound_cmp_mode,
    eq as bound_eq, gt_eq as bound_gt_eq, lit as bound_lit, lt as bound_lt,
    or_collect as bound_or_collect,
};
use vortex_expr::lambda::row_count::{contains_row_count, substitute_row_count};
use vortex_expr::stats::StatsSession;
use vortex_expr::stats::bind::{StatBinder, bind_stats};
use vortex_expr::stats::rewrite::helpers::{
    NanCountProof, max as stat_max, min as stat_min, null_count as stat_null_count,
    with_non_nan_guards,
};
use vortex_expr::stats::rewrite::{BoundExpressionPruneExt, StatsRewriteRule};
use vortex_expr::stats::session::StatsSessionExt;
use vortex_expr::stats::stat_fn::StatFn;
use vortex_expr::traversal::{TraversalOrder, pre_order_visit_down};
use vortex_functions::like::Like;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::plan::{EvidenceSource, IoCx, ZoneBounds};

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

/// Satisfy rule for `CompareOperator::Eq` and `CompareOperator::NotEq`
/// (upstream `compare_satisfy` handles `<`, `<=`, `>`, `>=` only).
#[derive(Debug)]
struct CompareEqNotEqSatisfyRule;

impl StatsRewriteRule for CompareEqNotEqSatisfyRule {
    fn scalar_fn_id(&self) -> ScalarFnId {
        Compare.id()
    }

    fn satisfy(
        &self,
        expr: &BoundExpression,
        session: &VortexSession,
    ) -> VortexResult<Option<BoundExpression>> {
        let options = expr.as_::<Compare>();
        let lhs = expr.child(0);
        let rhs = expr.child(1);
        let cmp = |op, a, b| bound_cmp_mode(op, options.compare_mode(), a, b);

        let value_predicate = match options.operator() {
            CompareOperator::Eq => {
                let Some((min_l, max_l)) = stat_min(lhs, session).zip(stat_max(lhs, session))
                else {
                    return Ok(None);
                };
                let Some((min_r, max_r)) = stat_min(rhs, session).zip(stat_max(rhs, session))
                else {
                    return Ok(None);
                };
                let mut checks = Vec::with_capacity(3);
                if !lhs.is::<Literal>() {
                    checks.push(cmp(CompareOperator::Eq, min_l.clone(), max_l));
                }
                if !rhs.is::<Literal>() {
                    checks.push(cmp(CompareOperator::Eq, min_r.clone(), max_r));
                }
                checks.push(cmp(CompareOperator::Eq, min_l, min_r));
                bound_and_collect(checks)
            }
            CompareOperator::NotEq => {
                let left = stat_max(lhs, session)
                    .zip(stat_min(rhs, session))
                    .map(|(max_l, min_r)| cmp(CompareOperator::Lt, max_l, min_r));
                let right = stat_min(lhs, session)
                    .zip(stat_max(rhs, session))
                    .map(|(min_l, max_r)| cmp(CompareOperator::Gt, min_l, max_r));
                bound_or_collect(left.into_iter().chain(right))
            }
            CompareOperator::Lt
            | CompareOperator::Lte
            | CompareOperator::Gt
            | CompareOperator::Gte => None,
        };
        let Some(value_predicate) = value_predicate else {
            return Ok(None);
        };

        let mut null_checks = Vec::new();
        for op in [lhs, rhs] {
            if !op.is::<Literal>() {
                let Some(nc) = stat_null_count(op, session) else {
                    return Ok(None);
                };
                null_checks.push(bound_eq(nc, bound_lit(0_u64)));
            }
        }
        let guarded = bound_and_collect(null_checks.into_iter().chain([value_predicate]))
            .unwrap_or_else(|| bound_lit(false));
        with_non_nan_guards::<NanCountProof>([lhs, rhs], guarded, session)
    }
}

/// Sound IEEE-754 float falsification without requiring `NanCount` (`R6` Parquet & ORC):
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

    /// Registers Scandal's additional `StatsRewriteRule`s (`Eq`/`NotEq` satisfy, IEEE-754 float
    /// falsify without `NanCount`, and `LIKE` prefix satisfy) onto `session`.
    pub fn register_rules(session: &VortexSession) {
        let stats = session.stats();
        stats.register_rewrite(CompareEqNotEqSatisfyRule);
        stats.register_rewrite(Ieee754FloatFalsifyRule);
        stats.register_rewrite(LikePrefixSatisfyRule);
    }

    /// Ensures Scan v3's additional `StatsRewriteRule`s (`CompareEqNotEqSatisfyRule`,
    /// `Ieee754FloatFalsifyRule`, `LikePrefixSatisfyRule`) are registered once idempotently on
    /// `session` so both extension rules (e.g. `vortex-spatial`) and Scan v3 rules participate in
    /// the same `falsify`/`satisfy` rewrite pass without re-invalidating `rewrite_cache`.
    pub fn ensure_rules_registered(session: &VortexSession) {
        use vortex_session::SessionExt;
        if session.get_opt::<StatsSession>().is_some() {
            let guard = session.get::<crate::session::ScanV3Session>();
            guard.ensure_prune_rules_once(|| Self::register_rules(session));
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
            Self::ensure_rules_registered(session);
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
            Self::ensure_rules_registered(session);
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
        evidence: &'a dyn EvidenceSource,
        bounds: &'a ZoneBounds,
        io: &'a mut IoCx<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> BoxFuture<'a, VortexResult<Mask>> {
        Box::pin(async move {
            let nzones = bounds.len();
            if nzones == 0 {
                return Ok(Mask::new_false(0));
            }
            if let Some(cached) = evidence.try_cached_proof(&proof.raw_proof, bounds) {
                return Ok(cached);
            }
            if let Some(fut) = evidence.eval_proof_cached(&proof.raw_proof, bounds, io, ctx)
                && let Some(mask) = fut.await?
            {
                return Ok(mask);
            }
            Self::eval_compiled_proof_uncached(proof, evidence, bounds, io, ctx).await
        })
    }

    /// Evaluates a pre-compiled `falsify` or `satisfy` `proof` directly against `evidence`
    /// without consulting [`EvidenceSource::eval_proof_cached`].
    pub fn eval_compiled_proof_uncached<'a>(
        proof: &'a CompiledProof,
        evidence: &'a dyn EvidenceSource,
        bounds: &'a ZoneBounds,
        io: &'a mut IoCx<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> BoxFuture<'a, VortexResult<Mask>> {
        Box::pin(async move {
            let nzones = bounds.len();
            if nzones == 0 {
                return Ok(Mask::new_false(0));
            }

            let k = proof.stat_slots.len();
            let mut field_arrays: Vec<ArrayRef> = Vec::with_capacity(k);
            let mut row_counts_cache: Option<ArrayRef> = None;

            if k > 0 {
                let stat_reqs: Vec<crate::plan::ZoneStatRequest<'_>> = proof
                    .stat_slots
                    .iter()
                    .map(|slot| crate::plan::ZoneStatRequest {
                        input: &slot.input,
                        agg: &slot.agg,
                        stat_dtype: &slot.stat_dtype,
                    })
                    .collect();
                let mut batched = evidence.bind_zone_stats(&stat_reqs, io).await?;
                if batched.len() < k {
                    batched.resize(k, None);
                }

                for (slot, mut col_opt) in proof.stat_slots.iter().zip(batched) {
                    if col_opt.is_none() {
                        col_opt = Self::synthesize_derived_bool_stat(
                            evidence,
                            bounds,
                            nzones,
                            &slot.input,
                            &slot.agg,
                            &mut row_counts_cache,
                            io,
                            ctx,
                        )
                        .await?;
                    }
                    let col_arr = match col_opt {
                        Some(mut arr) if arr.len() == nzones => {
                            if arr.dtype() != &slot.nullable_stat_dtype {
                                match arr.cast(slot.nullable_stat_dtype.clone()) {
                                    Ok(casted) => arr = casted,
                                    Err(_) => {
                                        arr = ConstantArray::new(
                                            Scalar::null(slot.nullable_stat_dtype.clone()),
                                            nzones,
                                        )
                                        .into_array();
                                    }
                                }
                            }
                            arr
                        }
                        _ => ConstantArray::new(
                            Scalar::null(slot.nullable_stat_dtype.clone()),
                            nzones,
                        )
                        .into_array(),
                    };
                    field_arrays.push(col_arr);
                }
            }

            let DType::Struct(sf, _) = &proof.stats_scope else {
                unreachable!("CompiledProof::stats_scope is always DType::Struct");
            };
            let stats_struct = StructArray::try_new(
                sf.names().clone(),
                field_arrays,
                nzones,
                Validity::NonNullable,
            )?
            .into_array();
            let mut applied = stats_struct.apply_bound(&proof.lowered_expr)?;

            if contains_row_count(&applied) {
                let row_counts = row_counts_cache.unwrap_or_else(|| Self::build_row_counts(bounds));
                applied = substitute_row_count(applied, &row_counts)?;
            }

            if !matches!(applied.dtype(), DType::Bool(_)) {
                return Ok(Mask::new_false(nzones));
            }
            applied
                .execute::<BoolArray>(ctx)?
                .to_mask_fill_null_false(ctx)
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
        let nzones = bounds.len();
        if nzones == 0 {
            return Ok(Mask::new_false(0));
        }

        let mut field_arrays: Vec<ArrayRef> = Vec::with_capacity(proof.stat_slots.len());
        for slot in proof.stat_slots.iter() {
            let col_arr = match bind_stat(&slot.input, &slot.agg, &slot.stat_dtype)? {
                Some(mut arr) if arr.len() == nzones => {
                    if arr.dtype() != &slot.nullable_stat_dtype {
                        match arr.cast(slot.nullable_stat_dtype.clone()) {
                            Ok(casted) => arr = casted,
                            Err(_) => {
                                arr = ConstantArray::new(
                                    Scalar::null(slot.nullable_stat_dtype.clone()),
                                    nzones,
                                )
                                .into_array();
                            }
                        }
                    }
                    arr
                }
                _ => ConstantArray::new(Scalar::null(slot.nullable_stat_dtype.clone()), nzones)
                    .into_array(),
            };
            field_arrays.push(col_arr);
        }

        let DType::Struct(sf, _) = &proof.stats_scope else {
            unreachable!("CompiledProof::stats_scope is always DType::Struct");
        };
        let stats_struct = StructArray::try_new(
            sf.names().clone(),
            field_arrays,
            nzones,
            Validity::NonNullable,
        )?
        .into_array();
        let mut applied = stats_struct.apply_bound(&proof.lowered_expr)?;

        if contains_row_count(&applied) {
            let row_counts = Self::build_row_counts(bounds);
            applied = substitute_row_count(applied, &row_counts)?;
        }

        if !matches!(applied.dtype(), DType::Bool(_)) {
            return Ok(Mask::new_false(nzones));
        }
        applied
            .execute::<BoolArray>(ctx)?
            .to_mask_fill_null_false(ctx)
    }

    /// Polls [`Self::eval_compiled_proof`] synchronously once (`0` I/O wait), returning `Some(res)`
    /// when `evidence` resolves immediately from in-memory / preloaded metadata or `None` if `Pending`.
    pub fn eval_compiled_proof_now(
        proof: &CompiledProof,
        evidence: &dyn EvidenceSource,
        bounds: &ZoneBounds,
        io: &mut IoCx<'_>,
        ctx: &mut ExecutionCtx,
    ) -> Option<VortexResult<Mask>> {
        if let Some(cached) = evidence.try_cached_proof(&proof.raw_proof, bounds) {
            return Some(Ok(cached));
        }
        let waker = Waker::noop();
        let mut task_cx = Context::from_waker(waker);
        let mut fut = Self::eval_compiled_proof(proof, evidence, bounds, io, ctx);
        match fut.as_mut().poll(&mut task_cx) {
            Poll::Ready(res) => Some(res),
            Poll::Pending => None,
        }
    }

    /// Evaluates a `falsify` or `satisfy` `proof` vector-wise across all zones of `evidence`
    /// in a single pass (`true` at index `z` => zone `z` is proven), using any source-level
    /// file-wide proof cache when available.
    pub fn eval_proof<'a>(
        proof: &'a BoundExpression,
        evidence: &'a dyn EvidenceSource,
        bounds: &'a ZoneBounds,
        io: &'a mut IoCx<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> BoxFuture<'a, VortexResult<Mask>> {
        Box::pin(async move {
            let nzones = bounds.len();
            if nzones == 0 {
                return Ok(Mask::new_false(0));
            }
            if let Some(cached) = evidence.try_cached_proof(proof, bounds) {
                return Ok(cached);
            }
            if let Some(fut) = evidence.eval_proof_cached(proof, bounds, io, ctx)
                && let Some(mask) = fut.await?
            {
                return Ok(mask);
            }
            Self::eval_proof_uncached(proof, evidence, bounds, io, ctx).await
        })
    }

    /// Evaluates a `falsify` or `satisfy` `proof` directly against `evidence` without consulting
    /// [`EvidenceSource::eval_proof_cached`] (used both as the default path and by sources
    /// populating a file-wide cache).
    pub fn eval_proof_uncached<'a>(
        proof: &'a BoundExpression,
        evidence: &'a dyn EvidenceSource,
        bounds: &'a ZoneBounds,
        io: &'a mut IoCx<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> BoxFuture<'a, VortexResult<Mask>> {
        Box::pin(async move {
            let nzones = bounds.len();
            if nzones == 0 {
                return Ok(Mask::new_false(0));
            }

            let mut requests: Vec<(ExactBoundExpr, AggregateFnRef, DType)> = Vec::new();
            let _ = pre_order_visit_down(proof, |node: &BoundExpression| {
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

            let mut field_names: Vec<FieldName> = Vec::with_capacity(requests.len());
            let mut field_arrays: Vec<ArrayRef> = Vec::with_capacity(requests.len());
            #[allow(clippy::mutable_key_type)]
            let mut bound_map: FxHashMap<(ExactBoundExpr, AggregateFnRef), FieldName> =
                FxHashMap::default();
            let mut row_counts_cache: Option<ArrayRef> = None;

            let stat_reqs: Vec<crate::plan::ZoneStatRequest<'_>> = requests
                .iter()
                .map(|(key, agg, stat_dt)| crate::plan::ZoneStatRequest {
                    input: &key.0,
                    agg,
                    stat_dtype: stat_dt,
                })
                .collect();
            let mut batched = if stat_reqs.is_empty() {
                Vec::new()
            } else {
                evidence.bind_zone_stats(&stat_reqs, io).await?
            };
            if batched.len() < requests.len() {
                batched.resize(requests.len(), None);
            }

            for (idx, ((key, agg, stat_dt), mut col_opt)) in
                requests.into_iter().zip(batched).enumerate()
            {
                if col_opt.is_none() {
                    col_opt = Self::synthesize_derived_bool_stat(
                        evidence,
                        bounds,
                        nzones,
                        &key.0,
                        &agg,
                        &mut row_counts_cache,
                        io,
                        ctx,
                    )
                    .await?;
                }
                let Some(mut col_arr) = col_opt else {
                    continue;
                };
                if col_arr.len() != nzones {
                    continue;
                }
                let target_dt = stat_dt.as_nullable();
                if col_arr.dtype() != &target_dt {
                    let Ok(casted) = col_arr.cast(target_dt) else {
                        continue;
                    };
                    col_arr = casted;
                }
                let fname = FieldName::from(format!("__s_{idx}"));
                field_names.push(fname.clone());
                field_arrays.push(col_arr);
                bound_map.insert((key, agg), fname);
            }

            let stats_struct = StructArray::try_new(
                FieldNames::from(field_names),
                field_arrays,
                nzones,
                Validity::NonNullable,
            )?
            .into_array();
            let stats_scope = stats_struct.dtype().clone();
            let binder = TableStatBinder {
                stats_scope: &stats_scope,
                map: &bound_map,
            };
            let lowered = bind_stats(proof.clone(), &binder)?;
            let mut applied = stats_struct.apply_bound(&lowered)?;

            if contains_row_count(&applied) {
                let row_counts = row_counts_cache.unwrap_or_else(|| Self::build_row_counts(bounds));
                applied = substitute_row_count(applied, &row_counts)?;
            }

            // Ensure output is boolean before converting `null -> false`.
            if !matches!(applied.dtype(), DType::Bool(_)) {
                return Ok(Mask::new_false(nzones));
            }
            applied
                .execute::<BoolArray>(ctx)?
                .to_mask_fill_null_false(ctx)
        })
    }

    /// Synchronously evaluates a `falsify` or `satisfy` `proof` using an in-memory stat binder
    /// closure (`(input, agg, stat_dtype) -> VortexResult<Option<ArrayRef>>`), requiring no
    /// `IoScheduler` or `IoCx`.
    pub fn eval_proof_in_memory<F>(
        proof: &BoundExpression,
        bounds: &ZoneBounds,
        mut bind_stat: F,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Mask>
    where
        F: FnMut(&BoundExpression, &AggregateFnRef, &DType) -> VortexResult<Option<ArrayRef>>,
    {
        let nzones = bounds.len();
        if nzones == 0 {
            return Ok(Mask::new_false(0));
        }

        let mut requests: Vec<(ExactBoundExpr, AggregateFnRef, DType)> = Vec::new();
        let _ = pre_order_visit_down(proof, |node: &BoundExpression| {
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

        let mut field_names: Vec<FieldName> = Vec::with_capacity(requests.len());
        let mut field_arrays: Vec<ArrayRef> = Vec::with_capacity(requests.len());
        #[allow(clippy::mutable_key_type)]
        let mut bound_map: FxHashMap<(ExactBoundExpr, AggregateFnRef), FieldName> =
            FxHashMap::default();

        for (idx, (key, agg, stat_dt)) in requests.into_iter().enumerate() {
            let Some(mut col_arr) = bind_stat(&key.0, &agg, &stat_dt)? else {
                continue;
            };
            if col_arr.len() != nzones {
                continue;
            }
            let target_dt = stat_dt.as_nullable();
            if col_arr.dtype() != &target_dt {
                let Ok(casted) = col_arr.cast(target_dt) else {
                    continue;
                };
                col_arr = casted;
            }
            let fname = FieldName::from(format!("__s_{idx}"));
            field_names.push(fname.clone());
            field_arrays.push(col_arr);
            bound_map.insert((key, agg), fname);
        }

        let stats_struct = StructArray::try_new(
            FieldNames::from(field_names),
            field_arrays,
            nzones,
            Validity::NonNullable,
        )?
        .into_array();
        let stats_scope = stats_struct.dtype().clone();
        let binder = TableStatBinder {
            stats_scope: &stats_scope,
            map: &bound_map,
        };
        let lowered = bind_stats(proof.clone(), &binder)?;
        let mut applied = stats_struct.apply_bound(&lowered)?;

        if contains_row_count(&applied) {
            let row_counts = Self::build_row_counts(bounds);
            applied = substitute_row_count(applied, &row_counts)?;
        }

        if !matches!(applied.dtype(), DType::Bool(_)) {
            return Ok(Mask::new_false(nzones));
        }
        applied
            .execute::<BoolArray>(ctx)?
            .to_mask_fill_null_false(ctx)
    }

    /// Polls [`Self::eval_proof`] synchronously once (`0` I/O wait), returning `Some(res)` when
    /// `evidence` resolves immediately from in-memory / preloaded metadata or `None` if `Pending`.
    pub fn eval_proof_now(
        proof: &BoundExpression,
        evidence: &dyn EvidenceSource,
        bounds: &ZoneBounds,
        io: &mut IoCx<'_>,
        ctx: &mut ExecutionCtx,
    ) -> Option<VortexResult<Mask>> {
        if let Some(cached) = evidence.try_cached_proof(proof, bounds) {
            return Some(Ok(cached));
        }
        let waker = Waker::noop();
        let mut task_cx = Context::from_waker(waker);
        let mut fut = Self::eval_proof(proof, evidence, bounds, io, ctx);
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
                .range(z)
                .map_or(0_u64, |r| r.end.saturating_sub(r.start))
        }))
        .into_array()
    }

    #[expect(clippy::too_many_arguments)]
    async fn synthesize_derived_bool_stat(
        evidence: &dyn EvidenceSource,
        bounds: &ZoneBounds,
        nzones: usize,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        row_counts_cache: &mut Option<ArrayRef>,
        io: &mut IoCx<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        static NULL_COUNT_FN: std::sync::LazyLock<AggregateFnRef> =
            std::sync::LazyLock::new(|| NullCount.bind(EmptyOptions));
        static NAN_COUNT_FN: std::sync::LazyLock<AggregateFnRef> =
            std::sync::LazyLock::new(|| NanCount.bind(EmptyOptions));

        let u64_dt = DType::Primitive(PType::U64, Nullability::Nullable);
        if agg.is::<AllNonNull>() {
            let Some(nc_arr) = evidence
                .bind_zone_stat(input, &NULL_COUNT_FN, &u64_dt, io)
                .await?
            else {
                return Ok(None);
            };
            if nc_arr.len() != nzones {
                return Ok(None);
            }
            let eq_zero = bound_eq(
                BoundExpression::new_root(nc_arr.dtype().clone()),
                bound_lit(0_u64),
            );
            return nc_arr
                .apply_bound(&eq_zero)?
                .execute::<BoolArray>(ctx)
                .map(|b| Some(b.into_array()));
        }
        if agg.is::<AllNull>() {
            let Some(nc_arr) = evidence
                .bind_zone_stat(input, &NULL_COUNT_FN, &u64_dt, io)
                .await?
            else {
                return Ok(None);
            };
            if nc_arr.len() != nzones {
                return Ok(None);
            }
            let rc = row_counts_cache
                .get_or_insert_with(|| Self::build_row_counts(bounds))
                .clone();
            let non_empty = rc.compare(
                ConstantArray::new(0_u64, nzones).into_array(),
                CompareOperator::Gt,
                vortex_array::scalar_fn::builtin::operators::CompareMode::TOTAL_ORDER,
            )?;
            let eq_rc = nc_arr.compare(
                rc,
                CompareOperator::Eq,
                vortex_array::scalar_fn::builtin::operators::CompareMode::TOTAL_ORDER,
            )?;
            return non_empty
                .boolean(
                    eq_rc,
                    vortex_array::scalar_fn::builtin::operators::BooleanOperator::And,
                )
                .map(Some);
        }
        if agg.is::<AllNonNan>() {
            if !input.dtype().is_float() {
                return Ok(Some(ConstantArray::new(true, nzones).into_array()));
            }
            let Some(nan_arr) = evidence
                .bind_zone_stat(input, &NAN_COUNT_FN, &u64_dt, io)
                .await?
            else {
                return Ok(None);
            };
            if nan_arr.len() != nzones {
                return Ok(None);
            }
            let eq_zero = bound_eq(
                BoundExpression::new_root(nan_arr.dtype().clone()),
                bound_lit(0_u64),
            );
            return nan_arr
                .apply_bound(&eq_zero)?
                .execute::<BoolArray>(ctx)
                .map(|b| Some(b.into_array()));
        }
        if agg.is::<AllNan>() {
            if !input.dtype().is_float() {
                return Ok(Some(ConstantArray::new(false, nzones).into_array()));
            }
            let Some(nan_arr) = evidence
                .bind_zone_stat(input, &NAN_COUNT_FN, &u64_dt, io)
                .await?
            else {
                return Ok(None);
            };
            if nan_arr.len() != nzones {
                return Ok(None);
            }
            let rc = row_counts_cache
                .get_or_insert_with(|| Self::build_row_counts(bounds))
                .clone();
            let non_empty = rc.compare(
                ConstantArray::new(0_u64, nzones).into_array(),
                CompareOperator::Gt,
                vortex_array::scalar_fn::builtin::operators::CompareMode::TOTAL_ORDER,
            )?;
            let eq_rc = nan_arr.compare(
                rc,
                CompareOperator::Eq,
                vortex_array::scalar_fn::builtin::operators::CompareMode::TOTAL_ORDER,
            )?;
            return non_empty
                .boolean(
                    eq_rc,
                    vortex_array::scalar_fn::builtin::operators::BooleanOperator::And,
                )
                .map(Some);
        }
        Ok(None)
    }
}
