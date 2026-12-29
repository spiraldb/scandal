mod membership;
pub use membership::IntegerMembership;
use std::sync::LazyLock;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::StringLike;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::{CompareOperator, FloatOrder};
use vortex_array::scalar_fn::{ScalarFnId, ScalarFnVTable};
use vortex_error::VortexResult;
use vortex_expr::bound::{
    and as bound_and, compare_with_mode as bound_cmp_mode, eq as bound_eq, gt_eq as bound_gt_eq,
    lit as bound_lit, lt as bound_lt, or_collect as bound_or_collect,
};
use vortex_expr::stats::rewrite::helpers::{
    max as stat_max, min as stat_min, null_count as stat_null_count,
};
use vortex_expr::stats::rewrite::{BoundExpressionPruneExt, StatsRewriteRule};
use vortex_expr::stats::session::StatsSessionExt;
use vortex_functions::like::Like;
use vortex_session::VortexSession;

use crate::expr::next_utf8_prefix;

pub(crate) static PRUNE_SESSION: LazyLock<VortexSession> =
    LazyLock::new(crate::session::new_scan_session);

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
                match next_utf8_prefix(&prefix) {
                    Some(succ) => stat_max(source, session).map(|s_max| {
                        bound_and(
                            non_null,
                            bound_and(lo_ok, bound_lt(s_max, bound_lit(succ.as_str()))),
                        )
                    }),
                    None => Some(bound_and(non_null, lo_ok)),
                }
            }
            Some(PureLikePattern::LeadingPrefixOnly(_)) | None => None,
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
            stats.register_rewrite(super::stats_expr::Utf8PrefixInStatsRule);
            membership::register(session);
        });
    }

    /// Compiles an optional `falsify` proof for `predicate` using the default `PRUNE_SESSION`.
    #[must_use]
    pub fn compile_falsify(predicate: &BoundExpression) -> Option<BoundExpression> {
        predicate.falsify(&PRUNE_SESSION).ok().flatten()
    }
    /// Compiles an optional `satisfy` proof for `predicate` using the default `PRUNE_SESSION`.
    #[must_use]
    pub fn compile_satisfy(predicate: &BoundExpression) -> Option<BoundExpression> {
        predicate.satisfy(&PRUNE_SESSION).ok().flatten()
    }
}
