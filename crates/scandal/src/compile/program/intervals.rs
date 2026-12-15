//! Conjunct splitting, Kleene 3VL `OR`-of-`AND` common-factor extraction, and interval fusion.

use std::cmp::Ordering;

use vortex_array::dtype::{DType, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::cast::{Cast, cast_is_infallible_for_values};
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::{
    BooleanOperator, CompareMode as ScalarCompareMode, CompareOperator, FloatOrder,
};
use vortex_expr::ScalarFnExprExt;
use vortex_expr::bound::{and as bound_and, compare_with_mode as bound_cmp_mode, or as bound_or};
use vortex_functions::between::{Between, BetweenOptions, StrictComparison};

use crate::compile::dict_pushdown::DictPushdownCompiler;
use crate::compile::evidence::EvidenceEvaluator;
use crate::compile::stats_expr::ZoneStats;

use super::ScanProgram;

#[derive(Clone, Debug, PartialEq, Eq)]
struct IntervalGroupKey {
    target: BoundExpression,
    mode: ScalarCompareMode,
    lit_nullability: Nullability,
}

#[derive(Clone, Debug)]
struct IntervalEndpoint {
    scalar: Scalar,
    lit_expr: BoundExpression,
    inclusive: bool,
}

#[derive(Clone, Debug)]
struct ParsedInterval {
    lo: IntervalEndpoint,
    hi: IntervalEndpoint,
    orig_expr: BoundExpression,
    first_pos: usize,
    merged_count: usize,
}

impl ScanProgram {
    /// Keep required terms first. A fused interval must never make a required
    /// bound optional or force evaluation of a host-rechecked bound.
    pub(super) fn split_conjuncts(
        required: Option<&BoundExpression>,
        advisory: Option<&BoundExpression>,
    ) -> (Vec<BoundExpression>, usize) {
        let required = required.map(Self::distinct_terms).unwrap_or_default();
        let mut advisory = advisory.map(Self::distinct_terms).unwrap_or_default();
        advisory.retain(|term| !required.contains(term));
        let mut terms = Self::fuse_conjunctive_intervals(required);
        let required_count = terms.len();
        for term in Self::fuse_conjunctive_intervals(advisory) {
            if !terms.contains(&term) {
                terms.push(term);
            }
        }
        (terms, required_count)
    }

    fn distinct_terms(expr: &BoundExpression) -> Vec<BoundExpression> {
        let mut raw = Vec::new();
        Self::collect_conjuncts(expr, &mut raw);
        let mut out = Vec::with_capacity(raw.len());
        for c in raw {
            Self::extract_or_common_conjuncts(&c, &mut out);
        }
        let mut deduped = Vec::with_capacity(out.len());
        for c in out {
            if !deduped.contains(&c) {
                deduped.push(c);
            }
        }
        deduped
    }

    /// Fuses top-level conjunctive range bounds on the same deterministic column target
    /// (e.g. `l_shipdate >= lo AND l_shipdate < hi`, `l_discount >= 0.05 AND l_discount <= 0.07`)
    /// sharing `(target, ScalarCompareMode, lit_nullability)` into a single per-column conjunct.
    fn fuse_conjunctive_intervals(conjuncts: Vec<BoundExpression>) -> Vec<BoundExpression> {
        if conjuncts.len() < 2 {
            return conjuncts;
        }

        struct ConjGroup {
            key: IntervalGroupKey,
            first_pos: usize,
            count: usize,
            only_orig: Option<BoundExpression>,
            lo: Option<IntervalEndpoint>,
            hi: Option<IntervalEndpoint>,
        }

        let mut unparsed: Vec<(usize, BoundExpression)> = Vec::new();
        let mut groups: Vec<ConjGroup> = Vec::new();

        for (pos, conj) in conjuncts.into_iter().enumerate() {
            let Some((key, cand_lo, cand_hi)) = Self::parse_conjunctive_bound(&conj) else {
                unparsed.push((pos, conj));
                continue;
            };
            if let Some(g) = groups.iter_mut().find(|g| g.key == key) {
                let mode = g.key.mode;
                if let Some(lo_ep) = cand_lo {
                    g.lo = Some(match g.lo.take() {
                        Some(cur)
                            if Self::cmp_lower(&lo_ep, &cur, mode) != Some(Ordering::Greater) =>
                        {
                            cur
                        }
                        _ => lo_ep,
                    });
                }
                if let Some(hi_ep) = cand_hi {
                    g.hi = Some(match g.hi.take() {
                        Some(cur)
                            if Self::cmp_upper(&hi_ep, &cur, mode) != Some(Ordering::Less) =>
                        {
                            cur
                        }
                        _ => hi_ep,
                    });
                }
                g.count += 1;
                g.only_orig = None;
            } else {
                groups.push(ConjGroup {
                    key,
                    first_pos: pos,
                    count: 1,
                    only_orig: Some(conj),
                    lo: cand_lo,
                    hi: cand_hi,
                });
            }
        }

        let mut positioned: Vec<(usize, BoundExpression)> = unparsed;
        for g in groups {
            if g.count == 1
                && let Some(orig) = g.only_orig
            {
                positioned.push((g.first_pos, orig));
                continue;
            }
            let rebuilt = match (g.lo, g.hi) {
                (Some(lo), Some(hi)) => {
                    if Self::cmp_scalar_in_mode(&lo.scalar, &hi.scalar, g.key.mode)
                        == Some(Ordering::Equal)
                        && lo.inclusive
                        && hi.inclusive
                    {
                        bound_cmp_mode(CompareOperator::Eq, g.key.mode, g.key.target, lo.lit_expr)
                    } else {
                        let non_float_total = !g.key.target.dtype().is_float()
                            && !matches!(
                                g.key.target.dtype(),
                                DType::Extension(ext) if ext.storage_dtype().is_float()
                            )
                            && g.key.mode
                                == ScalarCompareMode::TOTAL_ORDER.for_dtype(g.key.target.dtype())
                            && g.key.lit_nullability == Nullability::NonNullable
                            && Self::is_non_empty_interval(&lo, &hi, g.key.mode);
                        let bw_opt = if non_float_total {
                            Between
                                .try_new_bound_expr(
                                    BetweenOptions {
                                        lower_strict: if lo.inclusive {
                                            StrictComparison::NonStrict
                                        } else {
                                            StrictComparison::Strict
                                        },
                                        upper_strict: if hi.inclusive {
                                            StrictComparison::NonStrict
                                        } else {
                                            StrictComparison::Strict
                                        },
                                    },
                                    [
                                        g.key.target.clone(),
                                        lo.lit_expr.clone(),
                                        hi.lit_expr.clone(),
                                    ],
                                )
                                .ok()
                        } else {
                            None
                        };
                        if let Some(bw) = bw_opt
                            && EvidenceEvaluator::compile_falsify(&bw).is_some()
                            && EvidenceEvaluator::compile_satisfy(&bw).is_some()
                        {
                            bw
                        } else {
                            let lo_op = if lo.inclusive {
                                CompareOperator::Gte
                            } else {
                                CompareOperator::Gt
                            };
                            let hi_op = if hi.inclusive {
                                CompareOperator::Lte
                            } else {
                                CompareOperator::Lt
                            };
                            let lo_cmp = bound_cmp_mode(
                                lo_op,
                                g.key.mode,
                                g.key.target.clone(),
                                lo.lit_expr,
                            );
                            let hi_cmp =
                                bound_cmp_mode(hi_op, g.key.mode, g.key.target, hi.lit_expr);
                            bound_and(lo_cmp, hi_cmp)
                        }
                    }
                }
                (Some(lo), None) => {
                    let lo_op = if lo.inclusive {
                        CompareOperator::Gte
                    } else {
                        CompareOperator::Gt
                    };
                    bound_cmp_mode(lo_op, g.key.mode, g.key.target, lo.lit_expr)
                }
                (None, Some(hi)) => {
                    let hi_op = if hi.inclusive {
                        CompareOperator::Lte
                    } else {
                        CompareOperator::Lt
                    };
                    bound_cmp_mode(hi_op, g.key.mode, g.key.target, hi.lit_expr)
                }
                (None, None) => continue,
            };
            positioned.push((g.first_pos, rebuilt));
        }

        positioned.sort_by_key(|(pos, _)| *pos);
        positioned.into_iter().map(|(_, e)| e).collect()
    }

    fn parse_conjunctive_bound(
        conj: &BoundExpression,
    ) -> Option<(
        IntervalGroupKey,
        Option<IntervalEndpoint>,
        Option<IntervalEndpoint>,
    )> {
        if let Some(bw_opts) = conj.as_opt::<Between>()
            && conj.children().len() == 3
        {
            let target = conj.child(0);
            if !Self::is_pure_interval_target(target) {
                return None;
            }
            let lo_lit = conj.child(1);
            let hi_lit = conj.child(2);
            let lo_sc = lo_lit.as_opt::<Literal>()?;
            let hi_sc = hi_lit.as_opt::<Literal>()?;
            if lo_sc.is_null()
                || hi_sc.is_null()
                || ZoneStats::is_nan_scalar(lo_sc)
                || ZoneStats::is_nan_scalar(hi_sc)
                || !lo_sc.dtype().eq_ignore_nullability(target.dtype())
                || !hi_sc.dtype().eq_ignore_nullability(target.dtype())
                || lo_lit.dtype().nullability() != hi_lit.dtype().nullability()
            {
                return None;
            }
            let mode = ScalarCompareMode::TOTAL_ORDER.for_dtype(target.dtype());
            let lo = IntervalEndpoint {
                scalar: lo_sc.clone(),
                lit_expr: lo_lit.clone(),
                inclusive: !bw_opts.lower_strict.is_strict(),
            };
            let hi = IntervalEndpoint {
                scalar: hi_sc.clone(),
                lit_expr: hi_lit.clone(),
                inclusive: !bw_opts.upper_strict.is_strict(),
            };
            let key = IntervalGroupKey {
                target: target.clone(),
                mode,
                lit_nullability: lo_lit.dtype().nullability(),
            };
            return Some((key, Some(lo), Some(hi)));
        }

        let opts = conj.as_opt::<Compare>()?;
        if conj.children().len() != 2 {
            return None;
        }
        let (target, op, lit_expr, lit_sc) = if !conj.child(0).is::<Literal>()
            && let Some(sc) = conj.child(1).as_opt::<Literal>()
        {
            (conj.child(0), opts.operator(), conj.child(1), sc)
        } else if !conj.child(1).is::<Literal>()
            && let Some(sc) = conj.child(0).as_opt::<Literal>()
        {
            let flipped = match opts.operator() {
                CompareOperator::Lt => CompareOperator::Gt,
                CompareOperator::Lte => CompareOperator::Gte,
                CompareOperator::Gt => CompareOperator::Lt,
                CompareOperator::Gte => CompareOperator::Lte,
                CompareOperator::Eq => CompareOperator::Eq,
                CompareOperator::NotEq => return None,
            };
            (conj.child(1), flipped, conj.child(0), sc)
        } else {
            return None;
        };

        if op == CompareOperator::NotEq
            || !Self::is_pure_interval_target(target)
            || lit_sc.is_null()
            || ZoneStats::is_nan_scalar(lit_sc)
            || !lit_sc.dtype().eq_ignore_nullability(target.dtype())
        {
            return None;
        }

        let key = IntervalGroupKey {
            target: target.clone(),
            mode: opts.compare_mode().for_dtype(target.dtype()),
            lit_nullability: lit_expr.dtype().nullability(),
        };
        let make_ep = |inclusive: bool| IntervalEndpoint {
            scalar: lit_sc.clone(),
            lit_expr: lit_expr.clone(),
            inclusive,
        };
        match op {
            CompareOperator::Gt => Some((key, Some(make_ep(false)), None)),
            CompareOperator::Gte => Some((key, Some(make_ep(true)), None)),
            CompareOperator::Lt => Some((key, None, Some(make_ep(false)))),
            CompareOperator::Lte => Some((key, None, Some(make_ep(true)))),
            CompareOperator::Eq => Some((key, Some(make_ep(true)), Some(make_ep(true)))),
            CompareOperator::NotEq => None,
        }
    }

    fn collect_conjuncts(expr: &BoundExpression, out: &mut Vec<BoundExpression>) {
        if expr.as_opt::<Boolean>() == Some(&BooleanOperator::And) && expr.children().len() == 2 {
            Self::collect_conjuncts(expr.child(0), out);
            Self::collect_conjuncts(expr.child(1), out);
        } else {
            out.push(expr.clone());
        }
    }

    fn collect_disjuncts(expr: &BoundExpression, out: &mut Vec<BoundExpression>) {
        if expr.as_opt::<Boolean>() == Some(&BooleanOperator::Or) && expr.children().len() == 2 {
            Self::collect_disjuncts(expr.child(0), out);
            Self::collect_disjuncts(expr.child(1), out);
        } else {
            out.push(expr.clone());
        }
    }

    /// Distributive Kleene 3VL common-factor extraction over `OR`-of-`AND` trees:
    /// `(c AND x) OR (c AND y) === c AND (x OR y)` holds unconditionally for all `{true, false, NULL}`
    /// whenever `c` is infallible (`DictPushdownCompiler::is_infallible_expr(c)`), unlocking
    /// single-column `Plan::Dict` pushdown and zone pruning on queries like TPC-H `Q19`!
    fn extract_or_common_conjuncts(expr: &BoundExpression, out: &mut Vec<BoundExpression>) {
        let mut branches = Vec::new();
        Self::collect_disjuncts(expr, &mut branches);
        if branches.len() < 2 {
            out.push(expr.clone());
            return;
        }

        let mut branch_sets: Vec<Vec<BoundExpression>> = Vec::with_capacity(branches.len());
        for b in &branches {
            let mut conj = Vec::new();
            Self::collect_conjuncts(b, &mut conj);
            let mut uniq = Vec::with_capacity(conj.len());
            for item in conj {
                if !uniq.contains(&item) {
                    uniq.push(item);
                }
            }
            branch_sets.push(uniq);
        }

        let common: Vec<BoundExpression> = branch_sets[0]
            .iter()
            .filter(|c| {
                DictPushdownCompiler::is_infallible_expr(c)
                    && branch_sets[1..].iter().all(|s| s.contains(c))
            })
            .cloned()
            .collect();

        if common.is_empty() {
            let (simplified, merged_any) = Self::simplify_or_intervals(branches);
            if merged_any && let Some(rebuilt) = simplified.into_iter().reduce(bound_or) {
                out.push(rebuilt);
            } else {
                out.push(expr.clone());
            }
            return;
        }

        for c in &common {
            out.push(c.clone());
        }

        let mut unique_rem_branches: Vec<BoundExpression> = Vec::with_capacity(branch_sets.len());
        for s_i in branch_sets {
            let rem: Vec<BoundExpression> =
                s_i.into_iter().filter(|x| !common.contains(x)).collect();
            if rem.is_empty() {
                return;
            }
            if let Some(rebuilt) = rem.into_iter().reduce(bound_and)
                && !unique_rem_branches.contains(&rebuilt)
            {
                unique_rem_branches.push(rebuilt);
            }
        }

        let (unique_rem_branches, merged_any) = Self::simplify_or_intervals(unique_rem_branches);
        match unique_rem_branches.len() {
            0 => {}
            1 if merged_any => {
                if let Some(only) = unique_rem_branches.into_iter().next() {
                    out.push(only);
                }
            }
            1 => {
                let mut single_conj = Vec::new();
                Self::collect_conjuncts(&unique_rem_branches[0], &mut single_conj);
                for sc in single_conj {
                    Self::extract_or_common_conjuncts(&sc, out);
                }
            }
            _ => {
                if let Some(residual_or) = unique_rem_branches.into_iter().reduce(bound_or) {
                    out.push(residual_or);
                }
            }
        }
    }

    /// Merges touching or overlapping bounded single-target intervals `[a, b] ∨ [c, d]` (`c <= b`)
    /// sharing the exact same deterministic column expression, `ScalarCompareMode`, and literal
    /// `Nullability` while strictly preserving Kleene 3VL `NULL`, float `NaN`, and `±0.0` semantics.
    fn simplify_or_intervals(branches: Vec<BoundExpression>) -> (Vec<BoundExpression>, bool) {
        if branches.len() < 2 {
            return (branches, false);
        }

        let mut unparsed: Vec<(usize, BoundExpression)> = Vec::new();
        let mut groups: Vec<(IntervalGroupKey, Vec<ParsedInterval>)> = Vec::new();

        for (pos, branch) in branches.into_iter().enumerate() {
            if let Some((key, iv)) = Self::parse_bounded_interval(&branch, pos) {
                if let Some((_, list)) = groups.iter_mut().find(|(k, _)| *k == key) {
                    list.push(iv);
                } else {
                    groups.push((key, vec![iv]));
                }
            } else {
                unparsed.push((pos, branch));
            }
        }

        let mut merged_any = false;
        let mut positioned_out: Vec<(usize, BoundExpression)> = unparsed;

        for (key, mut ivs) in groups {
            if ivs.len() < 2 {
                for iv in ivs {
                    positioned_out.push((iv.first_pos, iv.orig_expr));
                }
                continue;
            }

            ivs.sort_by(|a, b| {
                Self::cmp_lower(&a.lo, &b.lo, key.mode)
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| {
                        Self::cmp_upper(&a.hi, &b.hi, key.mode).unwrap_or(Ordering::Equal)
                    })
                    .then_with(|| a.first_pos.cmp(&b.first_pos))
            });

            let mut swept: Vec<ParsedInterval> = Vec::with_capacity(ivs.len());
            for next in ivs {
                if let Some(cur) = swept.last_mut() {
                    let touches_or_overlaps =
                        match Self::cmp_scalar_in_mode(&next.lo.scalar, &cur.hi.scalar, key.mode) {
                            Some(Ordering::Less) => true,
                            Some(Ordering::Equal) => cur.hi.inclusive || next.lo.inclusive,
                            _ => false,
                        };
                    if touches_or_overlaps {
                        if Self::cmp_upper(&next.hi, &cur.hi, key.mode) == Some(Ordering::Greater) {
                            cur.hi = next.hi;
                        }
                        cur.first_pos = cur.first_pos.min(next.first_pos);
                        cur.merged_count += next.merged_count;
                        merged_any = true;
                        continue;
                    }
                }
                swept.push(next);
            }

            for iv in swept {
                if iv.merged_count == 1 {
                    positioned_out.push((iv.first_pos, iv.orig_expr));
                } else {
                    let rebuilt =
                        if Self::cmp_scalar_in_mode(&iv.lo.scalar, &iv.hi.scalar, key.mode)
                            == Some(Ordering::Equal)
                            && iv.lo.inclusive
                            && iv.hi.inclusive
                        {
                            bound_cmp_mode(
                                CompareOperator::Eq,
                                key.mode,
                                key.target.clone(),
                                iv.lo.lit_expr,
                            )
                        } else {
                            let lo_op = if iv.lo.inclusive {
                                CompareOperator::Gte
                            } else {
                                CompareOperator::Gt
                            };
                            let hi_op = if iv.hi.inclusive {
                                CompareOperator::Lte
                            } else {
                                CompareOperator::Lt
                            };
                            let lo_cmp =
                                bound_cmp_mode(lo_op, key.mode, key.target.clone(), iv.lo.lit_expr);
                            let hi_cmp =
                                bound_cmp_mode(hi_op, key.mode, key.target.clone(), iv.hi.lit_expr);
                            bound_and(lo_cmp, hi_cmp)
                        };
                    positioned_out.push((iv.first_pos, rebuilt));
                }
            }
        }

        positioned_out.sort_by_key(|(pos, _)| *pos);
        let out = positioned_out.into_iter().map(|(_, e)| e).collect();
        (out, merged_any)
    }

    fn parse_bounded_interval(
        branch: &BoundExpression,
        pos: usize,
    ) -> Option<(IntervalGroupKey, ParsedInterval)> {
        if let Some(bw_opts) = branch.as_opt::<Between>()
            && branch.children().len() == 3
        {
            let target = branch.child(0);
            if !Self::is_pure_interval_target(target) {
                return None;
            }
            let lo_lit = branch.child(1);
            let hi_lit = branch.child(2);
            let lo_sc = lo_lit.as_opt::<Literal>()?;
            let hi_sc = hi_lit.as_opt::<Literal>()?;
            if lo_sc.is_null()
                || hi_sc.is_null()
                || ZoneStats::is_nan_scalar(lo_sc)
                || ZoneStats::is_nan_scalar(hi_sc)
                || !lo_sc.dtype().eq_ignore_nullability(target.dtype())
                || !hi_sc.dtype().eq_ignore_nullability(target.dtype())
                || lo_lit.dtype().nullability() != hi_lit.dtype().nullability()
            {
                return None;
            }
            let mode = ScalarCompareMode::TOTAL_ORDER.for_dtype(target.dtype());
            let lo = IntervalEndpoint {
                scalar: lo_sc.clone(),
                lit_expr: lo_lit.clone(),
                inclusive: !bw_opts.lower_strict.is_strict(),
            };
            let hi = IntervalEndpoint {
                scalar: hi_sc.clone(),
                lit_expr: hi_lit.clone(),
                inclusive: !bw_opts.upper_strict.is_strict(),
            };
            if !Self::is_non_empty_interval(&lo, &hi, mode) {
                return None;
            }
            let key = IntervalGroupKey {
                target: target.clone(),
                mode,
                lit_nullability: lo_lit.dtype().nullability(),
            };
            return Some((
                key,
                ParsedInterval {
                    lo,
                    hi,
                    orig_expr: branch.clone(),
                    first_pos: pos,
                    merged_count: 1,
                },
            ));
        }

        let mut atoms = Vec::new();
        Self::collect_conjuncts(branch, &mut atoms);
        let mut group_key: Option<IntervalGroupKey> = None;
        let mut lo: Option<IntervalEndpoint> = None;
        let mut hi: Option<IntervalEndpoint> = None;

        for atom in &atoms {
            let opts = atom.as_opt::<Compare>()?;
            if atom.children().len() != 2 {
                return None;
            }
            let (target, op, lit_expr, lit_sc) = if !atom.child(0).is::<Literal>()
                && let Some(sc) = atom.child(1).as_opt::<Literal>()
            {
                (atom.child(0), opts.operator(), atom.child(1), sc)
            } else if !atom.child(1).is::<Literal>()
                && let Some(sc) = atom.child(0).as_opt::<Literal>()
            {
                let flipped = match opts.operator() {
                    CompareOperator::Lt => CompareOperator::Gt,
                    CompareOperator::Lte => CompareOperator::Gte,
                    CompareOperator::Gt => CompareOperator::Lt,
                    CompareOperator::Gte => CompareOperator::Lte,
                    CompareOperator::Eq => CompareOperator::Eq,
                    CompareOperator::NotEq => return None,
                };
                (atom.child(1), flipped, atom.child(0), sc)
            } else {
                return None;
            };

            if op == CompareOperator::NotEq
                || !Self::is_pure_interval_target(target)
                || lit_sc.is_null()
                || ZoneStats::is_nan_scalar(lit_sc)
                || !lit_sc.dtype().eq_ignore_nullability(target.dtype())
            {
                return None;
            }

            let key = IntervalGroupKey {
                target: target.clone(),
                mode: opts.compare_mode().for_dtype(target.dtype()),
                lit_nullability: lit_expr.dtype().nullability(),
            };
            match &group_key {
                Some(existing) if *existing != key => return None,
                None => group_key = Some(key),
                Some(_) => {}
            }
            let mode = opts.compare_mode().for_dtype(target.dtype());

            let make_ep = |inclusive: bool| IntervalEndpoint {
                scalar: lit_sc.clone(),
                lit_expr: lit_expr.clone(),
                inclusive,
            };
            match op {
                CompareOperator::Gt | CompareOperator::Gte => {
                    let cand = make_ep(op == CompareOperator::Gte);
                    lo = Some(match lo {
                        Some(cur)
                            if Self::cmp_lower(&cand, &cur, mode) != Some(Ordering::Greater) =>
                        {
                            cur
                        }
                        _ => cand,
                    });
                }
                CompareOperator::Lt | CompareOperator::Lte => {
                    let cand = make_ep(op == CompareOperator::Lte);
                    hi = Some(match hi {
                        Some(cur) if Self::cmp_upper(&cand, &cur, mode) != Some(Ordering::Less) => {
                            cur
                        }
                        _ => cand,
                    });
                }
                CompareOperator::Eq => {
                    let cand_lo = make_ep(true);
                    let cand_hi = make_ep(true);
                    lo = Some(match lo {
                        Some(cur)
                            if Self::cmp_lower(&cand_lo, &cur, mode) != Some(Ordering::Greater) =>
                        {
                            cur
                        }
                        _ => cand_lo,
                    });
                    hi = Some(match hi {
                        Some(cur)
                            if Self::cmp_upper(&cand_hi, &cur, mode) != Some(Ordering::Less) =>
                        {
                            cur
                        }
                        _ => cand_hi,
                    });
                }
                CompareOperator::NotEq => return None,
            }
        }

        let (key, lo, hi) = (group_key?, lo?, hi?);
        if !Self::is_non_empty_interval(&lo, &hi, key.mode) {
            return None;
        }
        Some((
            key,
            ParsedInterval {
                lo,
                hi,
                orig_expr: branch.clone(),
                first_pos: pos,
                merged_count: 1,
            },
        ))
    }

    fn is_pure_interval_target(expr: &BoundExpression) -> bool {
        let leaf_ok = match expr.dtype() {
            DType::Bool(_)
            | DType::Primitive(..)
            | DType::Decimal(..)
            | DType::Utf8(_)
            | DType::Binary(_)
            | DType::FixedSizeBinary(..) => true,
            DType::Extension(ext) => match ext.storage_dtype() {
                DType::Primitive(pt, _) => !pt.is_float(),
                DType::Bool(_)
                | DType::Decimal(..)
                | DType::Utf8(_)
                | DType::Binary(_)
                | DType::FixedSizeBinary(..) => true,
                _ => false,
            },
            _ => false,
        };
        leaf_ok && Self::is_pure_column_or_cast(expr)
    }

    fn is_pure_column_or_cast(node: &BoundExpression) -> bool {
        if node.is_root() {
            return true;
        }
        if node.is::<GetItem>() && node.children().len() == 1 {
            return Self::is_pure_column_or_cast(node.child(0));
        }
        if node.is::<Cast>() && node.children().len() == 1 {
            let from = node.child(0).dtype();
            let to = node.dtype();
            let null_safe = to.is_nullable() || !from.is_nullable();
            return null_safe
                && cast_is_infallible_for_values(from, to)
                && Self::is_pure_column_or_cast(node.child(0));
        }
        false
    }

    fn is_zero_float_scalar(s: &Scalar) -> bool {
        let Some(prim) = s.as_primitive_opt() else {
            return false;
        };
        match prim.pvalue() {
            Some(PValue::F16(v)) => v.to_f32() == 0.0,
            Some(PValue::F32(v)) => v == 0.0,
            Some(PValue::F64(v)) => v == 0.0,
            _ => false,
        }
    }

    fn cmp_scalar_in_mode(a: &Scalar, b: &Scalar, mode: ScalarCompareMode) -> Option<Ordering> {
        if a.dtype().is_float()
            && mode.float_order() != FloatOrder::TotalOrder
            && Self::is_zero_float_scalar(a)
            && Self::is_zero_float_scalar(b)
        {
            return Some(Ordering::Equal);
        }
        a.partial_cmp(b)
    }

    fn cmp_lower(
        a: &IntervalEndpoint,
        b: &IntervalEndpoint,
        mode: ScalarCompareMode,
    ) -> Option<Ordering> {
        Some(
            match Self::cmp_scalar_in_mode(&a.scalar, &b.scalar, mode)? {
                Ordering::Equal => match (a.inclusive, b.inclusive) {
                    (true, false) => Ordering::Less,
                    (false, true) => Ordering::Greater,
                    _ => Ordering::Equal,
                },
                ord => ord,
            },
        )
    }

    fn cmp_upper(
        a: &IntervalEndpoint,
        b: &IntervalEndpoint,
        mode: ScalarCompareMode,
    ) -> Option<Ordering> {
        Some(
            match Self::cmp_scalar_in_mode(&a.scalar, &b.scalar, mode)? {
                Ordering::Equal => match (a.inclusive, b.inclusive) {
                    (false, true) => Ordering::Less,
                    (true, false) => Ordering::Greater,
                    _ => Ordering::Equal,
                },
                ord => ord,
            },
        )
    }

    fn is_non_empty_interval(
        lo: &IntervalEndpoint,
        hi: &IntervalEndpoint,
        mode: ScalarCompareMode,
    ) -> bool {
        match Self::cmp_scalar_in_mode(&lo.scalar, &hi.scalar, mode) {
            Some(Ordering::Less) => true,
            Some(Ordering::Equal) => lo.inclusive && hi.inclusive,
            _ => false,
        }
    }
}
