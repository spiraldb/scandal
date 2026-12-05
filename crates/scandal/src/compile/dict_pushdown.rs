//! Null-strict infallible single-column `Plan::Dict` pushdown eligibility over `BoundExpression`.

use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::cast::{Cast, cast_is_infallible_for_values};
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_expr::traversal::{NodeExt, Transformed, TraversalOrder, pre_order_visit_down};
use vortex_functions::list_contains::ListContains;

use crate::plan::FieldId;

/// Reason a predicate cannot be pushed onto `Plan::Dict` values.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum IneligibleReason {
    MultiColumn,
    NotNullStrict,
    Fallible,
}

/// Eligibility result for pushing a predicate onto `Plan::Dict` `values (0..D)`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DictPushdownEligibility {
    Eligible(FieldId),
    Ineligible(IneligibleReason),
}

/// Checks whether a [`BoundExpression`] is eligible for `Plan::Dict` value pushdown, and rewrites
/// single-column predicates from struct root (`$.col`) to column root (`$`).
#[derive(Debug, Default)]
pub struct DictPushdownCompiler;

impl DictPushdownCompiler {
    /// Evaluates pushdown eligibility for `expr` assuming `codes` may be nullable (`nullable_codes = true`).
    #[must_use]
    pub fn check(expr: &BoundExpression) -> DictPushdownEligibility {
        Self::check_with_nullability(expr, true)
    }

    /// Evaluates pushdown eligibility for `expr` with explicit `nullable_codes`.
    #[must_use]
    pub fn check_with_nullability(
        expr: &BoundExpression,
        nullable_codes: bool,
    ) -> DictPushdownEligibility {
        let Some((col, col_expr)) = Self::rewrite_single_column(expr) else {
            return DictPushdownEligibility::Ineligible(IneligibleReason::MultiColumn);
        };
        if col_expr.is::<Literal>() {
            return DictPushdownEligibility::Ineligible(IneligibleReason::NotNullStrict);
        }
        let mut fail_reason: Option<IneligibleReason> = None;
        let _ = pre_order_visit_down(&col_expr, |node: &BoundExpression| {
            if let Err(reason) = Self::check_node_safe(node, nullable_codes) {
                fail_reason = Some(reason);
                return Ok(TraversalOrder::Stop);
            }
            Ok(TraversalOrder::Continue)
        });
        match fail_reason {
            Some(reason) => DictPushdownEligibility::Ineligible(reason),
            None => DictPushdownEligibility::Eligible(col),
        }
    }

    /// If `expr` references exactly one top-level column `FieldId` (either `$.field` on a `DType::Struct`
    /// root, or `$` directly on a single-column non-struct root), returns `(FieldId, col_rooted_expr)`
    /// with every access to that top-level column replaced by `BoundExpression::new_root(col_dtype)`.
    #[must_use]
    pub fn rewrite_single_column(expr: &BoundExpression) -> Option<(FieldId, BoundExpression)> {
        let root_dt = Self::find_root_dtype(expr)?;
        match root_dt {
            DType::Struct(sf, _) => {
                let mut target_idx: Option<usize> = None;
                let mut valid = true;
                Self::inspect_struct_refs(expr, sf, &mut target_idx, &mut valid);
                let idx = target_idx.filter(|_| valid)?;
                let col_name = sf.field_name(idx)?.clone();
                let col_dtype = sf.field_by_index(idx)?;
                let rewritten = expr
                    .clone()
                    .transform_down(|node| {
                        if let Some(name) = node.as_opt::<GetItem>()
                            && node.children().len() == 1
                            && node.child(0).is_root()
                            && *name == col_name
                        {
                            return Ok(Transformed::yes(BoundExpression::new_root(
                                col_dtype.clone(),
                            )));
                        }
                        Ok(Transformed::no(node))
                    })
                    .ok()?
                    .into_inner();
                Some((FieldId(idx), rewritten))
            }
            _ => Some((FieldId(0), expr.clone())),
        }
    }

    fn find_root_dtype(expr: &BoundExpression) -> Option<&DType> {
        if expr.is_root() {
            return Some(expr.dtype());
        }
        for child in expr.children() {
            if let Some(dt) = Self::find_root_dtype(child) {
                return Some(dt);
            }
        }
        None
    }

    fn inspect_struct_refs(
        node: &BoundExpression,
        sf: &vortex_array::dtype::StructFields,
        target_idx: &mut Option<usize>,
        valid: &mut bool,
    ) {
        if !*valid {
            return;
        }
        if let Some(name) = node.as_opt::<GetItem>()
            && node.children().len() == 1
            && node.child(0).is_root()
        {
            let Some(idx) = sf.find(name) else {
                *valid = false;
                return;
            };
            match *target_idx {
                Some(prev) if prev != idx => *valid = false,
                Some(_) => {}
                None => *target_idx = Some(idx),
            }
            return;
        }
        if node.is_root() {
            // Bare `$` without `GetItem` references the whole struct!
            *valid = false;
            return;
        }
        for child in node.children() {
            Self::inspect_struct_refs(child, sf, target_idx, valid);
        }
    }

    fn check_node_safe(
        node: &BoundExpression,
        nullable_codes: bool,
    ) -> Result<(), IneligibleReason> {
        let Some(scalar_fn) = node.as_scalar() else {
            return Ok(());
        };
        if scalar_fn.is::<Literal>() {
            return Ok(());
        }

        // Guard against constant-valued subtrees (e.g. `lit(true) OR col == 5`) that could evaluate
        // non-null on a NULL input row when `nullable_codes` is true!
        if nullable_codes && !Self::references_root(node) {
            return Err(IneligibleReason::NotNullStrict);
        }
        // For Kleene `Boolean` (`AND` / `OR`), `signature().is_strict()` is `false` on independent
        // operands (`true OR NULL == true`, `false AND NULL == false`), but by structural induction,
        // if EVERY operand references `$` and is itself null-strict on `$`, then `$ == NULL` forces
        // BOTH operands to `NULL`, and `AND(NULL, NULL) == NULL` / `OR(NULL, NULL) == NULL`!
        if scalar_fn.is::<Boolean>() {
            if nullable_codes && !node.children().iter().all(Self::references_root) {
                return Err(IneligibleReason::NotNullStrict);
            }
            return Ok(());
        }

        // For SQL `ListContains` (`elem IN (v_1, ..., v_k)`), `signature().is_strict()` is `false`
        // in general because `NULL IN ()` is `false` on an empty list, AND `v IN (v, NULL)` is `true`.
        // However, whenever `sql_null_semantics == true`, child 0 is a non-empty `Literal` list, and
        // child 1 references `$`, `$ == NULL` evaluates `NULL IN (v_1, ..., v_k) == NULL` (`k >= 1`),
        // which is strictly null-propagating on `$` and 100% infallible!
        if let Some(lc_opts) = node.as_opt::<ListContains>()
            && lc_opts.sql_null_semantics
            && node.children().len() == 2
            && let Some(list_lit) = node.child(0).as_opt::<Literal>()
            && list_lit
                .as_list_opt()
                .and_then(|l| l.elements())
                .is_some_and(|elems| !elems.is_empty())
            && (!nullable_codes || Self::references_root(node.child(1)))
        {
            return Ok(());
        }

        let signature = scalar_fn.signature();
        if nullable_codes && !signature.is_strict() {
            return Err(IneligibleReason::NotNullStrict);
        }
        if signature.is_infallible() {
            return Ok(());
        }
        if scalar_fn.is::<Cast>() && !node.children().is_empty() {
            let from = node.child(0).dtype();
            let to = node.dtype();
            let null_safe = to.is_nullable() || !from.is_nullable();
            if null_safe && cast_is_infallible_for_values(from, to) {
                return Ok(());
            }
        }
        Err(IneligibleReason::Fallible)
    }

    /// Returns `true` iff every scalar operator inside `expr` is infallible (safe to hoist out of
    /// an `OR` branch without risking spurious runtime errors on unguarded rows).
    #[must_use]
    pub fn is_infallible_expr(expr: &BoundExpression) -> bool {
        let mut ok = true;
        let _ = pre_order_visit_down(expr, |node: &BoundExpression| {
            if let Some(scalar_fn) = node.as_scalar() {
                if scalar_fn.is::<Literal>() || scalar_fn.signature().is_infallible() {
                    return Ok(TraversalOrder::Continue);
                }
                if scalar_fn.is::<Cast>() && !node.children().is_empty() {
                    let from = node.child(0).dtype();
                    let to = node.dtype();
                    let null_safe = to.is_nullable() || !from.is_nullable();
                    if null_safe && cast_is_infallible_for_values(from, to) {
                        return Ok(TraversalOrder::Continue);
                    }
                }
                ok = false;
                return Ok(TraversalOrder::Stop);
            }
            Ok(TraversalOrder::Continue)
        });
        ok
    }

    fn references_root(node: &BoundExpression) -> bool {
        if node.is_root() {
            return true;
        }
        node.children().iter().any(Self::references_root)
    }
}
