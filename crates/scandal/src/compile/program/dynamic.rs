//! Dynamic expression snapshotting and advisory unselective backoff helpers for [`ScanProgram`].

use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::operators::BooleanOperator;
use vortex_expr::bound::{compare_with_mode as bound_cmp_mode, lit as bound_lit};
use vortex_expr::traversal::{NodeExt, Transformed};
use vortex_functions::dynamic::DynamicComparison;
use vortex_functions::dynamic_expression::{DynamicExpression, input_field_name};

use crate::plan::{DynamicExprUpdates, Emit};

use super::ScanProgram;

impl ScanProgram {
    /// Enables or disables adaptive unselective backoff for advisory dynamic conjuncts
    /// (`DynamicExpression` / `DynamicComparison`).
    ///
    /// Off by default so exact dynamic filters are never skipped; enable ONLY when the producer
    /// (e.g. DataFusion `SortExec(TopK)` or `HashJoinExec`) re-applies the dynamic predicate upstream.
    #[must_use]
    pub fn with_skip_unselective_dynamic(mut self, enabled: bool) -> Self {
        self.set_skip_unselective_dynamic(enabled);
        self
    }

    pub(crate) fn set_skip_unselective_dynamic(&mut self, enabled: bool) {
        self.skip_unselective_dynamic = enabled;
        let can_skip = enabled && matches!(self.emit(), Emit::Project(_) | Emit::Unnest(_));
        for conj in &mut self.conjuncts {
            conj.advisory_dynamic = can_skip && Self::is_pure_dynamic_conjunct(&conj.eval);
        }
    }

    /// Returns whether adaptive unselective dynamic-filter backoff is enabled on this `ScanProgram`.
    #[inline]
    #[must_use]
    pub const fn skip_unselective_dynamic(&self) -> bool {
        self.skip_unselective_dynamic
    }

    /// Snapshots any live `DynamicComparison` or `DynamicExpression` nodes inside `expr` into
    /// their current concrete `BoundExpression`s at the time of the call.
    ///
    /// Used both to refresh zone-pruning proofs (`falsify_proof`) when `dyn_gen` advances and to
    /// populate live concrete predicates in [`crate::format::SubtreeDemand::row_predicates`] for `LazyNode` /
    /// `PartitionSource` expansion.
    #[must_use]
    pub fn snapshot_dynamic_expr(expr: &BoundExpression) -> BoundExpression {
        if DynamicExprUpdates::new(expr).is_none() {
            return expr.clone();
        }
        Self::snapshot_dynamic_node(expr)
    }

    fn snapshot_dynamic_node(node: &BoundExpression) -> BoundExpression {
        if let Some(dyn_cmp) = node.as_opt::<DynamicComparison>()
            && node.children().len() == 1
        {
            let lhs = Self::snapshot_dynamic_node(node.child(0));
            return match dyn_cmp.scalar() {
                Some(scalar) => bound_cmp_mode(
                    dyn_cmp.operator(),
                    dyn_cmp.compare_mode(),
                    lhs,
                    bound_lit(scalar),
                ),
                None => bound_lit(Scalar::bool(dyn_cmp.default(), node.dtype().nullability())),
            };
        }
        if let Some(dyn_expr) = node.as_opt::<DynamicExpression>() {
            let snapped_children: Vec<BoundExpression> = node
                .children()
                .iter()
                .map(Self::snapshot_dynamic_node)
                .collect();
            let child_dtypes: Vec<DType> =
                snapped_children.iter().map(|c| c.dtype().clone()).collect();
            let names: FieldNames = (0..child_dtypes.len()).map(input_field_name).collect();
            let input_scope = DType::Struct(
                StructFields::new(names, child_dtypes),
                Nullability::NonNullable,
            );
            if let Ok(cur_pred) = dyn_expr
                .current(&input_scope)
                .and_then(|e| e.optimize_recursive())
                && let Ok(rebound) = cur_pred.transform_down(|sub| {
                    if let Some(fname) = sub.as_opt::<GetItem>()
                        && sub.children().len() == 1
                        && sub.child(0).is_root()
                        && let Ok(idx) = fname.as_ref().parse::<usize>()
                        && let Some(arg) = snapped_children.get(idx)
                    {
                        return Ok(Transformed::yes(arg.clone()));
                    }
                    Ok(Transformed::no(sub))
                })
            {
                return rebound.into_inner();
            }
        }
        if node.children().is_empty() {
            return node.clone();
        }
        let mut changed = false;
        let mut new_children = Vec::with_capacity(node.children().len());
        for child in node.children() {
            let next = Self::snapshot_dynamic_node(child);
            if next != *child {
                changed = true;
            }
            new_children.push(next);
        }
        if !changed {
            return node.clone();
        }
        node.clone()
            .with_children(new_children)
            .unwrap_or_else(|_| node.clone())
    }

    /// Returns `true` iff `expr` consists solely of `DynamicExpression` / `DynamicComparison`
    /// predicates (or `Boolean::And` combinations thereof), ensuring exact static predicates or
    /// mixed `static OR dynamic` disjunctions are NEVER treated as skippable advisory filters.
    #[must_use]
    pub fn is_pure_dynamic_conjunct(expr: &BoundExpression) -> bool {
        if expr.is::<DynamicComparison>() || expr.is::<DynamicExpression>() {
            return true;
        }
        if matches!(expr.as_opt::<Boolean>(), Some(BooleanOperator::And))
            && !expr.children().is_empty()
        {
            return expr.children().iter().all(Self::is_pure_dynamic_conjunct);
        }
        false
    }
}
