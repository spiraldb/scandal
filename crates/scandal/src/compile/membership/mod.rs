//! Membership clauses: the `col = lit`, `col IN (...)` and same-column `OR` shapes a membership
//! index (a Bloom filter, say) can refute.

use vortex_array::dtype::{DType, FieldName};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::ScalarFnRef;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_expr::traversal::{NodeExt, Transformed};
use vortex_functions::list_contains::{InList, ListContains, PreparedSet};

use crate::plan::{BooleanOperator, BoundExpression, CompareOperator, FieldOrdinal, FloatOrder};

/// Prepare only constant membership lists. Vortex shares their lazy lookup
/// tables across batches and across the different roots of a compiled filter.
/// A live source can use the same rule when binding each new generation.
#[must_use]
pub fn prepare_membership(expr: BoundExpression) -> BoundExpression {
    expr.clone()
        .transform_down(|node| {
            let list = if node.is::<InList>() {
                1
            } else if node.is::<ListContains>() {
                0
            } else {
                return Ok(Transformed::no(node));
            };
            if node.child(list).is::<Literal>()
                && let Ok(prepared) = node.optimize()
                && prepared
                    .children()
                    .get(list)
                    .is_some_and(|arg| arg.is::<PreparedSet>())
            {
                return Ok(Transformed::yes(prepared));
            }
            Ok(Transformed::no(node))
        })
        .map(Transformed::into_inner)
        .unwrap_or(expr)
}

/// Preparing a list changes its execution strategy, never its literal value.
pub(crate) fn literal_value(function: &ScalarFnRef) -> Option<&Scalar> {
    function
        .as_opt::<Literal>()
        .or_else(|| function.as_opt::<PreparedSet>().map(|set| set.list()))
}

type NamedField = (FieldName, DType);

/// A conjunct requiring top-level column `column` to equal one of `literals`, which are never
/// null and never empty.
#[derive(Clone, Debug)]
pub struct MembershipClause {
    /// The ordinal in the predicate binding, which may differ from file order.
    pub column: FieldOrdinal,
    named_field: Option<NamedField>,
    /// How float literals compare to stored values.
    pub float_order: FloatOrder,
    /// The values the column must take one of.
    pub literals: Vec<Scalar>,
}

impl MembershipClause {
    /// Resolve a named field in a physical schema. A scalar root has no file identity,
    /// and a cast may change the representation hashed by a membership index.
    #[must_use]
    pub fn resolve_column(&self, file: &DType) -> Option<FieldOrdinal> {
        let (name, expected) = self.named_field.as_ref()?;
        let fields = file.as_struct_fields_opt()?;
        let index = fields.find(name)?;
        let dtype = fields.field_by_index(index)?;
        dtype
            .eq_ignore_nullability(expected)
            .then_some(FieldOrdinal(index))
    }

    /// Every membership clause `predicate` implies, taken from its top-level `AND`s.
    #[must_use]
    pub fn extract_all(predicate: &BoundExpression) -> Vec<Self> {
        let mut out = Vec::new();
        Self::collect(predicate, &mut out);
        out
    }

    fn collect(pred: &BoundExpression, out: &mut Vec<Self>) {
        if let Some(clause) = Self::single(pred) {
            out.push(clause);
            return;
        }
        match pred.as_opt::<Boolean>() {
            Some(BooleanOperator::And) if pred.children().len() == 2 => {
                Self::collect(pred.child(0), out);
                Self::collect(pred.child(1), out);
            }
            Some(BooleanOperator::Or) if pred.children().len() == 2 => {
                if let Some(clause) = Self::same_column_or(pred.child(0), pred.child(1)) {
                    out.push(clause);
                }
            }
            _ => {}
        }
    }

    /// `col = lit`, `lit = col`, `list_contains(lit_list, col)` or `col IN lit_list`.
    fn single(expr: &BoundExpression) -> Option<Self> {
        if let Some(cmp) = expr.as_opt::<Compare>()
            && cmp.operator() == CompareOperator::Eq
            && expr.children().len() == 2
        {
            let float_order = cmp.compare_mode().float_order();
            for (col_side, lit_side) in [
                (expr.child(0), expr.child(1)),
                (expr.child(1), expr.child(0)),
            ] {
                if let Some((column, named_field)) = top_column(col_side)
                    && let Some(lit_val) = lit_side.as_opt::<Literal>()
                    && !lit_val.is_null()
                {
                    return Some(Self {
                        column,
                        named_field,
                        float_order,
                        literals: vec![lit_val.clone()],
                    });
                }
            }
        }
        let membership = expr
            .as_opt::<ListContains>()
            .filter(|_| expr.children().len() == 2)
            .map(|mode| (*mode, expr.child(0), expr.child(1)))
            .or_else(|| {
                expr.as_opt::<InList>()
                    .filter(|_| expr.children().len() == 2)
                    .map(|mode| (*mode, expr.child(1), expr.child(0)))
            });
        if let Some((compare_mode, list_child, needle_child)) = membership
            && let Some(list_lit) = list_child.as_scalar().and_then(literal_value)
            && let Some(list_sc) = list_lit.as_list_opt()
            && let Some(elems) = list_sc.elements()
            && !elems.is_empty()
            && elems.iter().all(|s| !s.is_null())
            && let Some((column, named_field)) = top_column(needle_child)
        {
            return Some(Self {
                column,
                named_field,
                float_order: compare_mode.float_order(),
                literals: elems,
            });
        }
        None
    }

    /// `lhs OR rhs` where every leaf is a membership clause on one column with one float order.
    fn same_column_or(lhs: &BoundExpression, rhs: &BoundExpression) -> Option<Self> {
        let mut target = None;
        Self::or_leaves(lhs, &mut target)?;
        Self::or_leaves(rhs, &mut target)?;
        target
    }

    fn or_leaves(expr: &BoundExpression, target: &mut Option<Self>) -> Option<()> {
        if let Some(clause) = Self::single(expr) {
            if let Some(first) = target {
                if first.column != clause.column
                    || first.named_field != clause.named_field
                    || first.float_order != clause.float_order
                {
                    return None;
                }
                first.literals.extend(clause.literals);
            } else {
                *target = Some(clause);
            }
            return Some(());
        }
        if expr.as_opt::<Boolean>() == Some(&BooleanOperator::Or) && expr.children().len() == 2 {
            Self::or_leaves(expr.child(0), target)?;
            return Self::or_leaves(expr.child(1), target);
        }
        None
    }
}

/// The top-level column `expr` reads, when it is a plain reference to one.
fn top_column(expr: &BoundExpression) -> Option<(FieldOrdinal, Option<NamedField>)> {
    if expr.is_root() {
        return Some((FieldOrdinal(0), None));
    }
    let name = expr.as_opt::<GetItem>()?;
    let root = expr.children().first()?;
    if !root.is_root() {
        return None;
    }
    let index = root.dtype().as_struct_fields_opt()?.find(name)?;
    Some((
        FieldOrdinal(index),
        Some((name.clone(), expr.dtype().clone())),
    ))
}

#[cfg(test)]
mod tests;
