//! Membership clauses: the `col = lit`, `col IN (...)` and same-column `OR` shapes a membership
//! index (a Bloom filter, say) can refute.

use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_functions::list_contains::{InList, ListContains, PreparedSet};

use crate::plan::{
    BooleanOperator, BoundExpression, CompareOperator, FieldId, FieldMaskOps, FloatOrder,
};

/// A conjunct requiring top-level column `column` to equal one of `literals`, which are never
/// null and never empty.
#[derive(Clone, Debug)]
pub struct MembershipClause {
    /// The column the clause constrains.
    pub column: FieldId,
    /// How float literals compare to stored values.
    pub float_order: FloatOrder,
    /// The values the column must take one of.
    pub literals: Vec<Scalar>,
}

impl MembershipClause {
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
                if let Some(column) = top_column(col_side)
                    && let Some(lit_val) = lit_side.as_opt::<Literal>()
                    && !lit_val.is_null()
                {
                    return Some(Self {
                        column,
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
            && let Some(list_lit) = list_child
                .as_opt::<Literal>()
                .or_else(|| list_child.as_opt::<PreparedSet>().map(|set| set.list()))
            && let Some(list_sc) = list_lit.as_list_opt()
            && let Some(elems) = list_sc.elements()
            && !elems.is_empty()
            && elems.iter().all(|s| !s.is_null())
            && let Some(column) = top_column(needle_child)
        {
            return Some(Self {
                column,
                float_order: compare_mode.float_order(),
                literals: elems,
            });
        }
        None
    }

    /// `lhs OR rhs` where every leaf is a membership clause on one column with one float order.
    fn same_column_or(lhs: &BoundExpression, rhs: &BoundExpression) -> Option<Self> {
        let mut literals = Vec::new();
        let mut target = None;
        Self::or_leaves(lhs, &mut target, &mut literals)?;
        Self::or_leaves(rhs, &mut target, &mut literals)?;
        let (column, float_order) = target?;
        Some(Self {
            column,
            float_order,
            literals,
        })
    }

    fn or_leaves(
        expr: &BoundExpression,
        target: &mut Option<(FieldId, FloatOrder)>,
        literals: &mut Vec<Scalar>,
    ) -> Option<()> {
        if let Some(clause) = Self::single(expr) {
            match *target {
                None => *target = Some((clause.column, clause.float_order)),
                Some((c, fo)) if c == clause.column && fo == clause.float_order => {}
                Some(_) => return None,
            }
            literals.extend(clause.literals);
            return Some(());
        }
        if expr.as_opt::<Boolean>() == Some(&BooleanOperator::Or) && expr.children().len() == 2 {
            Self::or_leaves(expr.child(0), target, literals)?;
            return Self::or_leaves(expr.child(1), target, literals);
        }
        None
    }
}

/// The top-level column `expr` reads, when it is a plain reference to one.
fn top_column(expr: &BoundExpression) -> Option<FieldId> {
    FieldMaskOps::pure_field_path(expr)
        .is_some_and(|fp| fp.parts().len() <= 1)
        .then(|| FieldMaskOps::top_field_id(expr))
        .flatten()
}

#[cfg(test)]
mod tests;
