//! Null-strict infallible single-column `Plan::Dict` pushdown eligibility rules.

use crate::plan::FieldId;

use super::conjunct::PredicateExpr;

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

/// Checks whether a predicate is eligible for `Plan::Dict` value pushdown.
///
/// Eligible iff the predicate references a single column, is null-strict, and is infallible.
#[derive(Debug, Default)]
pub struct DictPushdownCompiler;

impl DictPushdownCompiler {
    /// Evaluates pushdown eligibility for `expr`.
    #[must_use]
    pub fn check(expr: &PredicateExpr) -> DictPushdownEligibility {
        let mut target: Option<FieldId> = None;
        match Self::visit(expr, &mut target) {
            Ok(()) => match target {
                Some(col) => DictPushdownEligibility::Eligible(col),
                None => DictPushdownEligibility::Ineligible(IneligibleReason::MultiColumn),
            },
            Err(reason) => DictPushdownEligibility::Ineligible(reason),
        }
    }

    fn visit(expr: &PredicateExpr, target: &mut Option<FieldId>) -> Result<(), IneligibleReason> {
        match expr {
            PredicateExpr::Column(col)
            | PredicateExpr::Compare { col, .. }
            | PredicateExpr::Contains { col, .. }
            | PredicateExpr::StartsWith { col, .. }
            | PredicateExpr::EndsWith { col, .. } => Self::record_col(*col, target),
            PredicateExpr::ColCmp { lhs, rhs, .. } => {
                if lhs == rhs {
                    Self::record_col(*lhs, target)
                } else {
                    Err(IneligibleReason::MultiColumn)
                }
            }
            PredicateExpr::Literal(_)
            | PredicateExpr::IsNull(_)
            | PredicateExpr::IsNotNull(_)
            | PredicateExpr::Exists => Err(IneligibleReason::NotNullStrict),
            PredicateExpr::Fallible { .. } | PredicateExpr::CustomPredicate { .. } => {
                Err(IneligibleReason::Fallible)
            }
            PredicateExpr::CustomScalar { func, cols } => {
                if !func.is_null_strict() {
                    return Err(IneligibleReason::NotNullStrict);
                }
                if !func.is_infallible() {
                    return Err(IneligibleReason::Fallible);
                }
                let [col] = cols.as_slice() else {
                    return Err(IneligibleReason::MultiColumn);
                };
                Self::record_col(*col, target)
            }
            PredicateExpr::Not(inner) => Self::visit(inner, target),
            PredicateExpr::And(children) => {
                for child in children {
                    Self::visit(child, target)?;
                }
                Ok(())
            }
            PredicateExpr::Or(lhs, rhs) => {
                Self::visit(lhs, target)?;
                Self::visit(rhs, target)
            }
        }
    }

    fn record_col(col: FieldId, target: &mut Option<FieldId>) -> Result<(), IneligibleReason> {
        match target {
            Some(existing) if *existing != col => Err(IneligibleReason::MultiColumn),
            Some(_) => Ok(()),
            None => {
                *target = Some(col);
                Ok(())
            }
        }
    }
}
