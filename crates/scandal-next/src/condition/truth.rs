//! Possible SQL results. Collapse false and null only at the WHERE boundary.
use std::cmp::Ordering;

use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{
    BooleanOperator, CompareOperator as Op, FloatOrder,
};
use vortex_array::scalar_fn::builtin::{
    boolean::Boolean, compare::Compare, is_not_null::IsNotNull, literal::Literal, not::Not,
};
use vortex_functions::between::Between;
use vortex_functions::is_null::IsNull;
use vortex_functions::list_contains::{InList, ListContains, PreparedSet};

use super::Condition;
use super::domain::{Domain, NAN, NULL, VALUE};

#[derive(Clone, Copy, PartialEq)]
pub(super) struct Truth(u8);

impl Truth {
    pub const EMPTY: Self = Self(0);
    pub const YES: Self = Self(1);
    pub const NO: Self = Self(2);
    pub const BOTH: Self = Self(3);
    const NULL: Self = Self(4);
    const ANY: Self = Self(7);

    pub fn boolean(pass: bool) -> Self {
        if pass { Self::YES } else { Self::NO }
    }
    pub fn union(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
    /// Outcomes at WHERE that both sources still allow.
    pub fn meet(self, rhs: Self) -> Self {
        let passes = |t: Self| t.0 & 3 | (t.0 & 4) >> 1;
        Self(passes(self) & passes(rhs))
    }
    pub fn decision(self) -> Option<bool> {
        // At WHERE, only true passes. An empty domain proves nothing.
        if self == Self::YES {
            return Some(true);
        }
        (self != Self::EMPTY && self.0 & Self::YES.0 == 0).then_some(false)
    }
    fn not(self) -> Self {
        Self((self.0 & 1) << 1 | (self.0 & 2) >> 1 | (self.0 & 4))
    }
    fn and(self, other: Self) -> Self {
        let yes = self.0 & other.0 & 1;
        let no = (self.0 | other.0) & 2;
        let null = if self.0 & 5 != 0 && other.0 & 5 != 0 {
            (self.0 | other.0) & 4
        } else {
            0
        };
        Self(yes | no | null)
    }
    fn or(self, other: Self) -> Self {
        self.not().and(other.not()).not()
    }
}

impl Condition {
    pub(super) fn truth(
        &self,
        expr: &BoundExpression,
        inputs: &[Domain],
        watch: Option<usize>,
    ) -> (Truth, bool) {
        let column = |e: &BoundExpression| self.fields.iter().position(|f| f.matches(e));
        let child = |i| self.truth(expr.child(i), inputs, watch);
        let term = |e: &BoundExpression| {
            column(e)
                .map(|i| inputs[i].clone())
                .or_else(|| Some(Domain::point(e.as_opt::<Literal>()?.clone())))
        };
        let mut depends = true;
        let result = if let Some(op @ (BooleanOperator::And | BooleanOperator::Or)) =
            expr.as_opt::<Boolean>()
        {
            let (a, x) = child(0);
            let (b, y) = child(1);
            depends = x || y;
            if *op == BooleanOperator::And {
                a.and(b)
            } else {
                a.or(b)
            }
        } else if expr.is::<Not>() {
            let (t, x) = child(0);
            depends = x;
            t.not()
        } else if (expr.is::<IsNull>() || expr.is::<IsNotNull>())
            && let Some(i) = column(expr.child(0))
        {
            depends = watch == Some(i);
            match inputs[i].kinds {
                NULL => Truth::boolean(expr.is::<IsNull>()),
                k if k & NULL == 0 => Truth::boolean(expr.is::<IsNotNull>()),
                _ => Truth::BOTH,
            }
        } else if let Some(b) = expr.as_opt::<Between>()
            && !expr.child(0).dtype().is_float()
            && let Some(i) = column(expr.child(0))
            && let (Some(lo), Some(hi)) = (term(expr.child(1)), term(expr.child(2)))
        {
            let cmp = |op, v| compare(&inputs[i], op, FloatOrder::TotalOrder, v);
            cmp(
                if b.lower_strict.is_strict() {
                    Op::Gt
                } else {
                    Op::Gte
                },
                &lo,
            )
            .and(cmp(
                if b.upper_strict.is_strict() {
                    Op::Lt
                } else {
                    Op::Lte
                },
                &hi,
            ))
        } else if let Some(cmp) = expr.as_opt::<Compare>()
            && let (Some(a), Some(b)) = (term(expr.child(0)), term(expr.child(1)))
        {
            depends =
                watch.is_some_and(|i| expr.children().iter().any(|e| self.fields[i].matches(e)));
            compare(&a, cmp.operator(), cmp.compare_mode().float_order(), &b)
        } else if let Some((mode, j)) = expr
            .as_opt::<InList>()
            .map(|m| (m, 1))
            .or_else(|| expr.as_opt::<ListContains>().map(|m| (m, 0)))
            && let Some(i) = column(expr.child(1 - j))
            && let Some(list) = expr
                .child(j)
                .as_opt::<Literal>()
                .or_else(|| expr.child(j).as_opt::<PreparedSet>().map(|s| s.list()))
            && let Some(entries) = list.as_list_opt().and_then(|l| l.elements())
        {
            depends = watch == Some(i);
            let needle = &inputs[i];
            let sql = expr.is::<InList>();
            let mut t = if needle.kinds & NULL != 0 && (sql || !entries.is_empty()) {
                Truth::NULL
            } else {
                Truth::EMPTY
            };
            if needle.kinds & !NULL != 0 || t == Truth::EMPTY {
                let eq = |v| compare(needle, Op::Eq, mode.float_order(), &Domain::point(v));
                t = t.union(
                    entries
                        .into_iter()
                        .filter(|v| sql || !v.is_null())
                        .fold(Truth::NO, |t, v| t.or(eq(v))),
                );
            }
            t
        } else if let Some(value) = expr.as_opt::<Literal>().and_then(|s| s.as_bool_opt()) {
            value.value().map_or(Truth::NULL, Truth::boolean)
        } else {
            Truth::ANY
        };
        (
            result,
            depends && !matches!(result, Truth::YES | Truth::NO | Truth::NULL),
        )
    }
}

pub(super) fn compare(a: &Domain, op: Op, mode: FloatOrder, b: &Domain) -> Truth {
    let mut result = if (a.kinds | b.kinds) & NULL != 0 {
        Truth::NULL
    } else {
        Truth::EMPTY
    };
    if a.kinds & !NULL == 0 || b.kinds & !NULL == 0 {
        return result;
    }
    if (a.kinds | b.kinds) & NAN != 0 {
        let nan = match mode {
            FloatOrder::Ieee754 => Truth::boolean(op == Op::NotEq),
            FloatOrder::Canonical => [(NAN, NAN), (VALUE, NAN), (NAN, VALUE)]
                .into_iter()
                .filter(|(l, r)| a.kinds & l != 0 && b.kinds & r != 0)
                .map(|(l, r)| Truth::boolean(op.to_predicate()(l, r)))
                .fold(Truth::EMPTY, Truth::union),
            _ => Truth::BOTH,
        };
        result = result.union(nan);
    }
    if a.kinds & b.kinds & VALUE == 0 {
        return result;
    }
    let order = |x: &Option<Scalar>, y: &Option<Scalar>| {
        let (x, y) = (x.as_ref()?, y.as_ref()?);
        if mode != FloatOrder::TotalOrder && x.dtype().is_float() && x.is_zero()? && y.is_zero()? {
            Some(Ordering::Equal)
        } else {
            x.partial_cmp(y)
        }
    };
    let low = order(&a.lo, &b.hi);
    let high = order(&a.hi, &b.lo);
    for o in [Ordering::Less, Ordering::Equal, Ordering::Greater] {
        if low.is_none_or(|l| l <= o) && high.is_none_or(|h| o <= h) {
            result = result.union(Truth::boolean(op.to_predicate()(o as i8, 0)));
        }
    }
    result
}
