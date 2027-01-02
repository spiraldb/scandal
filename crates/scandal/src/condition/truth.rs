//! Possible SQL results. Collapse false and null only at the WHERE boundary.
use std::cmp::Ordering;

use super::keys::Keys;
#[cfg(feature = "arrow")]
use scandal_vortex_kernels::expr::RoundedFloat;
use scandal_vortex_kernels::expr::{Utf8PrefixIn, infallible_cast};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{
    BooleanOperator, CompareOperator as Op, FloatOrder,
};
use vortex_array::scalar_fn::builtin::{
    boolean::Boolean, cast::Cast, compare::Compare, is_not_null::IsNotNull, literal::Literal,
    not::Not,
};
use vortex_functions::between::Between;
use vortex_functions::is_null::IsNull;
use vortex_functions::like::Like;
use vortex_functions::list_contains::{InList, ListContains};

use super::domain::{Domain, NAN, NULL, VALUE};
use super::{Condition, Proofs};

#[derive(Clone, Copy, PartialEq)]
pub(super) struct Truth(u8);

impl Truth {
    pub const EMPTY: Self = Self(0);
    pub const YES: Self = Self(1);
    pub const NO: Self = Self(2);
    pub const BOTH: Self = Self(3);
    pub(super) const NULL: Self = Self(4);
    pub(super) const ANY: Self = Self(7);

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
    pub(super) fn not(self) -> Self {
        Self((self.0 & 1) << 1 | (self.0 & 2) >> 1 | (self.0 & 4))
    }
    pub(super) fn and(self, other: Self) -> Self {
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

/// One pass supplies possible SQL results and, for a planner, restrictions
/// on the keys that can survive. Scans have no group storage or pricing work.
pub(super) trait Reader {
    type Group: Default;
    fn column(&mut self, expr: &BoundExpression) -> Option<usize>;
    fn domain(&self, i: usize) -> &Domain;
    fn record(
        &mut self,
        group: &mut Self::Group,
        union: bool,
        truth: Truth,
        term: Option<(usize, Restriction<'_>)>,
    );
    fn merge(&mut self, group: &mut Self::Group, union: bool, child: Self::Group, truth: Truth);

    fn read(
        &mut self,
        expr: &BoundExpression,
        sets: Option<&[Keys]>,
        negated: bool,
        union: bool,
        group: &mut Self::Group,
    ) -> Truth {
        if expr.is::<Not>() {
            return self.read(expr.child(0), sets, !negated, union, group);
        }
        if let Some(op @ (BooleanOperator::And | BooleanOperator::Or)) = expr.as_opt::<Boolean>() {
            let or = (*op == BooleanOperator::Or) ^ negated;
            let mut nested = Self::Group::default();
            let target = if union == or {
                &mut *group
            } else {
                &mut nested
            };
            let a = self.read(expr.child(0), sets, negated, or, target);
            let b = self.read(expr.child(1), sets, negated, or, target);
            let truth = if or { a.or(b) } else { a.and(b) };
            if union != or {
                self.merge(group, union, nested, truth);
            }
            return truth;
        }
        let local;
        let mut term = None;
        let mut invert = negated;
        let op = |op: Op| if negated { op.inverse() } else { op };
        let raw = if expr.is::<IsNull>() || expr.is::<IsNotNull>() {
            let null = expr.is::<IsNull>();
            let arg = expr.child(0);
            if let Some(i) = self.column(arg) {
                term = Some((i, Restriction::Validity(null ^ negated)));
                match self.domain(i).kinds {
                    NULL => Truth::boolean(null),
                    k if k & NULL == 0 => Truth::boolean(!null),
                    _ => Truth::BOTH,
                }
            } else if self.always_null(arg) == Some(true) {
                Truth::boolean(null)
            } else {
                Truth::BOTH
            }
        } else if let Some(b) = expr.as_opt::<Between>()
            && let Some(i) = self.column(expr.child(0))
        {
            let lower = b.lower_strict.to_operator().swap();
            let upper = b.upper_strict.to_operator();
            let lo = expr.child(1);
            let hi = expr.child(2);
            if let (Some(a), Some(b)) = (lo.as_opt::<Literal>(), hi.as_opt::<Literal>()) {
                term = Some((
                    i,
                    Restriction::Between((op(lower), a), (op(upper), b), negated),
                ));
            }
            if !super::is_float(expr.child(0).dtype())
                && let (Some(a), Some(b)) = (self.operand(lo), self.operand(hi))
            {
                let d = self.domain(i);
                compare(d, lower, FloatOrder::TotalOrder, &a).and(compare(
                    d,
                    upper,
                    FloatOrder::TotalOrder,
                    &b,
                ))
            } else {
                Truth::ANY
            }
        } else if let Some(cmp) = expr.as_opt::<Compare>() {
            let (a, b) = (expr.child(0), expr.child(1));
            let operator = cmp.operator();
            let order = cmp.compare_mode().float_order();
            if let Some(value) = b.as_opt::<Literal>()
                && let Some(i) = self.column(a)
            {
                term = Some((i, Restriction::Comparison(op(operator), value)));
                compare(
                    self.domain(i),
                    operator,
                    order,
                    &Domain::point(value.clone()),
                )
            } else if let Some(value) = a.as_opt::<Literal>()
                && let Some(i) = self.column(b)
            {
                term = Some((i, Restriction::Comparison(op(operator.swap()), value)));
                compare(
                    self.domain(i),
                    operator.swap(),
                    order,
                    &Domain::point(value.clone()),
                )
            } else if let (Some(a), Some(b)) = (self.operand(a), self.operand(b)) {
                compare(&a, operator, order, &b)
            } else {
                Truth::ANY
            }
        } else if let Some(opts) = expr.as_opt::<Like>()
            && let Some(pattern) = expr.child(1).as_opt::<Literal>()
            && let Some(i) = self.column(expr.child(0))
        {
            invert ^= opts.negated;
            term = Some((i, Restriction::Pattern(invert)));
            self.domain(i).like(pattern, opts.case_insensitive)
        } else if let Some(search) = expr.as_opt::<scandal_vortex_kernels::ContainsAny>()
            && let Some(i) = self.column(expr.child(0))
        {
            term = Some((i, Restriction::Pattern(negated)));
            self.domain(i).contains_any(search.matches_empty())
        } else if let Some(prefix) = expr.as_opt::<Utf8PrefixIn>()
            && let Some(i) = self.column(expr.child(0))
        {
            term = Some((i, Restriction::Pattern(negated)));
            self.domain(i).prefixes(prefix)
        } else if expr.is::<InList>() || expr.is::<ListContains>() {
            let keys = match sets {
                Some(sets) => sets.iter().find(|set| set.matches(expr)),
                None => {
                    local = Keys::new(expr);
                    local.as_ref()
                }
            };
            if let Some(keys) = keys
                && let Some(i) = self.column(expr.child(usize::from(!expr.is::<InList>())))
            {
                let (whole, values) = keys.truth(self.domain(i));
                let restriction = if values == Truth::boolean(!negated) {
                    Restriction::Validity(false)
                } else {
                    Restriction::Membership(keys, negated)
                };
                term = Some((i, restriction));
                whole
            } else {
                Truth::ANY
            }
        } else if let Some(value) = expr.as_opt::<Literal>().and_then(|s| s.as_bool_opt()) {
            value.value().map_or(Truth::NULL, Truth::boolean)
        } else {
            Truth::ANY
        };
        let truth = if raw == Truth::ANY && self.always_null(expr) == Some(true) {
            Truth::NULL
        } else if invert {
            raw.not()
        } else {
            raw
        };
        self.record(group, union, truth, term);
        truth
    }

    // None means an argument or the call itself may fail. A strict call on
    // NULL cannot fail, but its other arguments must still be safe to evaluate.
    fn always_null(&mut self, expr: &BoundExpression) -> Option<bool> {
        if let Some(i) = self.column(expr) {
            return Some(self.domain(i).kinds == NULL);
        }
        if let Some(value) = expr.as_opt::<Literal>() {
            return Some(value.is_null());
        }
        let mut null = false;
        for child in expr.children() {
            null |= self.always_null(child)?;
        }
        if null && expr.as_scalar().is_some_and(|f| f.signature().is_strict()) {
            Some(true)
        } else {
            scandal_vortex_kernels::expr::is_infallible_node(expr).then_some(false)
        }
    }

    fn operand(&mut self, e: &BoundExpression) -> Option<Domain> {
        if let Some(value) = e.as_opt::<Literal>() {
            return Some(Domain::point(value.clone()));
        }
        if e.dtype().is_float()
            && let [child] = e.children()
            && child.dtype().is_decimal()
        {
            let native = e.is::<Cast>() && infallible_cast(e);
            #[cfg(feature = "arrow")]
            let native = native || e.is::<RoundedFloat>();
            if native {
                let i = self.column(child)?;
                return Some(self.domain(i).decimal_image(e));
            }
        }
        let i = self.column(e)?;
        Some(self.domain(i).clone())
    }
}

pub(super) enum Restriction<'a> {
    Validity(bool),
    Comparison(Op, &'a Scalar),
    Between((Op, &'a Scalar), (Op, &'a Scalar), bool),
    Membership(&'a Keys, bool),
    Pattern(bool),
}

struct Region<'a> {
    condition: &'a Condition,
    inputs: &'a [Domain],
}

impl Reader for Region<'_> {
    type Group = ();
    fn column(&mut self, expr: &BoundExpression) -> Option<usize> {
        self.condition.fields.iter().position(|f| f.matches(expr))
    }
    fn domain(&self, i: usize) -> &Domain {
        &self.inputs[i]
    }
    fn record(&mut self, _: &mut (), _: bool, _: Truth, _: Option<(usize, Restriction<'_>)>) {}
    fn merge(&mut self, _: &mut (), _: bool, _: (), _: Truth) {}
}

impl Condition {
    pub(super) fn truth(&self, p: &Proofs, expr: &BoundExpression, inputs: &[Domain]) -> Truth {
        let mut region = Region {
            condition: self,
            inputs,
        };
        if self.fallible {
            match region.always_null(expr) {
                None => return Truth::ANY,
                Some(true) => return Truth::NULL,
                Some(false) => {}
            }
        }
        region.read(expr, Some(&p.sets), false, false, &mut ())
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
        super::scalar_order(x.as_ref()?, y.as_ref()?, mode)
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
