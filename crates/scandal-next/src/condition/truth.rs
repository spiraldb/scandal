//! Possible SQL results. Collapse false and null only at the WHERE boundary.
use std::cmp::Ordering;

use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::is_not_null::IsNotNull;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::not::Not;
use vortex_array::scalar_fn::builtin::operators::{BooleanOperator, CompareOperator as Op, FloatOrder};
use vortex_functions::between::Between;
use vortex_functions::is_null::IsNull;
use vortex_functions::list_contains::{InList, ListContains, PreparedSet};

use super::domain::{Domain, NAN, NULL, VALUE};
use super::Binding;

#[derive(Clone, Copy, PartialEq)]
pub(super) struct Truth(u8);

impl Truth {
    pub const EMPTY: Self = Self(0);
    pub const YES: Self = Self(1);
    pub const NO: Self = Self(2);
    pub const BOTH: Self = Self(3);
    const NULL: Self = Self(4);
    const ANY: Self = Self(7);

    pub fn boolean(pass: bool) -> Self { if pass { Self::YES } else { Self::NO } }
    pub fn union(self, rhs: Self) -> Self { Self(self.0 | rhs.0) }
    pub fn decision(self) -> Option<bool> {
        match self {
            Self::YES => Some(true),
            Self::EMPTY => None,
            _ if self.0 & 1 == 0 => Some(false),
            _ => None,
        }
    }
    fn not(self) -> Self { Self((self.0 & 1) << 1 | (self.0 & 2) >> 1 | (self.0 & 4)) }
    fn and(self, other: Self) -> Self {
        let yes = self.0 & other.0 & 1;
        let no = (self.0 | other.0) & 2;
        let null = if self.0 & 5 != 0 && other.0 & 5 != 0 { (self.0 | other.0) & 4 } else { 0 };
        Self(yes | no | null)
    }
    fn or(self, other: Self) -> Self { self.not().and(other.not()).not() }
}

pub(super) enum Term { Column(usize), Literal(Domain) }

impl Term {
    fn get<'a>(&'a self, fields: &'a [Domain]) -> &'a Domain {
        match self { Self::Column(i) => &fields[*i], Self::Literal(d) => d }
    }
}

pub(super) enum Test {
    Compare(Op, FloatOrder, Box<[Term; 2]>),
    Null(usize, bool),
    In { field: usize, mode: FloatOrder, sql: bool, values: Vec<Domain> },
    Pair(bool, Box<[Self; 2]>),
    Not(Box<Self>),
    Constant(Truth),
}

impl Test {
    pub fn compile(expr: &BoundExpression, fields: &[std::sync::Arc<Binding>]) -> Self {
        let column = |e: &BoundExpression| fields.iter().position(|f| f.matches(e));
        let term = |e: &BoundExpression| column(e).map(Term::Column)
            .or_else(|| Some(Term::Literal(Domain::point(e.as_opt::<Literal>()?.clone()))));
        let child = |i| Self::compile(expr.child(i), fields);
        if let Some(op @ (BooleanOperator::And | BooleanOperator::Or)) = expr.as_opt::<Boolean>() {
            Self::Pair(*op == BooleanOperator::And, Box::new([child(0), child(1)]))
        } else if expr.is::<Not>() {
            Self::Not(Box::new(child(0)))
        } else if (expr.is::<IsNull>() || expr.is::<IsNotNull>()) && let Some(i) = column(expr.child(0)) {
            Self::Null(i, expr.is::<IsNull>())
        } else if let Some(b) = expr.as_opt::<Between>() && !expr.child(0).dtype().is_float()
            && let Some(i) = column(expr.child(0))
            && let (Some(lo), Some(hi)) = (term(expr.child(1)), term(expr.child(2))) {
            let cmp = |op, v| Self::Compare(op, FloatOrder::TotalOrder, Box::new([Term::Column(i), v]));
            Self::Pair(true, Box::new([cmp(if b.lower_strict.is_strict() { Op::Gt } else { Op::Gte }, lo),
                cmp(if b.upper_strict.is_strict() { Op::Lt } else { Op::Lte }, hi)]))
        } else if let Some(cmp) = expr.as_opt::<Compare>()
            && let (Some(a), Some(b)) = (term(expr.child(0)), term(expr.child(1))) {
            Self::Compare(cmp.operator(), cmp.compare_mode().float_order(), Box::new([a, b]))
        } else if let Some((mode, j)) = expr.as_opt::<InList>().map(|m| (m, 1))
            .or_else(|| expr.as_opt::<ListContains>().map(|m| (m, 0)))
            && let Some(i) = column(expr.child(1 - j))
            && let Some(list) = expr.child(j).as_opt::<Literal>().or_else(|| expr.child(j).as_opt::<PreparedSet>().map(|s| s.list()))
            && let Some(entries) = list.as_list_opt().and_then(|l| l.elements()) {
            Self::In { field: i, mode: mode.float_order(), sql: expr.is::<InList>(),
                values: entries.into_iter().map(Domain::point).collect() }
        } else if let Some(value) = expr.as_opt::<Literal>().and_then(|s| s.as_bool_opt()) {
            Self::Constant(value.value().map_or(Truth::NULL, Truth::boolean))
        } else { Self::Constant(Truth::ANY) }
    }

    pub fn eval(&self, inputs: &[Domain]) -> Truth {
        match self {
            Self::Constant(t) => *t,
            Self::Not(child) => child.eval(inputs).not(),
            Self::Null(i, test) => {
                let mut result = Truth::EMPTY;
                if inputs[*i].kinds & NULL != 0 { result = Truth::boolean(*test) }
                if inputs[*i].kinds & !NULL != 0 { result = result.union(Truth::boolean(!test)) }
                result
            }
            Self::Pair(and, pair) => {
                let a = pair[0].eval(inputs);
                let b = pair[1].eval(inputs);
                if *and { a.and(b) } else { a.or(b) }
            }
            Self::Compare(op, mode, pair) => compare(pair[0].get(inputs), *op, *mode, pair[1].get(inputs)),
            Self::In { field, mode, sql, values } => {
                let needle = &inputs[*field];
                if values.is_empty() && !sql { return Truth::NO }
                let mut result = if needle.kinds & NULL != 0 { Truth::NULL } else { Truth::EMPTY };
                if needle.kinds & !NULL != 0 {
                    let nonnull = values.iter().filter(|v| *sql || v.kinds != NULL)
                        .fold(Truth::NO, |t, value| t.or(compare(needle, Op::Eq, *mode, value)));
                    result = result.union(nonnull);
                }
                result
            }
        }
    }

    /// Which fields can still affect the value of a subtree? A
    /// constant SQL outcome stays constant under every further meet.
    /// An opaque expression may still be decided on its dictionary.
    pub fn depends(&self, inputs: &[Domain], field: usize) -> bool {
        if matches!(self.eval(inputs), Truth::YES | Truth::NO | Truth::NULL) { return false }
        match self {
            Self::Pair(_, pair) => pair.iter().any(|p| p.depends(inputs, field)),
            Self::Not(child) => child.depends(inputs, field),
            Self::Compare(_, _, pair) => pair.iter().any(|t| matches!(t, Term::Column(i) if *i == field)),
            Self::Null(i, _) | Self::In { field: i, .. } => *i == field,
            Self::Constant(t) => *t == Truth::ANY,
        }
    }

    pub fn without_evidence(&self) -> bool {
        self.compound() || matches!(self, Self::Null(..) | Self::Constant(_))
    }

    /// Split repeated integer inputs at the constants in the expression.
    pub fn literals(&self, out: &mut Vec<i128>) {
        match self {
            Self::Not(child) => child.literals(out),
            Self::Pair(_, pair) => pair.iter().for_each(|p| p.literals(out)),
            Self::In { values, .. } => values.iter().for_each(|d| d.endpoints(out)),
            Self::Compare(_, _, pair) => for t in pair.iter() { if let Term::Literal(d) = t { d.endpoints(out) } },
            _ => {}
        }
    }

    pub fn compound(&self) -> bool {
        match self { Self::Pair(..) | Self::In { .. } => true, Self::Not(p) => p.compound(), _ => false }
    }
}

fn compare(a: &Domain, op: Op, mode: FloatOrder, b: &Domain) -> Truth {
    let mut result = if (a.kinds | b.kinds) & NULL != 0 { Truth::NULL } else { Truth::EMPTY };
    if a.kinds & !NULL == 0 || b.kinds & !NULL == 0 { return result }
    if (a.kinds | b.kinds) & NAN != 0 {
        let nan = match mode {
            FloatOrder::Ieee754 => Truth::boolean(op == Op::NotEq),
            FloatOrder::Canonical => {
                let mut nan = Truth::EMPTY;
                for (left, right) in [(NAN, NAN), (VALUE, NAN), (NAN, VALUE)] {
                    if a.kinds & left != 0 && b.kinds & right != 0 {
                        nan = nan.union(Truth::boolean(matches_order(op, left.cmp(&right))));
                    }
                }
                nan
            }
            _ => Truth::BOTH,
        };
        result = result.union(nan);
    }
    if a.kinds & b.kinds & VALUE == 0 { return result }
    let order = |x: &Option<Scalar>, y: &Option<Scalar>| {
        let (x, y) = (x.as_ref()?, y.as_ref()?);
        if mode != FloatOrder::TotalOrder && x.dtype().is_float() && x.is_zero()? && y.is_zero()? {
            Some(Ordering::Equal)
        } else { x.partial_cmp(y) }
    };
    let low = order(&a.lo, &b.hi);
    let high = order(&a.hi, &b.lo);
    for o in [Ordering::Less, Ordering::Equal, Ordering::Greater] {
        if low.is_none_or(|l| l <= o) && high.is_none_or(|h| o <= h) {
            result = result.union(Truth::boolean(matches_order(op, o)));
        }
    }
    result
}

fn matches_order(op: Op, ord: Ordering) -> bool {
    match op {
        Op::Eq => ord.is_eq(), Op::NotEq => ord.is_ne(),
        Op::Lt => ord.is_lt(), Op::Lte => ord.is_le(),
        Op::Gt => ord.is_gt(), Op::Gte => ord.is_ge(),
    }
}
