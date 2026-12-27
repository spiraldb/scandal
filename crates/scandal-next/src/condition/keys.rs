//! The ordered projection of a constant set. A snapshot owns both the
//! expression (including its lazy exact lookup) and this search order.
use std::cmp::Ordering;
use std::ops::Range;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::match_each_integer_ptype;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::{literal::Literal, operators::FloatOrder};
use vortex_functions::list_contains::{InList, ListContains, PreparedSet};

use super::domain::{Domain, NAN, NULL, VALUE};
use super::truth::Truth;

pub(super) struct Keys {
    expr: BoundExpression,
    values: Values,
    mode: FloatOrder,
    null: bool,
    nan: bool,
    empty: bool,
}

enum Values {
    Integers(PrimitiveArray),
    Scalars(Vec<Scalar>),
}

impl Keys {
    pub fn collect(expr: &BoundExpression, sets: &mut Vec<Self>) {
        if let Some(keys) = Self::new(expr) {
            sets.push(keys);
        } else {
            for child in expr.children() {
                Self::collect(child, sets)
            }
        }
    }

    // BoundExpression clones share their child vector. Comparing expressions
    // structurally would compare every literal again.
    pub fn matches(&self, expr: &BoundExpression) -> bool {
        std::ptr::eq(self.expr.children(), expr.children())
    }

    fn new(expr: &BoundExpression) -> Option<Self> {
        let (mode, j) = expr
            .as_opt::<InList>()
            .map(|m| (m, 1))
            .or_else(|| expr.as_opt::<ListContains>().map(|m| (m, 0)))?;
        let mode = mode.float_order();
        let list = expr
            .child(j)
            .as_opt::<Literal>()
            .or_else(|| expr.child(j).as_opt::<PreparedSet>().map(|s| s.list()))?
            .as_list_opt()?;
        let raw = list.element_values()?;
        let dtype = list.element_dtype();
        let mut nan = false;
        let values = if let DType::Primitive(p, _) = dtype
            && p.is_int()
        {
            match_each_integer_ptype!(*p, |I| {
                let mut v = Vec::with_capacity(raw.len());
                for x in raw.iter().flatten() {
                    v.push(x.as_primitive().cast::<I>().ok()?);
                }
                v.sort_unstable();
                v.dedup();
                Values::Integers(PrimitiveArray::from_iter(v))
            })
        } else {
            // Nested float normalization can change lexicographic order.
            // Leave types without a compatible total order to the exact test.
            if !ordered(dtype, mode) {
                return None;
            }
            let mut v = list.elements()?;
            v.retain(|x| {
                let is_nan = x.as_primitive_opt().is_some_and(|p| p.is_nan());
                nan |= is_nan;
                !x.is_null() && !is_nan
            });
            v.sort_unstable_by(|a, b| cmp(a, b, mode));
            v.dedup_by(|a, b| cmp(a, b, mode).is_eq());
            Values::Scalars(v)
        };
        Some(Self {
            expr: expr.clone(),
            values,
            mode,
            nan,
            null: j == 1 && raw.iter().any(Option::is_none),
            empty: raw.is_empty(),
        })
    }

    fn overlap(&self, d: &Domain) -> Range<usize> {
        match &self.values {
            Values::Integers(a) => match_each_integer_ptype!(a.ptype(), |I| {
                let v = a.as_slice::<I>();
                let key = |s: &Scalar| s.as_primitive().typed_value::<I>().unwrap();
                let lo = d.lo.as_ref().map(key);
                let hi = d.hi.as_ref().map(key);
                let start = lo.map_or(0, |x| v.partition_point(|k| *k < x));
                let end = hi.map_or(v.len(), |x| v.partition_point(|k| *k <= x));
                start..end
            }),
            Values::Scalars(v) => {
                let start =
                    d.lo.as_ref()
                        .map_or(0, |x| v.partition_point(|k| cmp(k, x, self.mode).is_lt()));
                let end = d.hi.as_ref().map_or(v.len(), |x| {
                    v.partition_point(|k| !cmp(k, x, self.mode).is_gt())
                });
                start..end
            }
        }
    }

    pub fn truth(&self, d: &Domain) -> Truth {
        let miss = if self.null { Truth::NULL } else { Truth::NO };
        let mut t = Truth::EMPTY;
        if d.kinds & NULL != 0 {
            t = if self.empty && self.expr.is::<ListContains>() {
                Truth::NO
            } else {
                Truth::NULL
            };
        }
        if d.kinds & NAN != 0 {
            t = t.union(match (self.nan, self.mode) {
                (false, _) | (_, FloatOrder::Ieee754) => miss,
                (_, FloatOrder::Canonical) => Truth::YES,
                _ => Truth::YES.union(miss),
            });
        }
        if d.kinds & VALUE != 0 {
            let hit = !self.overlap(d).is_empty();
            let point =
                d.lo.as_ref()
                    .zip(d.hi.as_ref())
                    .is_some_and(|(a, b)| cmp(a, b, self.mode).is_eq());
            if hit {
                t = t.union(Truth::YES)
            }
            if !hit || !point {
                t = t.union(miss)
            }
        }
        t
    }
}

fn ordered(dtype: &DType, mode: FloatOrder) -> bool {
    match dtype {
        DType::Struct(fields, _) => fields
            .fields()
            .all(|f| (mode == FloatOrder::TotalOrder || !f.is_float()) && ordered(&f, mode)),
        DType::Primitive(..)
        | DType::Decimal(..)
        | DType::Utf8(_)
        | DType::Binary(_)
        | DType::Bool(_) => true,
        _ => false,
    }
}

fn cmp(a: &Scalar, b: &Scalar, mode: FloatOrder) -> Ordering {
    if mode != FloatOrder::TotalOrder
        && a.dtype().is_float()
        && a.is_zero() == Some(true)
        && b.is_zero() == Some(true)
    {
        Ordering::Equal
    } else {
        a.partial_cmp(b).expect("one ordered element type")
    }
}
