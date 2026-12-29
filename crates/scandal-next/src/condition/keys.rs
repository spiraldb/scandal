//! The ordered projection of a constant set. A snapshot owns both the
//! expression (including its lazy exact lookup) and this search order.
use std::cmp::Ordering;
use std::ops::Range;
use std::sync::atomic::AtomicU64;

use crate::kernel::ZoneGallop;

mod decoded;
mod intervals;
#[cfg(test)]
mod tests;
pub(crate) use intervals::Search;

use crate::condition::membership::LiteralSet;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::match_each_integer_ptype;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::FloatOrder;
use vortex_array::validity::Validity;
use vortex_functions::list_contains::ListContains;

use super::domain::{Domain, NAN, NULL, VALUE};
use super::truth::Truth;

pub(super) struct Keys {
    expr: BoundExpression,
    values: Values,
    mode: FloatOrder,
    null: bool,
    nan: bool,
    empty: bool,
    prices: [AtomicU64; 2],
    materialize: [AtomicU64; 2],
    entries: usize,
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

    pub(super) fn new(expr: &BoundExpression) -> Option<Self> {
        let LiteralSet {
            mode, list, sql, ..
        } = LiteralSet::get(expr)?;
        let list = list.as_list_opt()?;
        let raw = list.element_values()?;
        let dtype = list.element_dtype();
        let mut nan = false;
        let null;
        let values = if let DType::Primitive(p, _) = dtype
            && p.is_int()
        {
            match_each_integer_ptype!(*p, |I| {
                let mut v = Vec::with_capacity(raw.len());
                for x in raw.iter().flatten() {
                    v.push(x.as_primitive().cast::<I>().ok()?);
                }
                null = v.len() != raw.len();
                v.sort_unstable();
                v.dedup();
                Values::Integers(PrimitiveArray::new(
                    vortex_buffer::Buffer::from(v),
                    Validity::NonNullable,
                ))
            })
        } else {
            // Nested float normalization can change lexicographic order.
            // Leave types without a compatible total order to the exact test.
            if !ordered(dtype, mode) {
                return None;
            }
            null = raw.iter().any(Option::is_none);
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
            null: sql && null,
            empty: raw.is_empty(),
            prices: Default::default(),
            materialize: Default::default(),
            entries: raw.len(),
        })
    }

    /// The same non-null keys used by ordered search, in planning coordinates.
    pub(super) fn coordinates(
        &self,
        domain: &Domain,
        mut scalar: impl FnMut(&Scalar) -> Option<i128>,
    ) -> Option<Vec<i128>> {
        // NaNs have no ordered coordinate. Preserve the unknown share if
        // the host's comparison can match one.
        if self.nan && self.mode != FloatOrder::Ieee754 && domain.kinds & NAN != 0 {
            return None;
        }
        match &self.values {
            Values::Integers(a) => match_each_integer_ptype!(a.ptype(), |I| {
                Some(a.as_slice::<I>().iter().copied().map(i128::from).collect())
            }),
            Values::Scalars(v) => v[self.overlap(domain, 0..v.len(), false)]
                .iter()
                .map(&mut scalar)
                .collect(),
        }
    }

    fn len(&self) -> usize {
        match &self.values {
            Values::Integers(a) => a.len(),
            Values::Scalars(v) => v.len(),
        }
    }

    fn compare(&self, i: usize, x: &Scalar) -> Ordering {
        match &self.values {
            Values::Integers(a) => match_each_integer_ptype!(a.ptype(), |I| {
                a.as_slice::<I>()[i].cmp(&x.as_primitive().typed_value::<I>().unwrap())
            }),
            Values::Scalars(v) => cmp(&v[i], x, self.mode),
        }
    }

    fn overlap(&self, d: &Domain, range: Range<usize>, advancing: bool) -> Range<usize> {
        let seek = |start, x: &Scalar, inclusive| {
            let before = |i| {
                let cmp = self.compare(i, x);
                cmp.is_lt() || inclusive && cmp.is_eq()
            };
            if advancing {
                ZoneGallop::partition_point_from(start, range.end, before)
            } else {
                ZoneGallop::partition_point(start, range.end, before)
            }
        };
        let lo =
            d.lo.as_ref()
                .map_or(range.start, |x| seek(range.start, x, false));
        let hi = d.hi.as_ref().map_or(range.end, |x| seek(lo, x, true));
        lo..hi
    }

    /// SQL outcomes for the whole input and for its non-null keys. A
    /// NULL list element can turn a miss on a non-null key into NULL.
    pub fn truth(&self, d: &Domain) -> (Truth, Truth) {
        self.outcome(
            d,
            d.kinds & VALUE != 0 && !self.overlap(d, 0..self.len(), false).is_empty(),
        )
    }

    fn outcome(&self, d: &Domain, hit: bool) -> (Truth, Truth) {
        let miss = if self.null { Truth::NULL } else { Truth::NO };
        let mut t = Truth::EMPTY;
        if d.kinds & NAN != 0 {
            t = t.union(match (self.nan, self.mode) {
                (false, _) | (_, FloatOrder::Ieee754) => miss,
                (_, FloatOrder::Canonical) => Truth::YES,
                _ => Truth::YES.union(miss),
            });
        }
        if d.kinds & VALUE != 0 {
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
        let nulls = if d.kinds & NULL == 0 {
            Truth::EMPTY
        } else if self.empty && self.expr.is::<ListContains>() {
            Truth::NO
        } else {
            Truth::NULL
        };
        (t.union(nulls), t)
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
        DType::Extension(ext) => matches!(
            ext.id().as_ref(),
            "vortex.date" | "vortex.time" | "vortex.timestamp"
        ),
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
