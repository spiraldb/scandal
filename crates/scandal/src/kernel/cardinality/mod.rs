//! Planning cardinality in live rows. These estimates never authorize pruning,
//! change a physical row domain or consume execution-time selectivity samples.

use rustc_hash::FxHashMap;

use vortex_array::dtype::DType;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_expr::Expression;
use vortex_functions::between::Between;

use crate::plan::{BooleanOperator, CompareOperator, FieldId};

/// Live rows in the relation exposed to a query optimizer. Only an exact
/// count can also be used as an upper bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cardinality {
    /// The complete relation has this many rows.
    Exact(u64),
    /// A planning estimate. Even a very selective filter can produce rows.
    Estimate(u64),
}

impl From<u64> for Cardinality {
    /// A host-supplied row hint carries no proof of exactness.
    fn from(rows: u64) -> Self {
        Self::Estimate(rows)
    }
}

impl Cardinality {
    /// The count or planning hint, including zero for an unknown extent.
    #[must_use]
    pub const fn rows(self) -> u64 {
        match self {
            Self::Exact(n) | Self::Estimate(n) => n,
        }
    }

    /// Only a count of the live relation can justify an exact answer.
    #[must_use]
    pub const fn exact_rows(self) -> Option<u64> {
        match self {
            Self::Exact(n) => Some(n),
            Self::Estimate(_) => None,
        }
    }

    /// Combine disjoint inputs. Overflow cannot yield an exact answer.
    #[must_use]
    pub fn concat(self, other: Self) -> Self {
        if let (Self::Exact(a), Self::Exact(b)) = (self, other)
            && let Some(n) = a.checked_add(b)
        {
            return Self::Exact(n);
        }
        Self::Estimate(self.rows().saturating_add(other.rows()))
    }

    /// Extrapolate a representative input without discovering siblings.
    /// A zero count of siblings supplied by a pathless host means one root.
    #[must_use]
    pub fn extrapolate(self, inputs: u64) -> Self {
        if inputs <= 1 {
            self
        } else {
            Self::Estimate(self.rows().max(1).saturating_mul(inputs))
        }
    }

    /// Estimate output from the static predicates owned by this scan. Omit
    /// predicates still costed by the host and dynamic execution-time hints.
    /// The lookup receives an ordinal in the full input schema, never the
    /// projected output. Only resident, relation-wide facts are appropriate.
    #[must_use]
    pub fn filtered<'a>(
        self,
        dtype: &DType,
        predicates: impl IntoIterator<Item = &'a Expression>,
        mut bounds: impl FnMut(FieldId) -> Option<(i64, i64)>,
    ) -> Self {
        let mut predicates = predicates.into_iter().peekable();
        if predicates.peek().is_none() || self == Self::Exact(0) {
            return self;
        }
        let rows = self.rows();
        let mut ranges = FxHashMap::default();
        let mut opaque = false;
        for predicate in predicates {
            collect(predicate, dtype, &mut ranges, &mut opaque);
        }

        // Without joint statistics, use the most selective marginal instead
        // of assuming independence. Apply one fallback to the entire group
        // of unknown predicates, regardless of how the host split the AND.
        let mut estimate = rows;
        for (field, range) in ranges {
            if let Some((lo, hi)) = bounds(field).filter(|(lo, hi)| lo <= hi) {
                estimate = estimate.min(range.estimate(rows, lo, hi));
            } else {
                opaque = true;
            }
        }
        if opaque {
            estimate = estimate.min(rows.div_ceil(5));
        }
        Self::Estimate(estimate.max(1))
    }
}

/// Inclusive endpoints widened so strict comparisons at either i64 limit
/// and the width of the complete signed domain are representable.
struct Range {
    lo: i128,
    hi: i128,
}

impl Range {
    fn estimate(&self, rows: u64, lo: i64, hi: i64) -> u64 {
        let lo = i128::from(lo);
        let hi = i128::from(hi);
        let width = (hi - lo + 1).unsigned_abs();
        let overlap = (self.hi.min(hi) - self.lo.max(lo) + 1)
            .max(0)
            .unsigned_abs();
        // Uniform over the covered interval. The integer span is not a
        // measured distinct count. A gap or a contradiction is not a proof.
        let count = (u128::from(rows) * overlap).div_ceil(width);
        u64::try_from(count).unwrap_or(rows)
    }
}

impl Default for Range {
    fn default() -> Self {
        Self {
            lo: i128::from(i64::MIN),
            hi: i128::from(i64::MAX),
        }
    }
}

fn collect(
    expr: &Expression,
    dtype: &DType,
    ranges: &mut FxHashMap<FieldId, Range>,
    opaque: &mut bool,
) {
    if expr.as_opt::<Boolean>() == Some(&BooleanOperator::And) {
        for child in expr.children() {
            collect(child, dtype, ranges, opaque);
        }
    } else if let Some((field, constraint)) = interval(expr, dtype) {
        let range = ranges.entry(field).or_default();
        range.lo = range.lo.max(constraint.lo);
        range.hi = range.hi.min(constraint.hi);
    } else {
        *opaque = true;
    }
}

fn interval(expr: &Expression, dtype: &DType) -> Option<(FieldId, Range)> {
    let column = |col: &Expression| {
        let name = col.as_opt::<GetItem>()?;
        let fields = dtype.as_struct_fields_opt()?;
        let index = fields.find(name)?;
        let field = fields.field_by_index(index)?;
        (col.children().first()?.is_root() && matches!(field, DType::Primitive(p, _) if p.is_int()))
            .then_some(FieldId(index))
    };
    let integer = |expr: &Expression| {
        let scalar = expr.as_opt::<Literal>()?;
        let p = scalar.as_primitive_opt()?;
        if !p.ptype().is_int() {
            return None;
        }
        p.as_opt::<i64>()?.map(i128::from)
    };
    if let Some(opts) = expr.as_opt::<Between>()
        && let [value, low, high] = expr.children()
    {
        return Some((
            column(value)?,
            Range {
                lo: integer(low)? + i128::from(opts.lower_strict.is_strict()),
                hi: integer(high)? - i128::from(opts.upper_strict.is_strict()),
            },
        ));
    }
    let cmp = expr.as_opt::<Compare>()?.operator();
    let [lhs, rhs] = expr.children() else {
        return None;
    };
    let (field, op, value) = if let Some(field) = column(lhs) {
        (field, cmp, integer(rhs)?)
    } else {
        (column(rhs)?, cmp.swap(), integer(lhs)?)
    };
    let mut range = Range::default();
    match op {
        CompareOperator::Eq => {
            range.lo = value;
            range.hi = value;
        }
        CompareOperator::Gt => range.lo = value + 1,
        CompareOperator::Gte => range.lo = value,
        CompareOperator::Lt => range.hi = value - 1,
        CompareOperator::Lte => range.hi = value,
        CompareOperator::NotEq => return None,
    }
    Some((field, range))
}

#[cfg(test)]
mod tests;
