//! Metadata may enclose the data without identifying either extremum.
//! A bound has no aggregate function and cannot enter a scan's output slots.

#[cfg(test)]
mod tests;

use std::borrow::Borrow;
use vortex_array::aggregate_fn::fns::{count::Count, nan_count::NanCount};

use vortex_array::aggregate_fn::fns::{max::Max, min::Min, null_count::NullCount};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::traits::extract_pure_field_path;
use super::{
    AggRequest, AggregateFnRef, AggregateFnVTable, AggregateFnVTableExt, BoundExpression,
    FieldMaskOps, FieldOrdinal, NumericalAggregateOpts, ZoneBounds,
};
use crate::compile::ZoneStats;

/// Inclusive lower or upper bound on every non-null, non-NaN value.
/// A truncated string or a widened signed zero can satisfy this request.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ValueBound {
    pub input: BoundExpression,
    pub upper: bool,
}

impl ValueBound {
    /// Bind to the same physical input as an aggregate on this column.
    pub fn top_field(dtype: &DType, field: FieldOrdinal, upper: bool) -> VortexResult<Self> {
        Ok(Self {
            input: field.bind_input(dtype)?,
            upper,
        })
    }

    // Combining lower bounds takes their minimum, upper bounds their maximum.
    // Only the merge law is shared with exact extrema.
    pub(super) fn merge_function(&self) -> AggregateFnRef {
        let opts = NumericalAggregateOpts::skip_nans();
        if self.upper {
            Max.bind(opts)
        } else {
            Min.bind(opts)
        }
    }

    #[must_use]
    pub fn from_zone_stats(&self, stats: &ZoneStats, rows: u64) -> Option<Scalar> {
        extract_pure_field_path(&self.input)?;
        let dtype = self.input.dtype();
        if stats.null_count == Some(rows) {
            return Some(Scalar::null(dtype.as_nullable()));
        }
        let bound = if self.upper {
            stats.upper_bound()?.into_scalar()
        } else {
            stats.min.clone()?
        };
        if bound.is_null()
            || !bound.dtype().eq_ignore_nullability(dtype)
            || ZoneStats::is_nan_scalar(&bound)
        {
            return None;
        }
        let value = if self.upper {
            ZoneStats::widen_max_zero(&bound)
        } else {
            ZoneStats::widen_min_zero(&bound)
        };
        Some(value.into_nullable())
    }
}

/// One question in a mixed zone table or a ranking request. Only the
/// exact variant can be submitted to an aggregate accumulator.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum MetadataRequest {
    Exact(AggRequest),
    Bound(ValueBound),
}

impl MetadataRequest {
    /// Ask for an exact aggregate on a top-level column.
    pub fn top_field(
        dtype: &DType,
        field: FieldOrdinal,
        func: AggregateFnRef,
    ) -> VortexResult<Self> {
        AggRequest::top_field(dtype, field, func).map(Self::Exact)
    }

    #[must_use]
    pub fn input(&self) -> Option<&BoundExpression> {
        match self {
            Self::Exact(request) => request.input.as_ref(),
            Self::Bound(bound) => Some(&bound.input),
        }
    }

    #[must_use]
    pub fn return_dtype(&self) -> Option<DType> {
        match self {
            Self::Exact(request) => request.return_dtype(),
            Self::Bound(bound) => bound.merge_function().return_dtype(bound.input.dtype()),
        }
    }

    #[must_use]
    pub fn is<F: AggregateFnVTable>(&self) -> bool {
        matches!(self, Self::Exact(req) if req.func.is::<F>())
    }

    #[must_use]
    pub fn as_opt<F: AggregateFnVTable>(&self) -> Option<&F::Options> {
        match self {
            Self::Exact(req) => req.func.as_opt::<F>(),
            Self::Bound(_) => None,
        }
    }

    #[must_use]
    pub fn physical_field(&self, physical: &DType) -> Option<FieldOrdinal> {
        FieldMaskOps::physical_field(self.input()?, physical)
    }

    /// After validating a physical field mapping, ask the same question
    /// against the decoded field as a standalone column.
    #[must_use]
    pub fn on_field(&self) -> Option<Self> {
        let root = BoundExpression::new_root(self.input()?.dtype().clone());
        Some(match self {
            Self::Exact(req) => Self::Exact(AggRequest::expr(root, req.func.clone())),
            Self::Bound(req) => Self::Bound(ValueBound {
                input: root,
                upper: req.upper,
            }),
        })
    }

    /// Resolve a nonempty batch against one physical column.
    #[must_use]
    pub fn shared_physical_field(requests: &[Self], physical: &DType) -> Option<FieldOrdinal> {
        let (first, rest) = requests.split_first()?;
        let col = first.physical_field(physical)?;
        rest.iter()
            .all(|r| r.physical_field(physical) == Some(col))
            .then_some(col)
    }

    /// Whether a question compares non-null extrema rather than counting rows.
    #[must_use]
    pub fn compares_extrema(&self) -> bool {
        matches!(self, Self::Bound(_)) || self.is::<Min>() || self.is::<Max>()
    }

    /// Combine scalar statistics from disjoint groups for the same question.
    /// Formats decide which statistics they can supply. A missing answer
    /// invalidates the result, while a known null extremum contributes no value.
    /// This is separate from merging arbitrary aggregate accumulator states.
    pub fn combine_summaries(
        &self,
        answers: impl Iterator<Item = Option<Scalar>>,
    ) -> Option<Scalar> {
        let dtype = self.return_dtype()?;
        if self.compares_extrema() {
            // Use the requested aggregate's merge law, including its NaN
            // policy. Ordering two scalar values can silently lose a NaN.
            let mut answers = answers.peekable();
            if answers.peek().is_none() {
                return Some(Scalar::null(dtype.as_nullable()));
            }
            return super::questions::combine(self, answers);
        }
        if self.is::<NullCount>() || self.is::<Count>() || self.is::<NanCount>() {
            let mut total = 0_u64;
            for answer in answers {
                let count = answer?.as_primitive_opt()?.typed_value::<u64>()?;
                total = total.checked_add(count)?;
            }
            return Some(Scalar::primitive(total, dtype.nullability()));
        }
        None
    }

    /// Read a resident statistic with the guarantee requested by this question.
    #[must_use]
    pub fn metadata_partial(
        &self,
        stats: Option<&ZoneStats>,
        rows: u64,
        dtype: Option<&DType>,
    ) -> Option<Scalar> {
        match self {
            Self::Exact(req) => req.try_satisfy_from_zone_stats(stats, rows, dtype),
            Self::Bound(req) => {
                if dtype.is_some_and(|dt| !dt.eq_ignore_nullability(req.input.dtype())) {
                    return None;
                }
                req.from_zone_stats(stats?, rows)
            }
        }
    }

    /// Advisory scores keep ordinal order, duplicates and missing entries.
    pub fn zone_ranking_hints<S: Borrow<ZoneStats>>(
        &self,
        bounds: &ZoneBounds,
        zones: &[usize],
        stats: impl Fn(usize) -> Option<S>,
    ) -> Option<Vec<Option<Scalar>>> {
        if !matches!(self, Self::Bound(_)) && !self.is::<NullCount>() {
            return None;
        }
        extract_pure_field_path(self.input()?)?;
        Some(
            zones
                .iter()
                .map(|&z| {
                    let range = bounds.zone_row_range(z)?;
                    let rows = range.end.checked_sub(range.start)?;
                    self.metadata_partial(Some(stats(z)?.borrow()), rows, None)
                })
                .collect(),
        )
    }
}
