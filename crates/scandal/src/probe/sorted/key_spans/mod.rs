//! A sorted probe's per-zone key spans, asked of a plan as zone aggregates.
//!
//! Galloping past zones only needs valid bounds, so the questions are [`ValueBound`]s rather
//! than exact `Min`/`Max`: truncated string statistics and widened float zeros still answer.

mod read_plan;

pub use read_plan::KeySpanReadPlan;
pub(crate) use read_plan::PendingKeySpanReads;

use std::ops::Range;

use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::format::{ZoneAnswers, ZoneGrain};
use crate::kernel::{CompositeKeySpec, ProbeKey, RowKey, SortDirection, SortOrder, ZoneKeySpan};
use crate::plan::{FieldId, LazyNode, MetadataRequest, Plan, ValueBound};

/// Index of each question in the request list.
const LOWER: usize = 0;
const UPPER: usize = 1;
const NULLS: usize = 2;
/// Asked only of float keys.
const NANS: usize = 3;

/// Zone key spans over a plan's rows, in plan order.
pub type ZoneKeySpans<K> = Vec<(Range<u64>, ZoneKeySpan<K>)>;

impl<K: ProbeKey> ZoneKeySpan<K> {
    /// The key spans of `plan`'s finest zones on column `key`, or `None` when some zone cannot
    /// be bounded.
    #[must_use]
    pub fn for_plan(
        plan: &Plan,
        key: FieldId,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> Option<ZoneKeySpans<K>> {
        let request = KeySpanRequest::new(plan.dtype(), key)?;
        let answers = plan.zone_aggregates(request.questions(), ZoneGrain::Finest)?;
        Self::from_answers(&answers, order, ctx).ok().flatten()
    }

    /// The key spans of `node`'s finest zones on column `key`, from what the node holds, or
    /// `None` when some zone cannot be bounded.
    #[must_use]
    pub fn for_node(
        node: &dyn LazyNode,
        key: FieldId,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> Option<ZoneKeySpans<K>> {
        if !node.has_exact_physical_rows() {
            return None;
        }
        let request = KeySpanRequest::new(node.dtype(), key)?;
        let answers = node.zone_aggregates(request.questions(), ZoneGrain::Finest)?;
        request
            .resolve(&answers, node.estimated_physical_rows(), order, ctx)
            .ok()
            .flatten()
    }
}

/// The questions and interpretation of one physical column's zone bounds.
/// Formats answer these questions in order. Validate each source before
/// translating its rows into a larger coordinate system.
pub struct KeySpanRequest(Vec<MetadataRequest>);

impl KeySpanRequest {
    /// Request both bounds and the counts of values the bounds exclude.
    #[must_use]
    pub fn new(dtype: &DType, key: FieldId) -> Option<Self> {
        let ask = |func| MetadataRequest::top_field(dtype, key, func).ok();
        let mut requests = vec![
            MetadataRequest::Bound(ValueBound::top_field(dtype, key, false).ok()?),
            MetadataRequest::Bound(ValueBound::top_field(dtype, key, true).ok()?),
            ask(NullCount.bind(EmptyOptions))?,
        ];
        let is_float = requests[LOWER]
            .input()
            .is_some_and(|input| input.dtype().is_float());
        if is_float {
            requests.push(ask(NanCount.bind(EmptyOptions))?);
        }
        Some(Self(requests))
    }

    #[must_use]
    pub fn questions(&self) -> &[MetadataRequest] {
        &self.0
    }

    /// Scalar sort order puts all NaNs together, so a possible NaN can
    /// conservatively extend the numeric interval.
    pub fn resolve<K: ProbeKey>(
        &self,
        answers: &ZoneAnswers,
        physical_rows: u64,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ZoneKeySpans<K>>> {
        if !answers.covers(self.questions(), physical_rows) {
            return Ok(None);
        }
        ZoneKeySpan::from_answers(answers, order, ctx)
    }

    /// Encode both bound columns in batches using the same leading field
    /// as the data. A NaN payload can sort on either side of finite values
    /// in vortex-row. Finite bounds then prove no composite interval.
    pub fn resolve_prefix(
        &self,
        answers: &ZoneAnswers,
        physical_rows: u64,
        spec: &CompositeKeySpec,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ZoneKeySpans<RowKey>>> {
        if !answers.covers(self.questions(), physical_rows) {
            return Ok(None);
        }
        if self.0.len() > NANS && answers.counts(NANS, ctx)?.iter().any(|&n| n != Some(0)) {
            return Ok(None);
        }
        let leading = spec.leading();
        let encoder = CompositeKeySpec::single(leading.field, leading.order);
        let encode = |index, ctx: &mut ExecutionCtx| {
            let column = answers.column(index)?;
            let valid = column.validity()?.execute_mask(column.len(), ctx)?;
            let keys = encoder.encode_columns(std::slice::from_ref(column), ctx)?;
            VortexResult::Ok((keys, valid))
        };
        let (lo, valid_lo) = encode(LOWER, ctx)?;
        let (hi, valid_hi) = encode(UPPER, ctx)?;
        let nulls = answers.counts(NULLS, ctx)?;
        let mut spans = Vec::with_capacity(answers.zone_count());
        for (idx, range) in answers.row_ranges().enumerate() {
            let rows = answers.zone_row_counts[idx];
            let null_count = nulls[idx];
            if null_count == Some(rows) {
                spans.push((range, ZoneKeySpan::NullOnly));
                continue;
            }
            if null_count.is_some_and(|n| n > rows) || !valid_lo.value(idx) || !valid_hi.value(idx)
            {
                return Ok(None);
            }
            let (min, max) = match leading.order.direction {
                SortDirection::Ascending => (lo.key_at(idx), hi.key_at(idx)),
                SortDirection::Descending => (hi.key_at(idx), lo.key_at(idx)),
            };
            if min > max {
                return Ok(None);
            }
            spans.push((
                range,
                ZoneKeySpan::Bounded {
                    min,
                    max,
                    has_nulls: null_count != Some(0),
                },
            ));
        }
        Ok(Some(spans))
    }
}

impl<K: ProbeKey> ZoneKeySpan<K> {
    fn from_answers(
        answers: &ZoneAnswers,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ZoneKeySpans<K>>> {
        let lower = K::from_column(answers.column(LOWER)?, ctx)?;
        let upper = K::from_column(answers.column(UPPER)?, ctx)?;
        let nulls = answers.counts(NULLS, ctx)?;
        let nans = match answers.columns.len() > NANS {
            true => Some(answers.counts(NANS, ctx)?),
            false => None,
        };
        let nan = nans
            .is_some()
            .then(|| K::from_scalar(&Scalar::from(f64::NAN)))
            .flatten();
        let mut spans = Vec::with_capacity(answers.zone_count());
        let zones = answers
            .row_ranges()
            .zip(lower)
            .zip(upper)
            .zip(nulls)
            .enumerate();
        for (zone, (((range, lo), hi), nulls)) in zones {
            let rows = range.end - range.start;
            if rows == 0 {
                continue;
            }
            if nulls.is_some_and(|n| n > rows)
                || nans
                    .as_ref()
                    .and_then(|v| v[zone])
                    .is_some_and(|n| n > rows - nulls.unwrap_or(0))
            {
                return Ok(None);
            }
            if nulls == Some(rows) {
                spans.push((range, Self::NullOnly));
                continue;
            }
            let (Some(lo), Some(hi)) = (lo, hi) else {
                return Ok(None);
            };
            let (mut min, mut max) = match order.direction {
                SortDirection::Ascending => (lo, hi),
                SortDirection::Descending => (hi, lo),
            };
            if max.upper_before(&min, order) {
                return Ok(None);
            }
            if nans.as_ref().is_some_and(|nans| nans[zone] != Some(0)) {
                let Some(nan) = &nan else {
                    return Ok(None);
                };
                if nan.cmp_order(&min, order).is_lt() {
                    min = nan.clone();
                } else if nan.cmp_order(&max, order).is_gt() {
                    max = nan.clone();
                }
            }
            spans.push((
                range,
                Self::Bounded {
                    min,
                    max,
                    has_nulls: nulls != Some(0),
                },
            ));
        }
        Ok(Some(spans))
    }
}

#[cfg(test)]
mod tests;
