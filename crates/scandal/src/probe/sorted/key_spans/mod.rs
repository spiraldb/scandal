//! A sorted probe's per-zone key spans, asked of a plan as zone aggregates.
//!
//! Galloping past zones only needs valid bounds, so the questions are [`ValueBound`]s rather
//! than exact `Min`/`Max`: truncated string statistics and widened float zeros still answer.

use std::ops::Range;

use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::format::{ZoneAnswers, ZoneGrain};
use crate::kernel::{ProbeKey, SortOrder, ZoneKeySpan};
use crate::plan::{AggRequest, FieldId, LazyNode, Plan, ValueBound, ValueBoundOptions};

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
        let requests = Self::questions(plan.dtype(), key)?;
        let answers = plan.zone_aggregates(&requests, ZoneGrain::Finest)?;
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
        let requests = Self::questions(node.dtype(), key)?;
        let answers = node.zone_aggregates(&requests, ZoneGrain::Finest)?;
        Self::from_answers(&answers, order, ctx).ok().flatten()
    }

    /// The questions [`Self::from_answers`] reads: lower bound, upper bound, null count, and for
    /// float keys the `NaN` count, since bounds leave `NaN` out.
    fn questions(dtype: &DType, key: FieldId) -> Option<Vec<AggRequest>> {
        let ask = |func| AggRequest::top_field(dtype, key, func).ok();
        let mut requests = vec![
            ask(ValueBound.bind(ValueBoundOptions { upper: false }))?,
            ask(ValueBound.bind(ValueBoundOptions { upper: true }))?,
            ask(NullCount.bind(EmptyOptions))?,
        ];
        let is_float = requests[LOWER]
            .input
            .as_ref()
            .is_some_and(|input| input.dtype().is_float());
        if is_float {
            requests.push(ask(NanCount.bind(EmptyOptions))?);
        }
        Some(requests)
    }

    /// Spans from answers to [`Self::questions`], each zone's bounds put in `order`; `None` when
    /// a zone with non-null keys lacks either bound. A zone that may hold `NaN`, which no bound
    /// covers, has its span stretched to `NaN`.
    pub fn from_answers(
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
            if nulls == Some(rows) {
                spans.push((range, Self::NullOnly));
                continue;
            }
            let (Some(lo), Some(hi)) = (lo, hi) else {
                return Ok(None);
            };
            let (mut min, mut max) = match lo.cmp_order(&hi, order).is_gt() {
                true => (hi, lo),
                false => (lo, hi),
            };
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

impl<K: ProbeKey> ZoneKeySpan<K> {
    /// Whether a zone with this span may hold one of `keys`, sorted under `order`. Nulls count
    /// only under `IS NOT DISTINCT FROM` (`order.null_eq`), and then conservatively.
    #[must_use]
    pub fn may_hold_any(&self, keys: &[K], order: SortOrder) -> bool {
        match self {
            Self::NullOnly => order.null_eq,
            Self::Bounded {
                min,
                max,
                has_nulls,
            } => {
                if *has_nulls && order.null_eq {
                    return true;
                }
                let first = keys.partition_point(|key| key.cmp_order(min, order).is_lt());
                keys.get(first)
                    .is_some_and(|key| !key.cmp_order(max, order).is_gt())
            }
        }
    }
}

#[cfg(test)]
mod tests;
