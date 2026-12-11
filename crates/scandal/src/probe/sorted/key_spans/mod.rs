//! A sorted probe's per-zone key spans, asked of a file as zone aggregates.
//!
//! Galloping past zones only needs valid bounds, so the questions are [`ValueBound`]s rather
//! than exact `Min`/`Max`: truncated string statistics and widened float zeros still answer.

use std::ops::Range;

use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
use vortex_array::scalar::Scalar;

use crate::format::{FileMetadata, ZoneAnswers, ZoneGrain};
use crate::kernel::{ProbeKey, SortOrder, ZoneKeySpan};
use crate::plan::{AggRequest, FieldId, ValueBound, ValueBoundOptions};

/// Index of each question in the request list.
const LOWER: usize = 0;
const UPPER: usize = 1;
const NULLS: usize = 2;
/// Asked only of float keys.
const NANS: usize = 3;

/// Zone key spans over a file's rows, in file order.
pub type ZoneKeySpans<K> = Vec<(Range<u64>, ZoneKeySpan<K>)>;

impl<K: ProbeKey> ZoneKeySpan<K> {
    /// The key spans of `file`'s finest zones on column `key`, or `None` when some zone cannot
    /// be bounded.
    #[must_use]
    pub fn for_file(
        file: &dyn FileMetadata,
        key: FieldId,
        order: SortOrder,
    ) -> Option<ZoneKeySpans<K>> {
        let requests = Self::questions(file, key)?;
        let answers = file.zone_aggregates(&requests, ZoneGrain::Finest)?;
        Self::from_answers(&answers, order)
    }

    /// The questions [`Self::from_answers`] reads: lower bound, upper bound, null count, and for
    /// float keys the `NaN` count, since bounds leave `NaN` out.
    fn questions(file: &dyn FileMetadata, key: FieldId) -> Option<Vec<AggRequest>> {
        let ask = |func| AggRequest::top_field(file.dtype(), key, func).ok();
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
    /// a zone with non-null keys lacks either bound or may hold `NaN`, which no bound covers.
    #[must_use]
    pub fn from_answers(answers: &ZoneAnswers, order: SortOrder) -> Option<ZoneKeySpans<K>> {
        let mut start = 0_u64;
        let mut spans = Vec::with_capacity(answers.zones.len());
        for zone in &answers.zones {
            let end = start.saturating_add(zone.rows);
            if zone.rows > 0 {
                let value = |idx: usize| zone.values.get(idx).and_then(Option::as_ref);
                let nulls = value(NULLS).and_then(scalar_u64);
                let asked_nans = zone.values.len() > NANS;
                if asked_nans && value(NANS).and_then(scalar_u64) != Some(0) {
                    return None;
                }
                let span = if nulls == Some(zone.rows) {
                    Self::NullOnly
                } else {
                    let mut min = K::from_scalar(value(LOWER)?)?;
                    let mut max = K::from_scalar(value(UPPER)?)?;
                    if min.cmp_order(&max, order).is_gt() {
                        std::mem::swap(&mut min, &mut max);
                    }
                    Self::Bounded {
                        min,
                        max,
                        has_nulls: nulls != Some(0),
                    }
                };
                spans.push((start..end, span));
            }
            start = end;
        }
        Some(spans)
    }
}

fn scalar_u64(scalar: &Scalar) -> Option<u64> {
    scalar.as_primitive_opt()?.as_opt::<u64>().flatten()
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
