//! Physical runs and per-zone bounds for sorted probes and merges.
//!
//! Galloping past zones only needs valid bounds, so the questions are [`ValueBound`]s rather
//! than exact `Min`/`Max`: truncated string statistics and widened float zeros still answer.

mod read_plan;

#[cfg(feature = "merge")]
pub(crate) use read_plan::KeySpanInputs;
pub use read_plan::KeySpanReadPlan;
pub(crate) use read_plan::PendingKeySpanReads;

use std::ops::Range;
use std::sync::Arc;

use vortex_array::aggregate_fn::fns::{
    max::Max, min::Min, nan_count::NanCount, null_count::NullCount,
};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use crate::compile::ZoneStats;
use crate::format::ZoneAnswers;
use crate::kernel::{CompositeKeySpec, ProbeKey, RowKey, SortDirection, SortOrder, ZoneKeySpan};
use crate::plan::{
    BoundExpression, FieldOrdinal, IoContext, MetadataRequest, NumericalAggregateOpts,
    PartitionSequence, Plan, ValueBound, ZoneSource, ZoneStatRequest,
};

/// Index of each question in the request list.
const LOWER: usize = 0;
const UPPER: usize = 1;
const NULLS: usize = 2;
/// Asked only of float keys.
const NANS: usize = 3;

/// A sorted physical plan with optional file-relative key bounds.
pub type OrderedRun<K> = (Arc<Plan>, Option<ZoneKeySpans<K>>);

impl CompositeKeySpec {
    /// Encoded bytes incorporate direction. Null and NaN semantics still
    /// come from the leading field.
    pub(crate) fn encoded_order(&self) -> SortOrder {
        SortOrder {
            direction: SortDirection::Ascending,
            ..self.leading().order
        }
    }
}

/// Zone key spans over a plan's rows, in plan order.
pub type ZoneKeySpans<K> = Vec<(Range<u64>, ZoneKeySpan<K>)>;

impl<K: ProbeKey> ZoneKeySpan<K> {
    /// Reads key spans for `plan` on column `key` via `ZoneSource::bind_zone_stats` + `IoContext`.
    pub fn read_for_plan<'a>(
        plan: &'a Plan,
        key: FieldOrdinal,
        order: SortOrder,
        io: &'a mut IoContext<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> futures::future::BoxFuture<'a, VortexResult<Option<ZoneKeySpans<K>>>> {
        Box::pin(async move {
            let Some(rows) = plan.row_domain().exact_rows() else {
                return Ok(None);
            };
            match plan {
                Plan::Empty { .. } => Ok(Some(Vec::new())),
                Plan::Struct { fields, .. } => {
                    let Some(req) = KeySpanRequest::new(plan.dtype(), key) else {
                        return Ok(None);
                    };
                    let Some(expr) = req.questions()[LOWER].input() else {
                        return Ok(None);
                    };
                    let Some(col_source) = fields.field_zones(expr, rows) else {
                        return Ok(None);
                    };
                    let Some(field_dtype) = plan
                        .dtype()
                        .as_struct_fields_opt()
                        .and_then(|s| s.field_by_index(key.0))
                    else {
                        return Ok(None);
                    };
                    let input = BoundExpression::new_root(field_dtype);
                    Self::read_from_source(col_source.as_ref(), &input, rows, order, io, ctx).await
                }
                Plan::Indexed { data, .. } => Self::read_for_plan(data, key, order, io, ctx).await,
                Plan::Visibility {
                    data,
                    visibility: crate::plan::RowVisibility::Deferred(_),
                } if data.row_domain().exact_rows() == Some(rows) => {
                    Self::read_for_plan(data, key, order, io, ctx).await
                }
                Plan::Zoned { data, zones } => {
                    if let Some(inner) = Self::read_for_plan(data, key, order, io, ctx).await? {
                        return Ok(Some(inner));
                    }
                    let Some(source) = zones.partition(data) else {
                        return Ok(None);
                    };
                    let Some(req) = KeySpanRequest::new(plan.dtype(), key) else {
                        return Ok(None);
                    };
                    let Some(input) = req.questions()[LOWER].input() else {
                        return Ok(None);
                    };
                    Self::read_from_source(source.as_ref(), input, rows, order, io, ctx).await
                }
                Plan::Concat(PartitionSequence::Stored(children)) => {
                    let mut out = Vec::new();
                    let mut start = 0_u64;
                    for child in children {
                        let Some(child_rows) = child.row_domain().exact_rows() else {
                            return Ok(None);
                        };
                        if child_rows != 0 {
                            let Some(spans) =
                                Self::read_for_plan(child, key, order, io, ctx).await?
                            else {
                                return Ok(None);
                            };
                            out.extend(
                                spans
                                    .into_iter()
                                    .map(|(r, s)| ((r.start + start)..(r.end + start), s)),
                            );
                        }
                        start += child_rows;
                    }
                    if start != rows {
                        return Ok(None);
                    }
                    Ok(Some(out))
                }
                Plan::Concat(PartitionSequence::OnDemand(source)) => {
                    let mut out = Vec::new();
                    let mut start = 0_u64;
                    for idx in 0..source.partition_count() {
                        let child = source.partition_plan(idx, None)?;
                        let Some(child_rows) = child.row_domain().exact_rows() else {
                            return Ok(None);
                        };
                        if child_rows != 0 {
                            let Some(spans) =
                                Self::read_for_plan(&child, key, order, io, ctx).await?
                            else {
                                return Ok(None);
                            };
                            out.extend(
                                spans
                                    .into_iter()
                                    .map(|(r, s)| ((r.start + start)..(r.end + start), s)),
                            );
                        }
                        start += child_rows;
                    }
                    if start != rows {
                        return Ok(None);
                    }
                    Ok(Some(out))
                }
                _ => Ok(None),
            }
        })
    }

    async fn read_from_source(
        source: &dyn ZoneSource,
        input: &BoundExpression,
        rows: u64,
        order: SortOrder,
        io: &mut IoContext<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ZoneKeySpans<K>>> {
        let bounds = source.zone_bounds();
        let zone_row_counts: Vec<u64> = (0..)
            .map_while(|i| bounds.zone_row_range(i))
            .map(|r| r.end - r.start)
            .collect();
        if zone_row_counts.iter().sum::<u64>() != rows {
            return Ok(None);
        }
        let min_agg = Min.bind(NumericalAggregateOpts::default());
        let max_agg = Max.bind(NumericalAggregateOpts::default());
        let null_agg = NullCount.bind(EmptyOptions);
        let nan_agg = NanCount.bind(EmptyOptions);
        let count_dtype = DType::Primitive(PType::U64, Nullability::Nullable);
        let Some(min_dtype) = min_agg.return_dtype(input.dtype()) else {
            return Ok(None);
        };
        let Some(max_dtype) = max_agg.return_dtype(input.dtype()) else {
            return Ok(None);
        };
        let mut reqs = vec![
            ZoneStatRequest {
                input,
                agg: &min_agg,
                stat_dtype: &min_dtype,
            },
            ZoneStatRequest {
                input,
                agg: &max_agg,
                stat_dtype: &max_dtype,
            },
            ZoneStatRequest {
                input,
                agg: &null_agg,
                stat_dtype: &count_dtype,
            },
        ];
        if input.dtype().is_float() {
            reqs.push(ZoneStatRequest {
                input,
                agg: &nan_agg,
                stat_dtype: &count_dtype,
            });
        }
        let mut cols = source.bind_zone_stats(&reqs, io).await?;
        if cols.len() != reqs.len() || cols[..3].iter().any(Option::is_none) {
            return Ok(None);
        }
        if cols.len() > NANS && cols[NANS].is_none() {
            cols[NANS] = Some(
                ConstantArray::new(Scalar::null(count_dtype), zone_row_counts.len()).into_array(),
            );
        }
        let columns: Vec<_> = cols.into_iter().flatten().collect();
        let answers = ZoneAnswers {
            zone_row_counts: zone_row_counts.into(),
            columns,
            fine: !source.requires_fine_zones(),
        };
        Self::from_answers(&answers, order, ctx)
    }

    /// Builds key spans from a sequence of `(row_count, ZoneStats)` for a column of `dtype`.
    pub fn from_zone_stats(
        zones: &[(u64, ZoneStats)],
        dtype: &DType,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ZoneKeySpans<K>>> {
        let count_dtype = DType::Primitive(PType::U64, Nullability::Nullable);
        let min_agg = Min.bind(NumericalAggregateOpts::default());
        let max_agg = Max.bind(NumericalAggregateOpts::default());
        let null_agg = NullCount.bind(EmptyOptions);
        let nan_agg = NanCount.bind(EmptyOptions);
        let Some(min_dtype) = min_agg.return_dtype(dtype) else {
            return Ok(None);
        };
        let Some(max_dtype) = max_agg.return_dtype(dtype) else {
            return Ok(None);
        };
        let zone_opts: Vec<Option<ZoneStats>> =
            zones.iter().map(|(_, s)| Some(s.clone())).collect();
        let mut ranges = Vec::with_capacity(zones.len());
        let mut acc = 0_u64;
        for (r, _) in zones {
            let end = acc + *r;
            ranges.push(acc..end);
            acc = end;
        }
        let bounds = crate::plan::ZoneBounds::Ragged(ranges.into());
        let Some(lo) =
            ZoneStats::bind_stat_array(&zone_opts, &bounds, dtype, &min_agg, &min_dtype)?
        else {
            return Ok(None);
        };
        let Some(hi) =
            ZoneStats::bind_stat_array(&zone_opts, &bounds, dtype, &max_agg, &max_dtype)?
        else {
            return Ok(None);
        };
        let Some(nulls) =
            ZoneStats::bind_stat_array(&zone_opts, &bounds, dtype, &null_agg, &count_dtype)?
        else {
            return Ok(None);
        };
        let mut columns = vec![lo, hi, nulls];
        if dtype.is_float() {
            let nans =
                ZoneStats::bind_stat_array(&zone_opts, &bounds, dtype, &nan_agg, &count_dtype)?
                    .unwrap_or_else(|| {
                        ConstantArray::new(Scalar::null(count_dtype.clone()), zones.len())
                            .into_array()
                    });
            columns.push(nans);
        }
        let zone_row_counts = zones.iter().map(|(r, _)| *r).collect();
        let answers = ZoneAnswers {
            zone_row_counts,
            columns,
            fine: true,
        };
        Self::from_answers(&answers, order, ctx)
    }
}

/// The questions and interpretation of one physical column's zone bounds.
/// Formats answer these questions in order. Validate each source before
/// translating its rows into a larger coordinate system.
pub struct KeySpanRequest(Vec<MetadataRequest>);

impl KeySpanRequest {
    /// Request both bounds and the counts of values the bounds exclude.
    #[must_use]
    pub fn new(dtype: &DType, key: FieldOrdinal) -> Option<Self> {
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
