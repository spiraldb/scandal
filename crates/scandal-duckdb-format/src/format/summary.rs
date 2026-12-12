//! Whole-table aggregates answered from `BaseStatistics`: the live row count, and a top-level
//! column's `Min`, `Max`, `NullCount`, `Count` and [`ValueBound`]s folded across its zones.

use std::cmp::Ordering;

use scandal::plan::{AggRequest, ValueBound};
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;

use super::DuckDbFile;

impl DuckDbFile {
    /// Answers `request` from statistics, or `None` when any zone cannot.
    pub(super) fn summarize_from_statistics(&self, request: &AggRequest) -> Option<Scalar> {
        if request.is_row_count() {
            return request.try_satisfy_from_zone_stats(None, self.live_rows, None);
        }
        let func = &request.func;
        let combine = if func.is::<Min>() {
            Combine::Extremum(Ordering::Less)
        } else if func.is::<Max>() {
            Combine::Extremum(Ordering::Greater)
        } else if let Some(opts) = func.as_opt::<ValueBound>() {
            Combine::Extremum(if opts.upper {
                Ordering::Greater
            } else {
                Ordering::Less
            })
        } else if func.is::<NullCount>() || func.is::<Count>() {
            Combine::Sum
        } else {
            return None;
        };
        let col = request.physical_field(&self.table.struct_dtype)?;
        let dtype = self.column_dtype(col)?;
        let zones = self.row_group_zones(col)?;
        let answers = zones.iter().map(|zone| zone.answer(request, dtype));
        combine.fold(answers, request.return_dtype()?)
    }
}

/// How per-zone answers merge into one whole-table answer.
#[derive(Clone, Copy)]
enum Combine {
    /// Keep the non-null answer ordering `Less` (min) or `Greater` (max) against the others.
    Extremum(Ordering),
    /// Add the counts.
    Sum,
}

impl Combine {
    fn fold(self, answers: impl Iterator<Item = Option<Scalar>>, dtype: DType) -> Option<Scalar> {
        match self {
            Self::Extremum(keep) => {
                let mut best: Option<Scalar> = None;
                for answer in answers {
                    let answer = answer?;
                    // An all-null zone answers null and bounds nothing.
                    if answer.is_null() {
                        continue;
                    }
                    best = match best {
                        Some(cur) if answer.partial_cmp(&cur)? != keep => Some(cur),
                        _ => Some(answer),
                    };
                }
                Some(best.unwrap_or_else(|| Scalar::null(dtype.as_nullable())))
            }
            Self::Sum => {
                let mut total = 0_u64;
                for answer in answers {
                    let n = answer?.as_primitive_opt()?.typed_value::<u64>()?;
                    total = total.checked_add(n)?;
                }
                Some(Scalar::primitive(total, dtype.nullability()))
            }
        }
    }
}
