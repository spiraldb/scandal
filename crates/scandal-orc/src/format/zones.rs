//! Plan-time aggregates from `RowIndex` statistics: per-stride zone tables, and whole-file answers
//! folded across strides.

use std::cmp::Ordering;
use std::ops::Range;

use scandal::format::{FileZone, FileZones, ZoneAnswers};
use scandal::plan::{AggRequest, FieldId, ValueBound};
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;

use super::OrcFileMetadata;
use crate::ORC_ROW_INDEX_STRIDE;

impl OrcFileMetadata {
    /// Each `RowIndex` stride's rows, in file order.
    pub(super) fn stride_windows(&self) -> impl Iterator<Item = Range<u64>> + '_ {
        (0..self.row_count.div_ceil(ORC_ROW_INDEX_STRIDE)).map(|stride| {
            let start = stride * ORC_ROW_INDEX_STRIDE;
            start..(start + ORC_ROW_INDEX_STRIDE).min(self.row_count)
        })
    }

    /// Column `col`'s strides as zones, with their sanitized statistics.
    fn column_zones(&self, col: FieldId) -> Option<FileZones> {
        let source = self.zones.get(col.0)?;
        let zones = self
            .stride_windows()
            .enumerate()
            .map(|(stride, window)| {
                Some(FileZone {
                    rows: window.end - window.start,
                    stats: source.stats(stride)?.clone(),
                    sorted_descending: None,
                })
            })
            .collect::<Option<_>>()?;
        Some(FileZones { zones, fine: false })
    }

    fn column_dtype(&self, col: FieldId) -> Option<DType> {
        Some(self.columns.get(col.0)?.dtype())
    }

    /// Answers `requests` over column `col` stride by stride.
    pub(super) fn answer_zones(
        &self,
        col: FieldId,
        requests: &[AggRequest],
    ) -> Option<ZoneAnswers> {
        let dtype = self.column_dtype(col)?;
        self.column_zones(col)?.answer(requests, &dtype).ok()
    }

    /// Answers `request` for the whole file by folding its per-stride answers, or `None` when
    /// some stride cannot answer it.
    pub(super) fn summarize_from_strides(&self, request: &AggRequest) -> Option<Scalar> {
        if request.is_row_count() {
            return request.try_satisfy_from_zone_stats(None, self.row_count, None);
        }
        let fold = Fold::of(request)?;
        let col = request.top_field_id()?;
        let dtype = self.column_dtype(col)?;
        let answers = self
            .column_zones(col)?
            .zones
            .into_iter()
            // An all-null stride holds no value to bound, whatever its statistics prove.
            .filter(|zone| {
                !matches!(fold, Fold::Extremum(_)) || zone.stats.null_count != Some(zone.rows)
            })
            .map(|zone| zone.answer(request, &dtype));
        fold.apply(answers, &request.return_dtype()?)
    }
}

/// How per-stride answers merge into one whole-file answer.
#[derive(Clone, Copy)]
enum Fold {
    /// Keep the non-null answer ordering `Less` (lower bounds) or `Greater` (upper bounds).
    Extremum(Ordering),
    /// Add the counts.
    Sum,
}

impl Fold {
    fn of(request: &AggRequest) -> Option<Self> {
        let func = &request.func;
        if func.is::<Min>() {
            Some(Self::Extremum(Ordering::Less))
        } else if func.is::<Max>() {
            Some(Self::Extremum(Ordering::Greater))
        } else if let Some(opts) = func.as_opt::<ValueBound>() {
            Some(Self::Extremum(if opts.upper {
                Ordering::Greater
            } else {
                Ordering::Less
            }))
        } else if func.is::<NullCount>() || func.is::<NanCount>() || func.is::<Count>() {
            Some(Self::Sum)
        } else {
            None
        }
    }

    fn apply(self, answers: impl Iterator<Item = Option<Scalar>>, dtype: &DType) -> Option<Scalar> {
        match self {
            Self::Extremum(keep) => {
                let mut best: Option<Scalar> = None;
                for answer in answers {
                    let answer = answer?;
                    // An all-null stride answers null and bounds nothing.
                    if answer.is_null() {
                        continue;
                    }
                    best = match best {
                        Some(cur) if answer.partial_cmp(&cur)? != keep => Some(cur),
                        _ => Some(answer),
                    };
                }
                match best {
                    Some(best) => best.cast(&dtype.as_nullable()).ok(),
                    None => Some(Scalar::null(dtype.as_nullable())),
                }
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
