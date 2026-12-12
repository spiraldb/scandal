//! Whole-file aggregates answered from the footer: row count, and a top-level column's `Min`,
//! `Max` and `NullCount` combined across every row group's statistics.

#[cfg(test)]
mod tests;

use std::cmp::Ordering;

use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use scandal::plan::AggRequest;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::scalar::Scalar;
use vortex_session::VortexSession;

use super::ParquetFile;
use super::zones::known_counts;
use crate::{ParquetSchemaMap, ParquetStatsExtractor};

impl ParquetFile {
    /// Answers `request` exactly from the footer, or `None` when any row group cannot.
    pub(super) fn summarize_from_footer(&self, request: &AggRequest) -> Option<Scalar> {
        if request.is_row_count() {
            return request.try_satisfy_from_zone_stats(None, self.row_count, None);
        }
        let combine = if request.func.is::<Min>() {
            Combine::Extremum(Ordering::Less)
        } else if request.func.is::<Max>() {
            Combine::Extremum(Ordering::Greater)
        } else if request.func.is::<NullCount>() {
            Combine::Sum
        } else {
            return None;
        };
        if self.metadata.num_row_groups() == 0 {
            return None;
        }
        let answers = ParquetStatsExtractor::group_summaries(
            &self.metadata,
            &self.schema_map,
            &self.session,
            request,
            self.metadata.row_groups().iter(),
        )?;
        combine.fold(answers, request.return_dtype()?)
    }
}

impl ParquetStatsExtractor {
    /// Physical group facts in request order. Only a whole-file request
    /// needs to visit every entry in the footer.
    pub(crate) fn group_summaries<'a>(
        metadata: &'a ParquetMetaData,
        schema: &'a ParquetSchemaMap,
        session: &VortexSession,
        request: &AggRequest,
        groups: impl ExactSizeIterator<Item = &'a RowGroupMetaData> + Clone,
    ) -> Option<impl Iterator<Item = Option<Scalar>>> {
        let field = request.physical_field(schema.vortex_dtype())?;
        let dtype = schema
            .vortex_dtype()
            .as_struct_fields_opt()?
            .field_by_index(field.0)?;
        let zones =
            Self::selected_group_stats(metadata, schema, field, session, groups.clone()).ok()??;
        Some(groups.zip(zones).map(move |(group, stats)| {
            let rows = u64::try_from(group.num_rows()).ok()?;
            let stats = known_counts(stats.ok()?, &dtype);
            request.try_satisfy_from_zone_stats(Some(&stats), rows, Some(&dtype))
        }))
    }
}

/// How per-row-group answers merge into one whole-file answer.
#[derive(Clone, Copy)]
enum Combine {
    /// Keep the non-null answer ordering `Less` (min) or `Greater` (max) against the others.
    Extremum(Ordering),
    /// Add the counts.
    Sum,
}

impl Combine {
    fn fold(
        self,
        answers: impl Iterator<Item = Option<Scalar>>,
        dtype: vortex_array::dtype::DType,
    ) -> Option<Scalar> {
        match self {
            Self::Extremum(keep) => {
                let mut best: Option<Scalar> = None;
                for answer in answers {
                    let answer = answer?;
                    // An all-null row group answers null and bounds nothing.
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
