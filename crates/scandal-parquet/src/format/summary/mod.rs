//! Whole-file aggregate answers from row counts, column statistics and list level histograms.

mod list;

#[cfg(test)]
mod tests;

use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use scandal::compile::ZoneStats;
use scandal::plan::MetadataRequest;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_session::VortexSession;

use super::ParquetFile;
use crate::{ParquetSchemaMap, ParquetStatsExtractor};

fn known_counts(mut stats: ZoneStats, dtype: &DType) -> ZoneStats {
    if !dtype.is_nullable() {
        stats.null_count.get_or_insert(0);
    }
    if !dtype.is_float() {
        stats.nan_count.get_or_insert(0);
    }
    stats
}

impl ParquetFile {
    /// Answers `request` from the footer, or `None` when any row group cannot.
    pub(super) fn metadata_partial(&self, request: &MetadataRequest) -> Option<Scalar> {
        if request.input().is_none() {
            return request.metadata_partial(None, self.row_count, None);
        }
        if !request.compares_extrema()
            && !request.is::<NullCount>()
            && !request.is::<Count>()
            && !request.is::<NanCount>()
        {
            let MetadataRequest::Exact(agg) = request else {
                return None;
            };
            return agg.try_list_length_sum(self.schema_map.vortex_dtype(), |field| {
                self.list_counts(field)
            });
        }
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
        request.combine_summaries(answers)
    }
}

impl ParquetStatsExtractor {
    /// Physical group facts in request order. Only a whole-file request
    /// needs to visit every entry in the footer.
    pub(crate) fn group_summaries<'a>(
        metadata: &'a ParquetMetaData,
        schema: &'a ParquetSchemaMap,
        session: &VortexSession,
        request: &MetadataRequest,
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
            request.metadata_partial(Some(&stats), rows, Some(&dtype))
        }))
    }
}
