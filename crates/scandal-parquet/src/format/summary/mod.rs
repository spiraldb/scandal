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
        request.combine_summaries(answers.into_iter())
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
    ) -> Option<Vec<Option<Scalar>>> {
        let field = request.physical_field(schema.vortex_dtype())?;
        let dtype = schema
            .vortex_dtype()
            .as_struct_fields_opt()?
            .field_by_index(field.0)?;
        let (leaf_idx, _) = Self::single_leaf(schema, field)?;
        let parquet_schema = metadata.file_metadata().schema_descr();
        if leaf_idx >= parquet_schema.num_columns() {
            return None;
        }
        let col_descr = parquet_schema.column(leaf_idx);
        if col_descr.max_rep_level() > 0 {
            return None;
        }

        // Fast-path `Count` / `NullCount` and non-float `NanCount` directly from column-chunk
        // footer metadata without invoking `StatisticsConverter`, Arrow imports, or `ExecutionCtx`!
        if request.is::<Count>() || request.is::<NullCount>() {
            let non_null_col = !dtype.is_nullable() || col_descr.max_def_level() == 0;
            let nan_count = (!Self::is_float_column(col_descr.as_ref())).then_some(0);
            return Some(
                groups
                    .map(|group| {
                        let rows = u64::try_from(group.num_rows()).ok()?;
                        let null_count = if non_null_col {
                            Some(0)
                        } else {
                            group
                                .column(leaf_idx)
                                .statistics()
                                .and_then(|s| s.null_count_opt())
                        };
                        let stats = ZoneStats {
                            min: None,
                            max: None,
                            null_count,
                            nan_count,
                            is_exact: false,
                        };
                        request.metadata_partial(Some(&stats), rows, Some(&dtype))
                    })
                    .collect(),
            );
        }
        if request.is::<NanCount>() && !Self::is_float_column(col_descr.as_ref()) {
            return Some(
                groups
                    .map(|group| {
                        let rows = u64::try_from(group.num_rows()).ok()?;
                        let stats = ZoneStats {
                            min: None,
                            max: None,
                            null_count: None,
                            nan_count: Some(0),
                            is_exact: false,
                        };
                        request.metadata_partial(Some(&stats), rows, Some(&dtype))
                    })
                    .collect(),
            );
        }

        let zones =
            Self::selected_group_stats(metadata, schema, field, session, groups.clone()).ok()??;
        Some(
            groups
                .zip(zones)
                .map(|(group, stats)| {
                    let rows = u64::try_from(group.num_rows()).ok()?;
                    let stats = known_counts(stats.ok()?, &dtype);
                    request.metadata_partial(Some(&stats), rows, Some(&dtype))
                })
                .collect(),
        )
    }
}
