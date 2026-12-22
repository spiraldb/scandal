//! Whole-table aggregates answered from `BaseStatistics`: the live row count, and a top-level
//! column's `Min`, `Max`, `NullCount`, `Count` and bounds folded across its zones.

use scandal::plan::MetadataRequest;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::scalar::Scalar;

use super::DuckDbFile;
use crate::types::DuckDbStats;

impl DuckDbFile {
    /// Answers `request` from statistics, or `None` when any zone cannot.
    pub(super) fn metadata_partial(
        &self,
        request: &MetadataRequest,
        budget: usize,
    ) -> Option<Scalar> {
        if budget == 0 {
            return None;
        }
        if request.input().is_none() {
            return request.metadata_partial(None, self.live_rows, None);
        }
        if !request.compares_extrema()
            && !request.is::<NullCount>()
            && !request.is::<Count>()
            && !request.is::<NanCount>()
        {
            return None;
        }
        let col = request.physical_field(&self.table.struct_dtype)?;
        let dtype = self.column_dtype(col)?;
        // The catalog already had to pass this statistic to reach the
        // directory. Updates and deletes may leave a wider range, so the
        // extrema are bounds only. An all-null or no-null superset still
        // proves the count for the live rows.
        if let Some(Some(base)) = self.table.table_stats.get(col.0)
            && (base.has_null || base.has_no_null)
            && let Some(mut stats) = DuckDbStats::merge_row_group_zone_stats(
                std::slice::from_ref(base),
                &[],
                self.live_rows,
                dtype,
                false,
            )
        {
            stats.is_exact = false;
            if let Some(answer) =
                request.metadata_partial(Some(&stats), self.live_rows, Some(dtype))
            {
                return Some(answer);
            }
        }
        if self.table.row_groups.len() >= budget {
            return None;
        }
        let zones = self.row_group_zones(col)?;
        let answers = zones.iter().map(|zone| zone.answer(request, dtype));
        request.combine_summaries(answers)
    }
}
