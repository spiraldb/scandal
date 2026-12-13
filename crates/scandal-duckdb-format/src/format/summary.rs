//! Whole-table aggregates answered from `BaseStatistics`: the live row count, and a top-level
//! column's `Min`, `Max`, `NullCount`, `Count` and bounds folded across its zones.

use scandal::plan::MetadataRequest;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::scalar::Scalar;

use super::DuckDbFile;

impl DuckDbFile {
    /// Answers `request` from statistics, or `None` when any zone cannot.
    pub(super) fn metadata_partial(&self, request: &MetadataRequest) -> Option<Scalar> {
        if request.input().is_none() {
            return request.metadata_partial(None, self.live_rows, None);
        }
        if !request.compares_extrema() && !request.is::<NullCount>() && !request.is::<Count>() {
            return None;
        }
        let col = request.physical_field(&self.table.struct_dtype)?;
        let dtype = self.column_dtype(col)?;
        let zones = self.row_group_zones(col)?;
        let answers = zones.iter().map(|zone| zone.answer(request, dtype));
        request.combine_summaries(answers)
    }
}
