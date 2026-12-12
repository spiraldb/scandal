//! Whole-file aggregates answered from the footer: row count, and a top-level column's `Min`,
//! `Max`, `NullCount` and conservative `ValueBound` requests.

#[cfg(test)]
mod tests;

use scandal::format::FileZone;
use scandal::plan::{AggRequest, ValueBound};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::scalar::Scalar;

use super::VortexFileNode;

impl VortexFileNode {
    /// A bound is a legitimate answer only when the request explicitly asks for one.
    pub(super) fn summarize_from_footer(&self, request: &AggRequest) -> Option<Scalar> {
        let rows = self.footer.layout().row_count();
        if request.is_row_count() {
            return request.try_satisfy_from_zone_stats(None, rows, None);
        }
        let func = &request.func;
        if !(func.is::<Min>()
            || func.is::<Max>()
            || func.is::<NullCount>()
            || func.is::<ValueBound>())
        {
            return None;
        }
        let col = request.physical_field(self.footer.layout().dtype())?;
        let dtype = self.column_dtype(col)?;
        FileZone {
            rows,
            stats: self.file_zone_stats(col)?,
            sorted_descending: None,
        }
        .answer(request, &dtype)
    }
}
