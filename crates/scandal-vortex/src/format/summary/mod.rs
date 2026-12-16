//! Whole-file aggregates answered from the footer: row count, and a top-level column's `Min`,
//! `Max`, `NullCount`, integer sums and conservative `ValueBound` requests.

#[cfg(test)]
mod tests;

use scandal::plan::{AggRequest, FieldMaskOps, IntegerSum, ValueBound};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::scalar::Scalar;

use super::VortexFileNode;
use crate::stats::VortexFileZoneSource;

impl VortexFileNode {
    /// Only exact statistics supply an aggregate state.
    pub(super) fn exact_from_footer(&self, request: &AggRequest) -> Option<Scalar> {
        let rows = self.footer.layout().row_count();
        let root = self.footer.layout().dtype();
        let func = request.func();
        if request.is_row_count() {
            return request.try_satisfy_from_zone_stats(None, rows, None);
        }
        let col = request.physical_field(root)?;
        if func.is::<IntegerSum>() {
            return VortexFileZoneSource::footer_partial(
                rows,
                self.footer.statistics(),
                root,
                request,
            );
        }
        if !(func.is::<Min>() || func.is::<Max>() || func.is::<NullCount>()) {
            return None;
        }
        let dtype = self.column_dtype(col)?;
        request.try_satisfy_from_zone_stats(Some(&self.file_zone_stats(col)?), rows, Some(&dtype))
    }

    pub(super) fn bound_from_footer(&self, request: &ValueBound) -> Option<Scalar> {
        let layout = self.footer.layout();
        let col = FieldMaskOps::physical_field(&request.input, layout.dtype())?;
        request.from_zone_stats(&self.file_zone_stats(col)?, layout.row_count())
    }
}
