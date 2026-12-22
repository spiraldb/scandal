//! Whole-file aggregates answered from the footer: row count, `Min`, `Max`, `NullCount`, `Sum`,
//! integer sums, custom aggregate functions, nested non-nullable struct paths, and conservative
//! `ValueBound` requests.

#[cfg(test)]
mod tests;

use scandal::plan::{AggRequest, BoundFieldExt, ValueBound};
use vortex_array::scalar::Scalar;

use super::VortexFileNode;
use crate::stats::VortexFileZoneSource;

impl VortexFileNode {
    /// Only exact statistics supply an aggregate state.
    pub(super) fn exact_from_footer(&self, request: &AggRequest) -> Option<Scalar> {
        let rows = self.footer.layout().row_count();
        let root = self.footer.layout().dtype();
        VortexFileZoneSource::footer_partial(rows, self.footer.statistics(), root, request)
    }

    pub(super) fn bound_from_footer(&self, request: &ValueBound) -> Option<Scalar> {
        let layout = self.footer.layout();
        let col = request.input.physical_field(layout.dtype())?;
        request.from_zone_stats(&self.file_zone_stats(col)?, layout.row_count())
    }
}
