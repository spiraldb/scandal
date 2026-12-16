//! Per-zone statistics of a Vortex column: one zone per zone-map entry, or the whole file from
//! the footer's statistics when the column has no zone map.

use scandal::compile::ZoneStats;
use scandal::plan::FieldOrdinal;
use vortex_array::dtype::DType;
use vortex_array::dtype::FieldPath;
use vortex_layout::layouts::file_stats::AggregateStats;

use super::VortexFileNode;
use crate::stats::VortexFileZoneSource;

impl VortexFileNode {
    /// Answers `requests` over their shared column zone-table-wise: straight from the column's
    /// The column's whole-file bounds and counts from the footer's statistics.
    pub(super) fn file_zone_stats(&self, col: FieldOrdinal) -> Option<ZoneStats> {
        let root = self.footer.layout().dtype();
        if root.is_struct() && root.is_nullable() {
            return None;
        }
        VortexFileZoneSource::physical_column_stats(self.file_stats(col)?, &self.column_dtype(col)?)
    }

    /// The footer's whole-file statistics of top-level column `col`.
    pub(super) fn file_stats(&self, col: FieldOrdinal) -> Option<&AggregateStats> {
        let stats = self.footer.statistics()?;
        let root = self.footer.layout();
        let path = match root.dtype().as_struct_fields_opt() {
            Some(fields) => FieldPath::from_name(fields.field_name(col.0)?.clone()),
            None if col.0 == 0 => FieldPath::root(),
            None => return None,
        };
        stats.get_by_path(&path).map(|(set, _)| set)
    }

    /// Top-level column `col`'s type.
    pub(super) fn column_dtype(&self, col: FieldOrdinal) -> Option<DType> {
        let root = self.footer.layout().dtype();
        match root.as_struct_fields_opt() {
            Some(fields) => fields.field_by_index(col.0),
            None => (col.0 == 0).then(|| root.clone()),
        }
    }
}
