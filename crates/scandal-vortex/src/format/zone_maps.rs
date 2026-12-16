//! Locate zone descriptors for an ordered input.
use crate::stats::FileZoneMaps;
use scandal::plan::FieldOrdinal;
use vortex_layout::layouts::zoned::Zoned;

/// Where one column's zone map lives in the file.
impl FileZoneMaps<'_> {
    pub(super) fn field_layout(&self, col: FieldOrdinal) -> Option<vortex_layout::LayoutRef> {
        self.slot(self.footer.layout(), col.0 + 1).ok().flatten()
    }

    pub(super) fn zone_len(&self, col: FieldOrdinal) -> Option<u64> {
        self.field_layout(col)?
            .as_opt::<Zoned>()?
            .zone_maps()
            .first()
            .and_then(|zm| u64::try_from(zm.zone_len()).ok())
    }
}
