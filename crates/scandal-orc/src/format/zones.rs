//! Plan-time aggregates from `RowIndex` statistics: per-stride zone tables, and whole-file answers
//! folded across strides.

use std::ops::Range;

use scandal::format::{FileZone, FileZones, ZoneAnswers};
use scandal::plan::{FieldId, MetadataRequest};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;

use super::OrcFile;
use crate::ORC_ROW_INDEX_STRIDE;

impl OrcFile {
    /// Each `RowIndex` stride's rows, in file order.
    pub(super) fn stride_windows(&self) -> impl Iterator<Item = Range<u64>> + '_ {
        (0..self.row_count.div_ceil(ORC_ROW_INDEX_STRIDE)).map(|stride| {
            let start = stride * ORC_ROW_INDEX_STRIDE;
            start..(start + ORC_ROW_INDEX_STRIDE).min(self.row_count)
        })
    }

    /// Column `col`'s strides as zones, with their sanitized statistics.
    fn column_zones(&self, col: FieldId) -> Option<FileZones> {
        let source = self.zones.get(col.0)?;
        let zones = self
            .stride_windows()
            .enumerate()
            .map(|(stride, window)| {
                Some(FileZone {
                    row_count: window.end - window.start,
                    stats: source.stats(stride)?.clone(),
                    sorted_descending: None,
                })
            })
            .collect::<Option<_>>()?;
        Some(FileZones { zones, fine: false })
    }

    fn column_dtype(&self, col: FieldId) -> Option<DType> {
        Some(self.columns.get(col.0)?.dtype())
    }

    /// Answers `requests` over column `col` stride by stride.
    pub(super) fn answer_zones(
        &self,
        col: FieldId,
        requests: &[MetadataRequest],
    ) -> Option<ZoneAnswers> {
        let dtype = self.column_dtype(col)?;
        self.column_zones(col)?.answer(requests, &dtype).ok()
    }

    /// Answers `request` for the whole file by folding its per-stride answers, or `None` when
    /// some stride cannot answer it.
    pub(super) fn metadata_partial(&self, request: &MetadataRequest) -> Option<Scalar> {
        if request.input().is_none() {
            return request.metadata_partial(None, self.row_count, None);
        }
        let col = request.physical_field(&self.dtype)?;
        let dtype = self.column_dtype(col)?;
        let answers = self
            .column_zones(col)?
            .zones
            .into_iter()
            .map(|zone| zone.answer(request, &dtype));
        request.combine_summaries(answers)
    }
}
