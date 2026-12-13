//! A column's `RowGroup` zones, described from each `RowGroup`'s `BaseStatistics`.

use scandal::format::{FileZone, ZoneAnswers};
use scandal::plan::{FieldId, MetadataRequest};
use vortex_array::IntoArray;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::arrays::ConstantArray;
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_buffer::BufferAllocatorRef;

use super::DuckDbFile;
use crate::catalog::DuckDbStatsVecExt;
use crate::types::DuckDbStats;

/// One `RowGroup` as a zone.
pub(super) struct RowGroupZone {
    zone: FileZone,
    has_deletes: bool,
    /// Every row, deleted or not, is null.
    all_null: bool,
}

impl RowGroupZone {
    /// Answers `request`, `None` when the statistics cannot prove it.
    ///
    /// A zone's rows are the `RowGroup`'s physical rows, as the plan addresses them, so on a
    /// `RowGroup` with deletes no count is proven but a zero null or `NaN` count; its statistics
    /// still cover the deleted rows, so its bounds hold but are inexact.
    pub(super) fn answer(&self, request: &MetadataRequest, dtype: &DType) -> Option<Scalar> {
        if self.has_deletes {
            let func = request;
            if func.is::<NullCount>() || func.is::<NanCount>() {
                return self.zone.answer(request, dtype).filter(|n| {
                    n.as_primitive_opt().and_then(|p| p.typed_value::<u64>()) == Some(0)
                });
            }
            if func.is::<Count>() {
                return None;
            }
        }
        if self.all_null && matches!(request, MetadataRequest::Bound(_)) {
            // Nothing to bound: null, as `Min` and `Max` answer over an all-null zone.
            return Some(Scalar::null(dtype.as_nullable()));
        }
        self.zone.answer(request, dtype)
    }
}

impl DuckDbFile {
    /// Column `col`'s type in the table.
    pub(super) fn column_dtype(&self, col: FieldId) -> Option<&DType> {
        self.table.columns.get(col.0).map(|c| &c.vortex_dtype)
    }

    /// Column `col`'s zones, one per non-empty `RowGroup` in plan order. `None` when a
    /// `RowGroup`'s column metadata was never read (a deferred open) or is corrupt.
    pub(super) fn row_group_zones(&self, col: FieldId) -> Option<Vec<RowGroupZone>> {
        let column = self.table.columns.get(col.0)?;
        self.table
            .row_groups
            .iter()
            .enumerate()
            .filter(|(_, rg)| rg.tuple_count > 0)
            .map(|(rg_idx, rg)| {
                let segments = self
                    .table
                    .load_column_segments(&self.meta_store, rg_idx, col.0)
                    .ok()?;
                let has_deletes = rg.deleted_rows.is_some();
                let data = segments.data.extract_stats_vec();
                let validity = segments.validity.extract_stats_vec();
                let all_null = !data.iter().chain(&validity).any(|s| s.has_no_null);
                let stats = DuckDbStats::merge_row_group_zone_stats(
                    &data,
                    &validity,
                    rg.tuple_count,
                    &column.vortex_dtype,
                    has_deletes,
                )?;
                let zone = FileZone {
                    row_count: rg.tuple_count,
                    stats,
                    sorted_descending: None,
                };
                Some(RowGroupZone {
                    zone,
                    has_deletes,
                    all_null,
                })
            })
            .collect()
    }

    /// Answers `requests` on column `col`, one row per `RowGroup`. A table keeps few
    /// `RowGroup`s (`122,880` rows each), so the table is built zone by zone from scalars.
    pub(super) fn answer_zones(
        &self,
        col: FieldId,
        requests: &[MetadataRequest],
    ) -> Option<ZoneAnswers> {
        let dtype = self.column_dtype(col)?;
        let zones = self.row_group_zones(col)?;
        let columns = requests
            .iter()
            .map(|request| {
                // An aggregate with no result over this input proves nothing.
                let Some(return_dtype) = request.return_dtype().map(|dt| dt.as_nullable()) else {
                    let unknown = Scalar::null(DType::Bool(Nullability::Nullable));
                    return Some(ConstantArray::new(unknown, zones.len()).into_array());
                };
                let mut builder = builder_with_capacity_in(
                    &return_dtype,
                    zones.len(),
                    BufferAllocatorRef::static_ref(),
                );
                for zone in &zones {
                    match zone.answer(request, dtype) {
                        Some(value) => builder
                            .append_scalar(&value.cast(&return_dtype).ok()?)
                            .ok()?,
                        None => builder.append_null(),
                    }
                }
                Some(builder.finish())
            })
            .collect::<Option<Vec<_>>>()?;
        Some(ZoneAnswers {
            zone_row_counts: zones.iter().map(|z| z.zone.row_count).collect(),
            columns,
            fine: false,
        })
    }
}
