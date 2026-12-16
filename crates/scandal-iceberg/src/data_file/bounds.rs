//! Manifest column bounds: zero-I/O file pruning and whole-file aggregates.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use scandal::compile::ZoneStats;
use scandal::compile::evidence::ZoneFacts;
use scandal::format::ZoneInputs;
use scandal::plan::{AggRequest, FieldMaskOps, FieldOrdinal, IoContext, ValueBound, ZoneBounds};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

/// A data file's manifest column statistics (`lower_bounds`, `upper_bounds`,
/// `null_value_counts`), read as one zone spanning the whole file.
#[derive(Debug)]
pub(super) struct ManifestBounds {
    /// Manifest `record_count`, before deletes.
    pub(super) row_count: u64,
    /// The table schema, a struct whose top-level fields the bounds are keyed by.
    pub(super) dtype: DType,
    pub(super) columns: FxHashMap<FieldOrdinal, ZoneStats>,
}

impl ManifestBounds {
    /// The manifest describes rows before deletion. Counts and extrema require intact rows.
    pub(super) fn exact_summary(&self, request: &AggRequest, has_deletes: bool) -> Option<Scalar> {
        if has_deletes {
            return None;
        }
        if request.is_row_count() {
            return request.try_satisfy_from_zone_stats(None, self.row_count, None);
        }
        let func = &request.func;
        if !(func.is::<Min>() || func.is::<Max>() || func.is::<NullCount>()) {
            return None;
        }
        let (stats, dtype) = self.aggregate_column(request)?;
        request.try_satisfy_from_zone_stats(Some(stats), self.row_count, Some(dtype))
    }

    pub(super) fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        let field = self.column_index(&request.input)?;
        request.from_zone_stats(self.columns.get(&field)?, self.row_count)
    }

    /// The statistics and table type of `request`'s column, when it aggregates a plain
    /// top-level column.
    fn aggregate_column<'a>(
        &'a self,
        request: &'a AggRequest,
    ) -> Option<(&'a ZoneStats, &'a DType)> {
        let input = request.input.as_ref()?;
        let field = self.column_index(input)?;
        Some((self.columns.get(&field)?, input.dtype()))
    }

    /// The top-level column `input` reads, when it is a plain column reference.
    fn column_index(&self, input: &BoundExpression) -> Option<FieldOrdinal> {
        FieldMaskOps::physical_field(input, &self.dtype)
    }
}

impl ZoneInputs for ManifestBounds {
    type Descriptor = ZoneStats;
    fn describe(&self, input: &BoundExpression) -> VortexResult<Option<ZoneStats>> {
        Ok(self
            .column_index(input)
            .and_then(|col| self.columns.get(&col))
            .cloned())
    }

    async fn column(
        &self,
        input: &BoundExpression,
        stats: &ZoneStats,
        _demand: &scandal::format::ZoneDemand<'_>,
        _io: &mut IoContext<'_>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let bounds = ZoneBounds::Fixed {
            rows_per_zone: self.row_count.max(1),
            row_count: self.row_count,
        };
        Ok(Some(Arc::new(ZoneFacts::column(
            bounds,
            input.clone(),
            vec![Some(stats.clone())],
        )?)))
    }
}
