//! Physical facts projected onto one window of a decoded zone map.

use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use scandal::compile::evidence::ZoneFacts;
use scandal::plan::{
    AggRequest, FieldId, FieldMaskOps, MetadataRequest, NodeIo, ZoneBounds, ZoneSelection,
    ZoneSource,
};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::VortexZoneStatEntry;

#[cfg(test)]
mod tests;

/// Zone statistics for one window of a file: zone `z` of the window is zone `zone_offset + z` of
/// each column's entries.
#[derive(Debug)]
pub(super) struct VortexWindowZoneStats {
    // A different window can have identical local bounds and a different offset.
    pub(super) projected: RwLock<FxHashMap<BoundExpression, Arc<ZoneFacts>>>,
    pub(super) bounds: ZoneBounds,
    pub(super) zone_offset: usize,
    pub(super) struct_dtype: DType,
    pub(super) cols: Arc<FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>>>,
}

impl VortexWindowZoneStats {
    fn column(&self, input: &BoundExpression) -> Option<FieldId> {
        let col = FieldMaskOps::physical_field(input, &self.struct_dtype)?;
        self.cols.contains_key(&col).then_some(col)
    }

    fn entries(&self, col: FieldId) -> Option<&[VortexZoneStatEntry]> {
        let end = self.zone_offset.checked_add(self.bounds.len())?;
        self.cols.get(&col)?.get(self.zone_offset..end)
    }

    // Borrow the physical facts directly. Even when a proof has not populated
    // the projection cache, sparse folds need only the requested entries.
    pub(super) fn aggregate(&self, req: &AggRequest, live: &ZoneSelection) -> Vec<Option<Scalar>> {
        if self.bounds.len() != live.zone_count() {
            return vec![None; live.selected_count()];
        }
        let entries = req
            .input
            .as_ref()
            .and_then(|input| self.column(input))
            .and_then(|col| self.entries(col));
        if req.input.is_some() && entries.is_none() {
            return vec![None; live.selected_count()];
        }
        let sum = req.stored_sum_options().is_some();
        let mut out = Vec::with_capacity(live.selected_count());
        out.extend(live.ordinals().map(|z| {
            let range = self.bounds.zone_row_range(z)?;
            let rows = range.end.checked_sub(range.start)?;
            let entry = entries.map(|column| &column[z]);
            // Stored sums can be more precise than products of extrema.
            // Window projection already stripped sums from partial parent zones.
            if sum
                && let Some(entry) = entry
                && !entry.has_nan
                && entry.null_count.is_none_or(|nc| nc < rows)
                && let Some(value) = &entry.sum
                && let Some(partial) = req.partial_from_stored_sum(
                    value,
                    entry.null_count.is_some() || entry.min.is_some(),
                )
            {
                return Some(partial);
            }
            req.try_satisfy_from_zone_stats(entry.map(|e| &e.zone_stats), rows, None)
        }));
        out
    }

    fn aggregates(&self, reqs: &[AggRequest], live: &ZoneSelection) -> Vec<Vec<Option<Scalar>>> {
        reqs.iter().map(|req| self.aggregate(req, live)).collect()
    }
}

impl ZoneSource for VortexWindowZoneStats {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn zone_ranking_hints(
        &self,
        req: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        let entries = self.entries(self.column(req.input()?)?)?;
        req.zone_ranking_hints(&self.bounds, zones, |z| Some(&entries.get(z)?.zone_stats))
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(input) = input else {
            return Ok(Some(Arc::new(ZoneFacts::rows(self.zone_bounds()))));
        };
        let Some(col) = self.column(input) else {
            return Ok(None);
        };
        let key = input.clone();
        if let Some(hit) = self.projected.read().get(&key) {
            return Ok(Some(Arc::clone(hit)));
        }
        let Some(entries) = self.entries(col) else {
            return Ok(None);
        };
        let zones = entries.iter().map(|e| Some(e.zone_stats.clone())).collect();
        let facts = Arc::new(ZoneFacts::column(self.zone_bounds(), input.clone(), zones)?);
        // Avoid retaining a second copy of large decoded zone maps.
        let mut projected = self.projected.write();
        if self
            .bounds
            .len()
            .saturating_mul(projected.len().saturating_add(1))
            <= 4096
        {
            return Ok(Some(Arc::clone(projected.entry(key).or_insert(facts))));
        }
        Ok(Some(facts))
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        live_zones: &'a ZoneSelection,
        _io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        Box::pin(async move { Ok(self.aggregate(req, live_zones)) })
    }

    fn eval_aggregates<'a>(
        &'a self,
        reqs: &'a [AggRequest],
        live_zones: &'a ZoneSelection,
        _io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        Box::pin(async move { Ok(self.aggregates(reqs, live_zones)) })
    }
}
