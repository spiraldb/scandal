//! Physical facts projected onto one window of a decoded zone map.

use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use scandal::compile::evidence::ZoneFacts;
use scandal::plan::{
    AggRequest, EvidenceSource, Field, FieldId, FieldMaskOps, IoCx, ZoneBounds, ZoneMask,
};
use vortex_array::aggregate_fn::fns::{sum::Sum, sum_v2::SumV2};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::VortexZoneStatEntry;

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
        let path = FieldMaskOps::pure_field_path(input)?;
        let col = match path.parts() {
            // Column zone maps do not account for parent validity.
            [Field::Name(name)] if !self.struct_dtype.is_nullable() => {
                let fields = self.struct_dtype.as_struct_fields_opt()?;
                let idx = fields.find(name)?;
                if &fields.field_by_index(idx)? != input.dtype() {
                    return None;
                }
                FieldId(idx)
            }
            [] if !self.struct_dtype.is_struct() && input.dtype() == &self.struct_dtype => {
                FieldId(0)
            }
            _ => return None,
        };
        self.cols.contains_key(&col).then_some(col)
    }

    fn entries(&self, col: FieldId) -> Option<&[VortexZoneStatEntry]> {
        let end = self.zone_offset.checked_add(self.bounds.len())?;
        self.cols.get(&col)?.get(self.zone_offset..end)
    }

    pub(super) fn aggregate(
        &self,
        req: &AggRequest,
        live: &ZoneMask,
    ) -> VortexResult<Vec<Option<Scalar>>> {
        let Some(facts) = self.resident_zone_facts(req.input.as_ref())? else {
            return Ok(vec![None; live.live.len()]);
        };
        let mut out = facts.partials(req, live);
        // A stored sum can be more precise than a product derived from extrema.
        // Projection already stripped the sum from every partial parent zone.
        if self.bounds.len() == live.live.len()
            && (req.func.is::<Sum>() || req.func.is::<SumV2>())
            && let Some(entries) = req
                .input
                .as_ref()
                .and_then(|e| self.column(e))
                .and_then(|c| self.entries(c))
        {
            for (z, entry) in entries.iter().enumerate() {
                if !live.live[z] || entry.has_nan {
                    continue;
                }
                let Some(sum) = &entry.sum else { continue };
                let Some(range) = self.bounds.range(z) else {
                    continue;
                };
                let Some(rows) = range.end.checked_sub(range.start) else {
                    continue;
                };
                if entry.null_count.is_some_and(|nc| nc >= rows) {
                    continue;
                }
                if req.func.is::<Sum>() {
                    out[z] = Some(sum.clone());
                } else if (entry.null_count.is_some() || entry.min.is_some())
                    && let Ok(partial) = SumV2::partial_from_sum(sum.clone(), false)
                {
                    out[z] = Some(partial);
                }
            }
        }
        Ok(out)
    }
}

impl EvidenceSource for VortexWindowZoneStats {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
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
        live_zones: &'a ZoneMask,
        _io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        Box::pin(async move { self.aggregate(req, live_zones) })
    }
}
