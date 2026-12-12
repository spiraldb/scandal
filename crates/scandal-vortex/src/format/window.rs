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
        let facts = self.resident_zone_facts(req.input.as_ref())?;
        Ok(self.partials(req, live, facts.as_deref()))
    }

    fn aggregates(
        &self,
        reqs: &[AggRequest],
        live: &ZoneMask,
    ) -> VortexResult<Vec<Vec<Option<Scalar>>>> {
        if let [req] = reqs {
            return Ok(vec![self.aggregate(req, live)?]);
        }

        // Group request positions, not projected columns. Even above the cache
        // budget we project each distinct input once and release it before the next.
        #[expect(
            clippy::mutable_key_type,
            reason = "BoundExpression equality uses the immutable expression tree, including its input schema"
        )]
        let mut groups = FxHashMap::<Option<&BoundExpression>, Vec<usize>>::default();
        for (i, req) in reqs.iter().enumerate() {
            groups.entry(req.input.as_ref()).or_default().push(i);
        }
        let mut out = vec![Vec::new(); reqs.len()];
        for (input, positions) in groups {
            let facts = self.resident_zone_facts(input)?;
            for i in positions {
                out[i] = self.partials(&reqs[i], live, facts.as_deref());
            }
        }
        Ok(out)
    }

    fn partials(
        &self,
        req: &AggRequest,
        live: &ZoneMask,
        facts: Option<&ZoneFacts>,
    ) -> Vec<Option<Scalar>> {
        let Some(facts) = facts else {
            return vec![None; live.live.len()];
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
        out
    }
}

impl EvidenceSource for VortexWindowZoneStats {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn visit_bounds(&self, req: &AggRequest, zones: &[usize]) -> Option<Vec<Option<Scalar>>> {
        let entries = self.entries(self.column(req.input.as_ref()?)?)?;
        req.visit_bounds(&self.bounds, zones, |z| Some(&entries.get(z)?.zone_stats))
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

    fn eval_aggregates<'a>(
        &'a self,
        reqs: &'a [AggRequest],
        live_zones: &'a ZoneMask,
        _io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        Box::pin(async move { self.aggregates(reqs, live_zones) })
    }
}
