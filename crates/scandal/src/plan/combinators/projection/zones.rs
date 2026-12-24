//! Preserve zone evidence across schema projections for unchanged and constant columns.

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::SchemaProjection;
use crate::compile::evidence::{ZoneFacts, ZoneTable};
use crate::compile::{ScanMasks, ZoneStats};
use crate::plan::combinators::scalar_to_exact_zone_stats;
use crate::plan::{
    AggRequest, ColumnSelection, EvidenceCost, FieldMask, FieldMaskExt, FieldOrdinal, IoContext,
    MetadataRequest, ResidentAggregates, ZoneBounds, ZoneSelection, ZoneSource, ZoneStatRequest,
    masks_for_indices,
};

#[derive(Debug)]
pub(super) struct ProjectedZoneSource {
    source: Arc<dyn ZoneSource>,
    projection: Arc<SchemaProjection>,
}

enum ClassifiedAgg {
    Physical(usize),
    Constant(Scalar),
    Unsupported,
}

impl ProjectedZoneSource {
    pub(super) fn new(source: Arc<dyn ZoneSource>, projection: Arc<SchemaProjection>) -> Self {
        Self { source, projection }
    }

    fn constant_zone_stats(val: &Scalar, bounds: &ZoneBounds) -> Option<Vec<Option<ZoneStats>>> {
        let mut stats = Vec::with_capacity(bounds.len());
        for zone in 0..bounds.len() {
            let range = bounds.zone_row_range(zone)?;
            let zone_rows = range.end.checked_sub(range.start)?;
            stats.push(Some(scalar_to_exact_zone_stats(val, zone_rows)));
        }
        Some(stats)
    }

    fn constant_partials(
        req: &AggRequest,
        val: &Scalar,
        bounds: &ZoneBounds,
        live: &ZoneSelection,
    ) -> Vec<Option<Scalar>> {
        if bounds.len() != live.zone_count() {
            return vec![None; live.selected_count()];
        }
        live.ordinals()
            .map(|zone| {
                let range = bounds.zone_row_range(zone)?;
                let zone_rows = range.end.checked_sub(range.start)?;
                let stats = scalar_to_exact_zone_stats(val, zone_rows);
                req.try_satisfy_from_zone_stats(Some(&stats), zone_rows, None)
            })
            .collect()
    }

    fn classify_aggregates(
        &self,
        requests: &[AggRequest],
    ) -> (Vec<ClassifiedAgg>, Vec<AggRequest>, bool) {
        let mut classified = Vec::with_capacity(requests.len());
        let mut phys_reqs = Vec::new();
        let mut has_constant = false;
        for req in requests {
            if req.is_row_count() {
                let slot = phys_reqs.len();
                phys_reqs.push(req.clone());
                classified.push(ClassifiedAgg::Physical(slot));
            } else if let Some(phys_req) = self.projection.rebind_agg_request(req) {
                let slot = phys_reqs.len();
                phys_reqs.push(phys_req);
                classified.push(ClassifiedAgg::Physical(slot));
            } else if let Some((val, _)) = req
                .input()
                .and_then(|input| self.projection.constant_column_for_expr(input))
            {
                has_constant = true;
                classified.push(ClassifiedAgg::Constant(val));
            } else {
                classified.push(ClassifiedAgg::Unsupported);
            }
        }
        (classified, phys_reqs, has_constant)
    }

    fn assemble_aggregates(
        &self,
        classified: Vec<ClassifiedAgg>,
        reqs: &[AggRequest],
        expected_phys: usize,
        phys_results: Vec<Vec<Option<Scalar>>>,
        live: &ZoneSelection,
    ) -> Vec<Vec<Option<Scalar>>> {
        let valid_phys = phys_results.len() == expected_phys;
        let mut bounds: Option<ZoneBounds> = None;
        let mut out = Vec::with_capacity(classified.len());
        for (idx, kind) in classified.into_iter().enumerate() {
            match kind {
                ClassifiedAgg::Physical(slot) => {
                    let col = if valid_phys {
                        phys_results
                            .get(slot)
                            .cloned()
                            .unwrap_or_else(|| vec![None; live.selected_count()])
                    } else {
                        vec![None; live.selected_count()]
                    };
                    out.push(col);
                }
                ClassifiedAgg::Constant(val) => {
                    let bounds = bounds.get_or_insert_with(|| self.source.zone_bounds());
                    out.push(Self::constant_partials(&reqs[idx], &val, bounds, live));
                }
                ClassifiedAgg::Unsupported => {
                    out.push(vec![None; live.selected_count()]);
                }
            }
        }
        out
    }
}

impl ZoneSource for ProjectedZoneSource {
    fn resident_snapshot(&self) -> Option<Arc<dyn ZoneSource>> {
        let snap = self.source.resident_snapshot()?;
        Some(Arc::new(Self::new(snap, Arc::clone(&self.projection))))
    }

    fn resident_aggregates(
        self: Arc<Self>,
        requests: &[AggRequest],
        live: &ZoneSelection,
    ) -> Option<ResidentAggregates> {
        let (classified, phys_reqs, has_constant) = self.classify_aggregates(requests);
        let expected_phys = phys_reqs.len();
        let phys_job = if !phys_reqs.is_empty() {
            Some(Arc::clone(&self.source).resident_aggregates(&phys_reqs, live)?)
        } else if has_constant
            && (self.source.resident_snapshot().is_some()
                || self.source.known_zone_bounds().is_some()
                || self.source.zone_stat_cost() == Some(EvidenceCost::InMemory))
        {
            None
        } else {
            return None;
        };

        let reqs_owned = requests.to_vec();
        let live_owned = live.clone();
        Some(Box::new(move |ctx| {
            let phys_results = match phys_job {
                Some(job) => job(ctx)?,
                None => Vec::new(),
            };
            Ok(self.assemble_aggregates(
                classified,
                &reqs_owned,
                expected_phys,
                phys_results,
                &live_owned,
            ))
        }))
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        self.source.known_zone_bounds()
    }

    fn zone_bounds(&self) -> ZoneBounds {
        self.source.zone_bounds()
    }

    fn window(&self, rows: Range<u64>) -> Option<Arc<dyn ZoneSource>> {
        let windowed = self.source.window(rows)?;
        Some(Arc::new(Self::new(windowed, Arc::clone(&self.projection))))
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(input) = input else {
            return self.source.resident_zone_facts(None);
        };
        if let Some((val, _)) = self.projection.constant_column_for_expr(input) {
            let Some(bounds) = self
                .source
                .known_zone_bounds()
                .or_else(|| self.source.resident_snapshot().map(|s| s.zone_bounds()))
            else {
                return Ok(None);
            };
            let Some(stats) = Self::constant_zone_stats(&val, &bounds) else {
                return Ok(None);
            };
            return ZoneFacts::column(bounds, input.clone(), stats).map(|f| Some(Arc::new(f)));
        }
        let Some(phys_input) = self.projection.rebind_expr_to_physical(input) else {
            return Ok(None);
        };
        let Some(facts) = self.source.resident_zone_facts(Some(&phys_input))? else {
            return Ok(None);
        };
        if !facts.describes(&phys_input) {
            return Ok(None);
        }
        Ok(Some(Arc::new(facts.for_field(input))))
    }

    fn resident_zone_table(
        &self,
        input: &BoundExpression,
    ) -> VortexResult<Option<Arc<dyn ZoneTable>>> {
        let Some(phys_input) = self.projection.rebind_expr_to_physical(input) else {
            return Ok(None);
        };
        self.source.resident_zone_table(&phys_input)
    }

    fn requires_fine_zones(&self) -> bool {
        self.source.requires_fine_zones()
    }

    fn zone_ranking_hints(
        &self,
        req: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        if let Some((val, _)) = self.projection.constant_column_for_request(req) {
            let bounds = self.source.known_zone_bounds()?;
            return req.zone_ranking_hints(&bounds, zones, |zone| {
                let range = bounds.zone_row_range(zone)?;
                let zone_rows = range.end.checked_sub(range.start)?;
                Some(scalar_to_exact_zone_stats(&val, zone_rows))
            });
        }
        let phys_req = self.projection.rebind(req)?;
        self.source.zone_ranking_hints(&phys_req, zones)
    }

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [ZoneStatRequest<'a>],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        Box::pin(async move {
            enum Slot {
                Physical(usize),
                Constant(Scalar),
                Unsupported,
            }

            let mut slots = Vec::with_capacity(requests.len());
            let mut phys_inputs: Vec<BoundExpression> = Vec::new();
            let mut phys_indices: Vec<usize> = Vec::new();

            for (idx, req) in requests.iter().enumerate() {
                if let Some((val, _)) = self.projection.constant_column_for_expr(req.input) {
                    slots.push(Slot::Constant(val));
                } else if let Some(phys_input) = self.projection.rebind_expr_to_physical(req.input)
                {
                    let phys_slot = phys_inputs.len();
                    phys_inputs.push(phys_input);
                    phys_indices.push(idx);
                    slots.push(Slot::Physical(phys_slot));
                } else {
                    slots.push(Slot::Unsupported);
                }
            }

            let phys_arrays = if phys_inputs.is_empty() {
                Vec::new()
            } else {
                let phys_reqs: Vec<ZoneStatRequest<'_>> = phys_inputs
                    .iter()
                    .zip(&phys_indices)
                    .map(|(input, &orig_idx)| ZoneStatRequest {
                        input,
                        agg: requests[orig_idx].agg,
                        stat_dtype: requests[orig_idx].stat_dtype,
                    })
                    .collect();
                let arrays = self.source.bind_zone_stats(&phys_reqs, io).await?;
                if arrays.len() != phys_reqs.len() {
                    vec![None; phys_reqs.len()]
                } else {
                    arrays
                }
            };

            let mut bounds: Option<ZoneBounds> = None;
            let mut out = Vec::with_capacity(requests.len());
            for (idx, slot) in slots.into_iter().enumerate() {
                match slot {
                    Slot::Physical(phys_slot) => {
                        out.push(phys_arrays.get(phys_slot).cloned().flatten());
                    }
                    Slot::Constant(val) => {
                        let bounds = bounds.get_or_insert_with(|| self.source.zone_bounds());
                        let req = &requests[idx];
                        let bound = match Self::constant_zone_stats(&val, bounds) {
                            Some(stats) => ZoneStats::bind_stat_array(
                                &stats,
                                bounds,
                                req.input.dtype(),
                                req.agg,
                                req.stat_dtype,
                            )?,
                            None => None,
                        };
                        out.push(bound);
                    }
                    Slot::Unsupported => out.push(None),
                }
            }
            Ok(out)
        })
    }

    fn eval_aggregates<'a>(
        &'a self,
        reqs: &'a [AggRequest],
        live_zones: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        Box::pin(async move {
            let (classified, phys_reqs, _) = self.classify_aggregates(reqs);
            let expected_phys = phys_reqs.len();
            let phys_results = if phys_reqs.is_empty() {
                Vec::new()
            } else {
                self.source
                    .eval_aggregates(&phys_reqs, live_zones, io)
                    .await?
            };
            Ok(self.assemble_aggregates(classified, reqs, expected_phys, phys_results, live_zones))
        })
    }

    fn zone_stat_cost_for(&self, columns: &ColumnSelection) -> Option<EvidenceCost> {
        if columns.is_empty() {
            return self.source.zone_stat_cost_for(columns);
        }
        let table = self.projection.table_dtype();
        let physical = self.projection.physical_dtype();
        let masks = columns.to_field_masks(table);
        let table_indices = masks.resolve_struct_indices(table);
        let has_constant = table_indices.iter().any(|&idx| {
            self.projection
                .field_mapping(FieldOrdinal(idx))
                .and_then(|m| m.constant_scalar(table, physical))
                .is_some()
        });
        let unchanged_masks = if masks.iter().any(FieldMask::matches_all) {
            let phys_indices: Vec<usize> = table_indices
                .iter()
                .filter_map(|&idx| {
                    self.projection
                        .field_mapping(FieldOrdinal(idx))?
                        .stats_column()
                        .map(|p| p.0)
                })
                .collect();
            masks_for_indices(physical, &phys_indices)
        } else {
            masks
                .iter()
                .filter_map(|mask| {
                    let (FieldMask::Exact(path) | FieldMask::Prefix(path)) = mask else {
                        return None;
                    };
                    let phys_path = self.projection.translate_unchanged_path(path)?;
                    Some(if matches!(mask, FieldMask::Exact(_)) {
                        FieldMask::Exact(phys_path)
                    } else {
                        FieldMask::Prefix(phys_path)
                    })
                })
                .collect()
        };
        let phys_cost = if unchanged_masks.is_empty() {
            None
        } else {
            let phys_sel = ScanMasks::masks_to_column_selection(&unchanged_masks, Some(physical));
            self.source.zone_stat_cost_for(&phys_sel)
        };
        phys_cost.or_else(|| has_constant.then_some(EvidenceCost::InMemory))
    }

    fn zone_stat_cost(&self) -> Option<EvidenceCost> {
        self.source.zone_stat_cost()
    }
}
