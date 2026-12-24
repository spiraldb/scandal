//! Bind aggregate inputs in the physical coordinate system of each field.
//! Multiple aggregate requests on one field use one format call.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::{AggregateInputs, GroupRequest, ZoneAggregateCoverage};
use crate::format::ExpansionRequest;
use crate::kernel::zone_set::ZoneSet;
use crate::plan::{AggRequest, EvidenceCost, FieldPath, Plan, ZoneBounds, ZoneSource};
use crate::scan::Morsel;
use crate::scan::agg::PartialWindow;
use crate::scan::compute::resolve_path_in_plan;
use crate::scan::planner::fields::Projection;

/// Prepared on the compute turn. Grouped answers share a single zone
/// ordinal, while scalar inputs can use independently cut partitions.
pub(in crate::scan) enum FieldAggregates {
    Groups {
        coverage: ZoneAggregateCoverage,
        fields: FieldBatches,
    },
    Measures {
        inputs: AggregateInputs,
        fields: Vec<(FieldBatch, ZoneAggregateCoverage)>,
        report: Option<(ZoneBounds, u64)>,
    },
}

impl FieldAggregates {
    pub(in crate::scan) fn prepare(
        request: &ExpansionRequest,
        morsel: &Morsel,
        projection: Projection,
        window: Option<&PartialWindow>,
    ) -> VortexResult<Option<Self>> {
        let program = request.program();
        let plan = &morsel.plan;
        let live = &morsel.live_rows;
        if projection == Projection::MetadataGroups {
            let Some(group) = GroupRequest::new(program) else {
                return Ok(None);
            };
            let Some(fields) = FieldBatches::bind(plan, &group.requests, |_| true)? else {
                return Ok(None);
            };
            let Some(bounds) = fields.common_bounds(group.requests.len()) else {
                return Ok(None);
            };
            let rows = plan.require_exact_physical_rows("group aggregates")?;
            return Ok(ZoneAggregateCoverage::selected(bounds, rows, live)
                .filter(ZoneAggregateCoverage::has_eligible_zones)
                .map(|coverage| Self::Groups { coverage, fields }));
        }

        let requests = program.aggregates();
        let inherited = &morsel.subtree_context.residual_aggregate_rows;
        if requests.is_empty() || live.is_empty() {
            return Ok(None);
        }
        let batches = if projection == Projection::Decode {
            None
        } else {
            FieldBatches::bind(plan, requests, |slot| {
                inherited.outstanding(slot)
                    && window.is_none_or(|window| window.permits(slot, Some(live.len())))
                    && program.has_stable_aggregate_input(slot)
                    && (inherited.needs_whole(slot) || request.can_reorder_slot(slot))
            })?
            .filter(|f| !f.batches.is_empty())
        };
        if batches.is_none() && inherited.uses_common_selection() {
            return Ok(None);
        }

        let mut inputs = AggregateInputs::new(requests.len(), inherited, live);
        let mut fields = Vec::new();
        let mut report = None;
        if let Some(batches) = batches {
            let rows = plan.require_exact_physical_rows("field aggregates")?;
            // Only telemetry needs a shared scalar partition.
            if !morsel.subtree_context.reported_aggregate_zones
                && let Some(bounds) = batches.common_bounds(requests.len())
                && bounds.covers(rows)
            {
                report = Some((
                    bounds.clone(),
                    ZoneSet::touched(bounds, live).count() as u64,
                ));
            }
            for slot in batches.counts {
                inputs.count(slot);
            }
            for field in batches.batches {
                if field
                    .slots
                    .iter()
                    .any(|&slot| !inputs.remaining[slot].is_empty())
                    && let Some(coverage) =
                        ZoneAggregateCoverage::selected(&field.bounds, rows, live)
                    && coverage.has_eligible_zones()
                {
                    fields.push((field, coverage));
                }
            }
        }
        Ok(Some(Self::Measures {
            inputs,
            fields,
            report,
        }))
    }
}

pub(in crate::scan) struct FieldBatches {
    pub(in crate::scan) batches: Vec<FieldBatch>,
    pub(in crate::scan) counts: Vec<usize>,
}

pub(in crate::scan) struct FieldBatch {
    pub(in crate::scan) source: Arc<dyn ZoneSource>,
    pub(in crate::scan) bounds: ZoneBounds,
    pub(in crate::scan) requests: Vec<AggRequest>,
    pub(in crate::scan) slots: Vec<usize>,
    dtype: DType,
}

impl FieldBatches {
    fn bind(
        plan: &Arc<Plan>,
        requests: &[AggRequest],
        eligible: impl Fn(usize) -> bool,
    ) -> VortexResult<Option<Self>> {
        if !matches!(plan.as_ref(), Plan::Struct { .. }) {
            return Ok(None);
        }
        let mut by_path = FxHashMap::<FieldPath, usize>::default();
        let mut batches = Vec::new();
        let mut counts = Vec::new();
        for (slot, request) in requests.iter().enumerate() {
            if !eligible(slot) {
                continue;
            }
            if request.is_row_count() {
                counts.push(slot);
                continue;
            }
            let Some(path) = request.pure_field_path().filter(|p| !p.is_root()) else {
                continue;
            };
            let index = if let Some(idx) = by_path.get(&path) {
                *idx
            } else {
                let Some(resolved) = resolve_path_in_plan(plan, &path)? else {
                    continue;
                };
                let Some((data, evidence)) = resolved.leaf_plan.zone_partition() else {
                    continue;
                };
                if resolved.any_ancestor_nullable
                    || data
                        .row_domain()
                        .exact_rows()
                        .is_none_or(|rows| plan.row_domain().exact_rows() != Some(rows))
                    || !data.proves_all_rows_visible()
                    || evidence.zone_stat_cost_all() != Some(EvidenceCost::InMemory)
                {
                    continue;
                }
                let idx = batches.len();
                by_path.insert(path, idx);
                batches.push(FieldBatch {
                    source: Arc::clone(evidence),
                    bounds: evidence.zone_bounds(),
                    dtype: data.dtype().clone(),
                    requests: Vec::new(),
                    slots: Vec::new(),
                });
                idx
            };
            let batch = &mut batches[index];
            let input = request.input_dtype();
            // A non-null expression permits proving constancy without Count.
            // A nullable physical child cannot provide that guarantee.
            if (batch.dtype.is_nullable() && !input.is_nullable())
                || !batch.dtype.eq_ignore_nullability(&input)
            {
                continue;
            }
            batch.requests.push(AggRequest::root(
                batch.dtype.clone(),
                request.func().clone(),
            ));
            batch.slots.push(slot);
        }
        batches.retain(|batch| !batch.requests.is_empty());
        Ok(Some(Self { batches, counts }))
    }

    /// Group keys and measures combine by zone ordinal, so all fields must
    /// partition the same physical rows in precisely the same way.
    fn common_bounds(&self, request_count: usize) -> Option<&ZoneBounds> {
        if self
            .batches
            .iter()
            .map(|batch| batch.slots.len())
            .sum::<usize>()
            + self.counts.len()
            != request_count
        {
            return None;
        }
        let (first, rest) = self.batches.split_first()?;
        rest.iter()
            .all(|b| b.bounds == first.bounds)
            .then_some(&first.bounds)
    }
}
