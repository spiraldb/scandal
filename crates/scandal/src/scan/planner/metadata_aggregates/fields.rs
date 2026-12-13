//! Bind aggregate inputs in the physical coordinate system of each field.
//! Multiple aggregate requests on one field use one format call.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use crate::plan::{AggRequest, EvidenceCost, FieldPath, Plan, ZoneBounds, ZoneSource};
use crate::scan::compute::resolve_path_in_plan;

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
    pub(in crate::scan) fn bind(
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
                let Plan::Zoned {
                    data,
                    zones: evidence,
                } = resolved.leaf_plan.without_indexes()
                else {
                    continue;
                };
                if resolved.any_ancestor_nullable
                    || data.estimated_physical_rows() != plan.estimated_physical_rows()
                    || !data.has_exact_physical_rows()
                    || !data.preserves_physical_rows()
                    || evidence.zone_stat_cost() != Some(EvidenceCost::InMemory)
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
            batch
                .requests
                .push(AggRequest::root(batch.dtype.clone(), request.func.clone()));
            batch.slots.push(slot);
        }
        batches.retain(|batch| !batch.requests.is_empty());
        Ok(Some(Self { batches, counts }))
    }

    /// Group keys and measures combine by zone ordinal, so all fields must
    /// partition the same physical rows in precisely the same way.
    pub(in crate::scan) fn common_bounds(&self, request_count: usize) -> Option<&ZoneBounds> {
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
