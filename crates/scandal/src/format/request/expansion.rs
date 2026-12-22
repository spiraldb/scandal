//! A single generation of the format-facing request and its file-open proofs.
//! Only this module can attach an executable predicate set to a subtree.

use std::ops::Deref;
use std::sync::Arc;

use crate::plan::{ColumnSelection, FieldMaskExt, IoContext};
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::{ExpansionRequest, OpenPredicates};
use crate::compile::program::ResidualConjuncts;
use crate::format::SubtreeDemand;

impl ExpansionRequest {
    /// Resolve top-level physical descriptors after applying subtree proofs.
    /// Ordered traversal also needs its key when the output omits it.
    pub async fn descriptor_columns(
        &self,
        dtype: &DType,
        io: &IoContext<'_>,
    ) -> VortexResult<Arc<[usize]>> {
        let snapshot = self.clone();
        let dtype = dtype.clone();
        io.compute(move |_| {
            let demand = snapshot.demand_for(&dtype);
            let mut fields = demand.field_masks().resolve_struct_indices(&dtype);
            if let Some(order) = snapshot.requirements().ordered
                && !fields.contains(&order.column.0)
            {
                fields.push(order.column.0);
            }
            Ok(fields.into())
        })
        .await
    }

    /// Capture the current generation once, before deriving any subtree demand.
    pub(crate) fn snapshot_predicates(&mut self) {
        self.open = OpenPredicates::snapshot(&self.request.program, self.session());
    }
}

/// The planner caches full demand per schema and generation. Narrowing
/// selects compiled slots from this snapshot without observing live inputs.
#[derive(Debug)]
pub(crate) struct OpenSnapshot {
    source: Arc<ExpansionRequest>,
    demand: Arc<SubtreeDemand>,
}

impl OpenSnapshot {
    pub(crate) fn snapshot(request: &ExpansionRequest, dtype: &DType) -> Self {
        let mut source = request.clone();
        // Keep the schema that gave these masks their ordinals. A file
        // projection replaces it with its physical schema before opening.
        source
            .request
            .table_dtype
            .get_or_insert_with(|| dtype.clone());
        source.snapshot_predicates();
        let demand = source.root_demand(dtype);
        Self {
            source: Arc::new(source),
            demand: Arc::new(demand),
        }
    }

    pub(crate) fn root_dtype<'a>(&'a self, physical: &'a DType) -> &'a DType {
        self.source.request.table_dtype.as_ref().unwrap_or(physical)
    }

    pub(crate) fn residual(
        &self,
        proofs: &ResidualConjuncts<'_>,
        restricted: bool,
    ) -> SubtreeRequest {
        self.residual_for(proofs, restricted, None)
    }

    pub(crate) fn residual_for(
        &self,
        proofs: &ResidualConjuncts<'_>,
        restricted: bool,
        aggregate_inputs: Option<(Vec<usize>, ColumnSelection)>,
    ) -> SubtreeRequest {
        let mut demand = Arc::clone(&self.demand);
        if proofs.has_discharged() || aggregate_inputs.is_some() {
            let program = &self.source.request.program;
            let payload = aggregate_inputs
                .as_ref()
                .map_or(&program.masks.output_cols, |(_, cols)| cols);
            // A generation-specific proof can expire while the file opens.
            let filters = (0..program.conjuncts().len())
                .filter(|&i| program.dyn_updates()[i].is_some() || !proofs.covers(i));
            let masks = self.source.request.table_dtype.as_ref().map(|dtype| {
                program
                    .masks
                    .with_filters(payload, dtype, filters)
                    .to_field_masks(dtype)
            });
            let residual = Arc::make_mut(&mut demand);
            residual.retain_slots(proofs.remaining(), masks);
            if let Some((slots, _)) = aggregate_inputs {
                residual.retain_aggregates(slots);
            }
        }
        if restricted && (!demand.has_opaque_filters() || demand.compaction_allowed()) {
            demand = Arc::new(Arc::unwrap_or_clone(demand).with_row_restriction());
        }
        SubtreeRequest {
            source: Arc::clone(&self.source),
            demand,
        }
    }
}

/// The read-only demand is sufficient for synchronous materialization. Keep
/// the proof binding alongside it while an asynchronous open is pending.
#[derive(Debug)]
pub(crate) struct SubtreeRequest {
    source: Arc<ExpansionRequest>,
    demand: Arc<SubtreeDemand>,
}

impl Deref for SubtreeRequest {
    type Target = SubtreeDemand;

    fn deref(&self) -> &SubtreeDemand {
        &self.demand
    }
}

impl SubtreeRequest {
    pub(crate) fn into_demand(self) -> Arc<SubtreeDemand> {
        self.demand
    }

    pub(crate) fn into_expansion_request(self) -> ExpansionRequest {
        let mut request = Arc::unwrap_or_clone(self.source);
        // Only residual views need a proof subset. Keep each supplied
        // expression paired with its original compiled identity.
        let predicates = self.demand.row_predicates();
        if predicates.len() != request.open_conjuncts().len() {
            request.open = Some(OpenPredicates::residual(&request, predicates));
        }
        request.demand = Some(self.demand);
        request
    }
}

impl ExpansionRequest {
    /// Overrides the advisory worker count passed to a file/subtree expansion.
    pub(crate) fn with_expected_workers(mut self, expected_workers: usize) -> Self {
        self.request.hints.expected_workers = expected_workers.max(1);
        self
    }

    /// A parent window retains its row coordinates and its delete vector.
    pub(crate) fn for_window(&self, dtype: &DType) -> Self {
        let mut child = self.clone().after_file_expansion();
        child.demand = Some(Arc::new(
            Arc::unwrap_or_clone(self.demand_for(dtype)).with_row_restriction(),
        ));
        child.request.requirements.row_address = true;
        child
    }

    /// A delete mask held by the parent needs every original file position.
    /// Suppress all open proofs and emit semantics together in that case.
    #[must_use]
    pub fn for_file(&self, dtype: &DType, has_deletes: bool) -> Self {
        let mut child = self.clone().after_file_expansion();
        let demand = self.demand_for(dtype);
        child.demand = Some(if has_deletes {
            child.open = Some(Arc::new(OpenPredicates::default()));
            Arc::new(demand.masked_child())
        } else {
            demand
        });
        child
    }
}
