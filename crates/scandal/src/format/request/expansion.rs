//! A single generation of the format-facing query and its file-open proofs.
//! Only this module can attach an executable predicate set to a region.

use std::ops::Deref;
use std::sync::Arc;

use vortex_array::dtype::{DType, FieldMask};

use super::{OpenPredicates, ScanRequest};
use crate::compile::blueprint::ResidualConjuncts;
use crate::plan::ScanQuery;

/// The planner caches one full view per schema and generation. Narrowing
/// selects compiled slots from this snapshot without observing live inputs.
#[derive(Debug)]
pub(crate) struct Expansion {
    source: Arc<ScanRequest>,
    query: Arc<ScanQuery>,
}

impl Expansion {
    pub(crate) fn snapshot(request: &ScanRequest, dtype: &DType) -> Self {
        let mut source = request.clone();
        // Keep the schema that gave these masks their ordinals. A file
        // projection replaces it with its physical schema before opening.
        source.spec.table_dtype.get_or_insert_with(|| dtype.clone());
        source.open = OpenPredicates::snapshot(&source.spec.blueprint, request.session());
        let query = source.root_demand(dtype);
        Self {
            source: Arc::new(source),
            query: Arc::new(query),
        }
    }

    pub(crate) fn root_dtype<'a>(&'a self, physical: &'a DType) -> &'a DType {
        self.source.spec.table_dtype.as_ref().unwrap_or(physical)
    }

    pub(crate) fn residual(&self, proofs: &ResidualConjuncts<'_>, restricted: bool) -> Region {
        let mut view = Arc::clone(&self.query);
        if proofs.has_discharged() {
            Arc::make_mut(&mut view).retain_slots(proofs.remaining());
        }
        if restricted && (!view.has_opaque_filters() || view.compaction_allowed()) {
            view = Arc::new(Arc::unwrap_or_clone(view).with_row_restriction());
        }
        Region {
            source: Arc::clone(&self.source),
            view,
        }
    }
}

/// The read-only view is sufficient for synchronous materialization. Keep
/// the proof binding alongside it while an asynchronous open is pending.
#[derive(Debug)]
pub(crate) struct Region {
    source: Arc<ScanRequest>,
    view: Arc<ScanQuery>,
}

impl Deref for Region {
    type Target = ScanQuery;

    fn deref(&self) -> &ScanQuery {
        &self.view
    }
}

impl Region {
    pub(crate) fn retain_aggregates(&mut self, slots: Vec<usize>, masks: Vec<FieldMask>) {
        Arc::make_mut(&mut self.view).retain_aggregates(slots, masks);
    }

    pub(crate) fn into_view(self) -> Arc<ScanQuery> {
        self.view
    }

    pub(crate) fn into_request(self) -> ScanRequest {
        let mut request = Arc::unwrap_or_clone(self.source);
        // Only residual views need a proof subset. Keep each supplied
        // expression paired with its original compiled identity.
        let predicates = self.view.row_predicates();
        if predicates.len() != request.open_conjuncts().len() {
            request.open = Some(OpenPredicates::residual(&request, predicates));
        }
        request.region = Some(self.view);
        request
    }
}

impl ScanRequest {
    /// A parent window retains its row coordinates and its delete vector.
    pub(crate) fn for_window(&self, dtype: &DType) -> Self {
        let mut child = self.clone().after_file_expansion();
        child.region = Some(Arc::new(
            Arc::unwrap_or_clone(self.query_for(dtype)).with_row_restriction(),
        ));
        child.spec.needs.row_address = true;
        child
    }

    /// A delete mask held by the parent needs every original file position.
    /// Suppress all open proofs and emit semantics together in that case.
    #[must_use]
    pub fn for_file(&self, dtype: &DType, has_deletes: bool) -> Self {
        let mut child = self.clone().after_file_expansion();
        let query = self.query_for(dtype);
        child.region = Some(if has_deletes {
            child.open = Some(Arc::new(OpenPredicates::default()));
            Arc::new(query.masked_child())
        } else {
            query
        });
        child
    }
}
