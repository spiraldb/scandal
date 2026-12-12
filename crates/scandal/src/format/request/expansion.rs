//! A single generation of the format-facing query and its file-open proofs.
//! Only this module can attach an executable predicate set to a region.

use std::ops::Deref;
use std::sync::Arc;

use smallvec::SmallVec;
use vortex_array::dtype::DType;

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
        source.open = OpenPredicates::snapshot(&source.blueprint);
        let filters = source
            .open_conjuncts()
            .iter()
            .map(|c| c.eval.clone())
            .collect();
        let query = source.restrict(ScanQuery::from_snapshots(
            &source.blueprint,
            source.table_dtype.as_ref().unwrap_or(dtype),
            filters,
        ));
        Self {
            source: Arc::new(source),
            query: Arc::new(query),
        }
    }

    pub(crate) fn residual(&self, proofs: &ResidualConjuncts<'_>, restricted: bool) -> Region {
        let mut view = Arc::clone(&self.query);
        let slots = proofs.has_discharged().then(|| {
            let slots: SmallVec<[usize; 4]> = proofs.remaining().collect();
            let snapshot = self.source.open_conjuncts();
            Arc::make_mut(&mut view).filters = slots
                .iter()
                .map(|&slot| snapshot[slot].eval.clone())
                .collect();
            slots
        });
        if restricted && (!view.has_opaque_filters || view.compaction_allowed()) {
            view = Arc::new(Arc::unwrap_or_clone(view).with_row_restriction());
        }
        Region {
            source: Arc::clone(&self.source),
            view,
            slots,
        }
    }
}

/// The read-only view is sufficient for synchronous materialization. Keep
/// the proof binding alongside it while an asynchronous open is pending.
#[derive(Debug)]
pub(crate) struct Region {
    source: Arc<ScanRequest>,
    view: Arc<ScanQuery>,
    slots: Option<SmallVec<[usize; 4]>>,
}

impl Deref for Region {
    type Target = ScanQuery;

    fn deref(&self) -> &ScanQuery {
        &self.view
    }
}

impl Region {
    pub(crate) fn into_view(self) -> Arc<ScanQuery> {
        self.view
    }

    pub(crate) fn into_request(self) -> ScanRequest {
        let mut request = Arc::unwrap_or_clone(self.source);
        request.region = Some(self.view);
        if let Some(slots) = self.slots {
            // Materializing a sequence needs only the view. Compile the
            // reduced proof set only when a file actually opens.
            request.open = Some(OpenPredicates::residual(
                &request.blueprint,
                request.open_conjuncts(),
                &slots,
            ));
        }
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
            Arc::new(ScanQuery::from_field_masks(query.field_masks.clone()).with_row_restriction())
        } else {
            query
        });
        child
    }
}
