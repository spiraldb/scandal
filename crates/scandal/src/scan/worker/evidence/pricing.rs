//! Compute resolves each offer against the scope left by prior proofs.
//! Admission compares its physical targets against live read commitments.

use super::*;
use crate::plan::BoundIndex;

pub(in crate::scan::worker) struct Offer {
    pub(super) idx: usize,
    pub(super) generation: Option<u64>,
    binding: EvidenceBinding,
    zones: Option<EvidenceCost>,
    lookup: Option<(EvidenceCost, Arc<dyn BoundIndex>)>,
    preview: InputPreview,
}

impl Offer {
    pub(super) fn new(
        idx: usize,
        generation: Option<u64>,
        binding: EvidenceBinding,
        zones: Option<EvidenceCost>,
        lookup: Option<(EvidenceCost, Arc<dyn BoundIndex>)>,
        policy: EvidencePolicy,
        preview: impl FnOnce(&EvidenceBinding) -> InputPreview,
    ) -> Self {
        let preview = if binding.needs_preview(policy, zones, lookup.as_ref().map(|p| p.0)) {
            preview(&binding)
        } else {
            InputPreview::default()
        };
        Self {
            idx,
            generation,
            binding,
            zones,
            lookup,
            preview,
        }
    }

    pub(super) fn admit(
        self,
        worker: &ScanWorker,
        context: &SubtreeContext,
        field_path: bool,
    ) -> Acquisition {
        if self
            .generation
            .is_some_and(|g| g != worker.conjunct_dyn_gen(self.idx))
        {
            return Acquisition::Evaluate;
        }
        self.binding.plan_acquisition(
            self.zones,
            self.lookup,
            worker.binding_trace(self.idx, field_path, self.generation),
            worker.price_preview(self.preview, context),
        )
    }
}
