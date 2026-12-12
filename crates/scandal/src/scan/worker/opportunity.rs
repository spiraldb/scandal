//! At the last idle point, let one cold filter page race an outstanding
//! probe. No decode, row selection or predicate discharge happens here.

#[cfg(test)]
mod tests;

use super::*;
use crate::plan::ReadPreview;
use crate::scan::scheduling::{EvidencePlan, Opportunity};
use crate::scan::{EvidenceEvent, EvidencePolicy};
use parking_lot::Mutex;
use std::sync::Weak;
use vortex_array::scalar_fn::builtin::get_item::GetItem;

#[derive(Debug, Copy, Clone, Default)]
pub(super) enum Race {
    #[default]
    Idle,
    Offered {
        id: u64,
        read: IoRequest,
    },
    Armed {
        id: u64,
        read: IoRequest,
    },
    Spent,
}

impl Race {
    fn for_plan(plan: &EvidencePlan) -> Self {
        let Some(read) = plan
            .opportunity
            .and_then(|offer| offer.race(plan.deferred_bytes()?))
        else {
            return Self::Idle;
        };
        Self::Offered {
            id: plan.decision_id,
            read,
        }
    }
}

/// The worker and the future alternate ownership at poll boundaries. A single
/// probe needs no communication. Multiple operations share one revocable offer
/// so each suspension exposes exactly the operation currently being awaited.
#[derive(Debug)]
pub(super) enum Overlap {
    Single(Race),
    Queue(Arc<Mutex<Race>>),
}

impl Overlap {
    pub(super) fn for_queue(
        queue: &[(usize, EvidencePlan)],
        owner: &Arc<Work>,
    ) -> (Self, Publication) {
        match queue {
            [(_, plan)] => (Self::Single(Race::for_plan(plan)), Publication::default()),
            _ if queue
                .iter()
                .any(|(_, p)| p.opportunity.is_some_and(|o| o.overlap.is_some())) =>
            {
                let current = Arc::new(Mutex::new(Race::Idle));
                (
                    Self::Queue(Arc::clone(&current)),
                    Publication {
                        slot: Some(current),
                        owner: Arc::downgrade(owner),
                    },
                )
            }
            _ => (Self::Single(Race::Idle), Publication::default()),
        }
    }

    fn current(&self) -> Race {
        match self {
            Self::Single(state) => *state,
            Self::Queue(state) => *state.lock(),
        }
    }

    fn set(&mut self, next: Race) {
        match self {
            Self::Single(state) => *state = next,
            Self::Queue(state) => *state.lock() = next,
        }
    }
}

#[derive(Default)]
pub(super) struct Publication {
    slot: Option<Arc<Mutex<Race>>>,
    // Handing a suspended task back to its own frontier must not retain the scan.
    owner: Weak<Work>,
}

impl Publication {
    pub(super) fn peers(&self) -> Option<usize> {
        if matches!(*self.slot.as_ref()?.lock(), Race::Spent) {
            return None;
        }
        Some(self.owner.upgrade()?.evidence_peers())
    }

    pub(super) fn publish(&self, plan: &EvidencePlan) {
        if let Some(slot) = &self.slot {
            let mut active = slot.lock();
            if !matches!(*active, Race::Spent) {
                *active = Race::for_plan(plan);
            }
        }
    }
}

impl Work {
    pub(super) fn evidence_peers(&self) -> usize {
        self.active_workers
            .load(Ordering::Relaxed)
            .max(self.options.expected_workers)
            .max(1)
    }
}

impl Worker {
    // Match the bound input by name and type, not by query ordinal. A bare
    // root, nested access or references to multiple physical fields make
    // the price of one column misleading.
    fn preview_field(expr: &BoundExpression, dtype: &DType) -> Option<FieldId> {
        fn visit(expr: &BoundExpression, dtype: &DType, field: &mut Option<FieldId>) -> Option<()> {
            if expr.is_root() {
                return None;
            }
            if expr.as_opt::<GetItem>().is_some() {
                let id = FieldMaskOps::physical_field(expr, dtype)?;
                return (*field.get_or_insert(id) == id).then_some(());
            }
            for child in expr.children() {
                visit(child, dtype, field)?;
            }
            Some(())
        }
        let mut field = None;
        visit(expr, dtype, &mut field)?;
        field
    }

    pub(super) fn opportunity(
        &self,
        data: &Plan,
        fallback: Option<&Plan>,
        live: &RowSet,
        columns: &ColMask,
        predicate: Option<&BoundExpression>,
    ) -> Opportunity {
        let mut offer = Opportunity {
            policy: self.evidence_policy,
            cold_bytes: 0,
            profile: ObjectLatencyProfile::in_memory(),
            independent_work: false,
            overlap: None,
            probe_headroom: None,
        };
        if self.evidence_policy != EvidencePolicy::Adaptive {
            return offer;
        }
        let mut requests = Vec::new();
        let mut can_overlap = fallback.is_none();
        // Deletes can only narrow the physical selection. Price the
        // underlying reads as an upper bound, but wait for visibility
        // before issuing any of them speculatively.
        let mut data = data;
        while let Plan::Deleted { data: child, .. } = data {
            can_overlap = false;
            data = child;
        }
        match data {
            Plan::Leaf(leaf) => {
                let masks = masks_for_plan(data, columns);
                LeaseState::collect_leaf_reads_masked(leaf.as_ref(), live, &masks, &mut requests);
                if requests.is_empty() {
                    return offer;
                }
            }
            Plan::Struct { .. } | Plan::Lazy(_) => {
                let Some(field) =
                    predicate.and_then(|expr| Self::preview_field(expr, data.dtype()))
                else {
                    return offer;
                };
                let preview = match data {
                    Plan::Struct { fields, row_count } => {
                        let child = fields.resident_field(field);
                        if let Some(Plan::Leaf(leaf)) = child.as_deref()
                            && leaf.row_count() == *row_count
                        {
                            let mut reads = Vec::new();
                            LeaseState::collect_leaf_reads_masked(
                                leaf.as_ref(),
                                live,
                                &[FieldMask::All],
                                &mut reads,
                            );
                            Some(ReadPreview::Exact(reads))
                        } else {
                            fields.preview_reads(field, *row_count, live)
                        }
                    }
                    Plan::Lazy(node) if node.has_exact_row_count() => {
                        node.preview_reads(field, node.row_count(), live)
                    }
                    _ => None,
                };
                // Unknown targets retain the existing size heuristic. A known
                // empty set, in contrast, leaves nothing for a probe to save.
                if let Some(preview) = preview {
                    requests = match preview {
                        ReadPreview::Exact(reads) => reads,
                        ReadPreview::Estimate(reads) => {
                            can_overlap = false;
                            reads
                        }
                    };
                    if requests.is_empty() {
                        return offer;
                    }
                }
            }
            Plan::Dict { codes, values, .. } => {
                can_overlap = false;
                let masks = masks_for_plan(data, columns);
                // Price a resident dictionary pair, but leave ordering to the
                // dictionary path. An entirely cached pair saves no I/O.
                if let (Plan::Leaf(codes), Plan::Leaf(values)) = (codes.as_ref(), values.as_ref()) {
                    LeaseState::collect_leaf_reads_masked(
                        codes.as_ref(),
                        live,
                        &masks,
                        &mut requests,
                    );
                    LeaseState::collect_leaf_reads_masked(
                        values.as_ref(),
                        &RowSet::from_range(0..values.row_count()),
                        &masks,
                        &mut requests,
                    );
                    if requests.is_empty() {
                        return offer;
                    }
                }
            }
            _ => {}
        }
        let mut seen = FxHashSet::default();
        let mut profile = None;
        for request in &requests {
            if !matches!(request.intent, IoIntent::Fetch(_))
                || !seen.insert((request.target, request.placement()))
                || self.shared.scheduler.read_is_committed(*request)
            {
                continue;
            }
            let bytes = request.target.read.len();
            offer.cold_bytes = offer.cold_bytes.saturating_add(bytes as u64);
            let Some(backend) = self.shared.scheduler.latency_profile(request.target.object) else {
                continue;
            };
            profile.get_or_insert(backend);
            if can_overlap
                && offer
                    .overlap
                    .is_none_or(|page| bytes < page.target.read.len())
                && request.placement().is_host()
                && backend.is_high_latency()
                && bytes > 0
            {
                offer.overlap = Some(*request);
                profile = Some(backend);
            }
        }
        if requests.is_empty() {
            offer.cold_bytes = live
                .len()
                .saturating_mul(Self::leaf_row_elem_bytes(data, columns));
            if let Some(Plan::Struct { fields, .. }) = fallback
                && let Some(ids) = fields.object_ids()
                && let [id] = ids.as_slice()
            {
                profile = self.shared.scheduler.latency_profile(*id);
            }
        }
        offer.profile = profile.unwrap_or_else(ObjectLatencyProfile::in_memory);
        if offer.overlap.is_some() {
            offer.price_race(&self.shared.scheduler, Some(self.shared.evidence_peers()));
        }
        if offer.profile.is_high_latency() {
            offer.independent_work = self.shared.scheduler.has_formable_io()
                || self.shared.scheduler.in_flight_reads() > 0
                || self.deque.summary().ready_count > 0;
        }
        offer
    }

    pub(super) fn reconsider_evidence(&mut self) {
        // Only called after all available CPU work and new demand have been
        // exhausted. Offer one extra host turn so a ready proof wins first.
        let mut recheck = false;
        let mut issued = false;
        for slot in &mut self.slots {
            let PipelineSlot::PendingEvidence { pending, .. } = slot else {
                continue;
            };
            let (overlap, retained_evidence) = match pending {
                PendingEvidence::Scout { overlap, lease, .. } => {
                    (overlap, &mut lease.lease_evidence)
                }
                PendingEvidence::Lease { overlap, state, .. } => {
                    (overlap, &mut state.lease.lease_evidence)
                }
                PendingEvidence::Column { .. } | PendingEvidence::PreFilterWave { .. } => continue,
            };
            match overlap.current() {
                Race::Idle | Race::Spent => {}
                Race::Offered { id, read } => {
                    overlap.set(Race::Armed { id, read });
                    if let Some(observer) = &self.shared.observer {
                        observer.emit(EvidenceEvent::Armed {
                            id,
                            target: read.target,
                        });
                    }
                    recheck = true;
                }
                Race::Armed { id, read } => {
                    if issued
                        || self.shared.scheduler.in_flight_reads()
                            >= self.shared.scheduler.limits().concurrency
                    {
                        continue;
                    }
                    if self.shared.scheduler.read_is_committed(read) {
                        overlap.set(Race::Idle);
                        continue;
                    }
                    let Some(profile) = self.shared.scheduler.latency_profile(read.target.object)
                    else {
                        continue;
                    };
                    let peers = self.shared.evidence_peers();
                    let available = self.shared.scheduler.prefetch_headroom_bytes() / peers;
                    let bytes = read.target.read.len();
                    if !profile.is_high_latency()
                        || bytes > available
                        || bytes as u64 > Opportunity::round_trip_bytes(profile)
                    {
                        continue;
                    }
                    overlap.set(Race::Spent);
                    // A host may re-poll before it dispatches the probe.
                    // Queue behind demand at prefetch priority in either order.
                    let scope = Arc::new(self.shared.io_scope.child());
                    let mut session = scope.session();
                    let _ = session.submit(read.target, IoIntent::Prefetch);
                    scope.flush(&mut session);
                    retained_evidence.speculative = Some(scope);
                    self.stats.evidence_prefetch_bytes = self
                        .stats
                        .evidence_prefetch_bytes
                        .saturating_add(bytes as u64);
                    if let Some(observer) = &self.shared.observer {
                        observer.emit(EvidenceEvent::Prefetched {
                            id,
                            target: read.target,
                        });
                    }
                    issued = true;
                }
            }
        }
        if recheck {
            self.wake_queue.notify_all();
        }
    }
}

impl Worker {
    pub(super) fn leaf_row_elem_bytes(data: &Plan, filter_cols: &ColMask) -> u64 {
        match data {
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::leaf_row_elem_bytes(data, filter_cols)
            }
            Plan::Dict { codes, .. } => Self::dtype_elem_bytes(&WindowedPlan::dtype(codes)),
            _ => match data.dtype() {
                DType::Struct(sf, _) => {
                    let masks = filter_cols.to_field_masks(data.dtype());
                    let indices = FieldMaskOps::resolve_struct_indices(data.dtype(), &masks);
                    indices
                        .into_iter()
                        .filter_map(|idx| sf.field_by_index(idx))
                        .map(|dt| Self::dtype_elem_bytes(&dt))
                        .sum::<u64>()
                        .max(1)
                }
                dt => Self::dtype_elem_bytes(dt),
            },
        }
    }

    pub(super) fn dtype_elem_bytes(dt: &DType) -> u64 {
        match dt {
            DType::Bool(_) => 1,
            DType::Primitive(pt, _) => u64::try_from(pt.byte_width()).unwrap_or(8),
            DType::Utf8(_) | DType::Binary(_) => 16,
            DType::Decimal(d, _) => {
                if d.precision() <= 18 {
                    8
                } else {
                    16
                }
            }
            DType::FixedSizeBinary(sz, _) => u64::from(*sz),
            DType::FixedSizeList(elem, sz, _) => {
                Self::dtype_elem_bytes(elem).saturating_mul(u64::from(*sz))
            }
            DType::Extension(ext) => Self::dtype_elem_bytes(ext.storage_dtype()),
            _ => 8,
        }
    }
}
