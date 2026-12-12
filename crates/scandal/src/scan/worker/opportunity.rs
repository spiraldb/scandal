//! At the last idle point, let one cold filter page race an outstanding
//! probe. No decode, row selection or predicate discharge happens here.

use super::*;
use crate::scan::EvidencePolicy;
use crate::scan::scheduling::Opportunity;

#[derive(Debug, Default)]
pub(super) enum Overlap {
    #[default]
    Disabled,
    Offered(IoRequest),
    Armed(IoRequest),
}

impl Worker {
    pub(super) fn opportunity(
        &self,
        data: &Plan,
        fallback: Option<&Plan>,
        live: &RowSet,
        columns: &ColMask,
    ) -> Opportunity {
        let mut offer = Opportunity {
            policy: self.evidence_policy,
            cold_bytes: 0,
            profile: ObjectLatencyProfile::in_memory(),
            independent_work: false,
            overlap_bytes: 0,
        };
        if self.evidence_policy != EvidencePolicy::Adaptive {
            return offer;
        }
        let mut requests = Vec::new();
        // Inspect only the candidate filter fields. Never enumerate a lazy
        // table to estimate the cost of its index.
        if !matches!(data, Plan::Sequence(_) | Plan::Concat { .. }) {
            let state = LeaseState::new(
                Lease::new(
                    0..0,
                    RowSet::empty(),
                    Arc::new(Plan::Empty { dtype: DType::Null }),
                ),
                SatisfactionVec::new(),
            );
            if state
                .collect_reads_masked(
                    &self.planner.request.blueprint,
                    data,
                    live,
                    columns,
                    &mut requests,
                )
                .is_err()
            {
                requests.clear();
            }
        }
        let mut seen = FxHashSet::default();
        let mut profile = None;
        for request in &requests {
            if seen.insert((request.target, request.placement()))
                && !self.scheduler.read_is_committed(*request)
            {
                profile = profile.or_else(|| self.scheduler.latency_profile(request.target.object));
                offer.cold_bytes = offer
                    .cold_bytes
                    .saturating_add(request.target.read.len() as u64);
            }
        }
        if requests.is_empty() {
            offer.cold_bytes = live
                .len()
                .saturating_mul(Self::leaf_row_elem_bytes(data, columns));
            profile = fallback
                .and_then(WindowedPlan::discover_single_object)
                .and_then(|id| self.scheduler.latency_profile(id));
        }
        offer.profile = profile.unwrap_or_else(ObjectLatencyProfile::in_memory);
        if offer.profile.is_high_latency() {
            offer.independent_work = self.scheduler.has_formable_io()
                || self.scheduler.in_flight_reads() > 0
                || self.deque.summary().ready_count > 0;
            if fallback.is_none()
                && matches!(data, Plan::Leaf(_))
                && requests.len() == 1
                && self.scheduler.limits().concurrency > 1
            {
                offer.overlap_bytes = self.overlap_grant(offer.profile);
            }
        }
        offer
    }

    fn overlap_grant(&self, profile: ObjectLatencyProfile) -> usize {
        let peers = self
            .active_workers
            .load(Ordering::Relaxed)
            .max(self.expected_workers)
            .max(1);
        let headroom = self.scheduler.prefetch_headroom_bytes() / peers;
        headroom.min(Opportunity::round_trip_bytes(profile) as usize)
    }

    pub(super) fn overlap_candidate(&self, data: &Plan, estimated_bytes: usize) -> Overlap {
        let Plan::Leaf(leaf) = data else {
            return Overlap::Disabled;
        };
        if self.evidence_policy != EvidencePolicy::Adaptive
            || estimated_bytes == 0
            || self.scheduler.limits().concurrency < 2
        {
            return Overlap::Disabled;
        }
        let mut reads = Vec::new();
        leaf.reads(&RowSet::from_range(0..leaf.row_count()), &mut reads);
        let [read] = reads.as_slice() else {
            return Overlap::Disabled;
        };
        if read.placement().is_host()
            && matches!(read.intent, IoIntent::Fetch(_))
            && self
                .scheduler
                .latency_profile(read.target.object)
                .is_some_and(|p| p.is_high_latency())
        {
            return Overlap::Offered(*read);
        }
        Overlap::Disabled
    }

    pub(super) fn reconsider_evidence(&mut self) {
        // Only called after all available CPU work and new demand have been
        // exhausted. Offer one extra host turn so a ready proof wins first.
        let mut recheck = false;
        let mut issued = false;
        for slot in &mut self.slots {
            let PipelineSlot::PendingEvidence {
                pending:
                    PendingEvidence::Scout {
                        overlap,
                        retained_evidence,
                        ..
                    },
                ..
            } = slot
            else {
                continue;
            };
            match overlap {
                Overlap::Disabled => {}
                Overlap::Offered(read) => {
                    *overlap = Overlap::Armed(*read);
                    recheck = true;
                }
                Overlap::Armed(read) => {
                    if issued
                        || self.scheduler.in_flight_reads() >= self.scheduler.limits().concurrency
                    {
                        continue;
                    }
                    let read = *read;
                    if self.scheduler.read_is_committed(read) {
                        *overlap = Overlap::Disabled;
                        continue;
                    }
                    let Some(profile) = self.scheduler.latency_profile(read.target.object) else {
                        continue;
                    };
                    let peers = self
                        .active_workers
                        .load(Ordering::Relaxed)
                        .max(self.expected_workers)
                        .max(1);
                    let available = self.scheduler.prefetch_headroom_bytes() / peers;
                    let bytes = read.target.read.len();
                    if bytes > available || bytes as u64 > Opportunity::round_trip_bytes(profile) {
                        continue;
                    }
                    *overlap = Overlap::Disabled;
                    // A host may re-poll before it dispatches the probe.
                    // Queue behind demand at prefetch priority in either order.
                    let scope = Arc::new(self.scheduler.scope());
                    let mut session = self.scheduler.session(&scope);
                    let _ = session.submit(read.target, IoIntent::Prefetch);
                    self.scheduler.flush(&mut session, Some(&scope));
                    retained_evidence.speculative = Some(scope);
                    self.stats.evidence_prefetch_bytes = self
                        .stats
                        .evidence_prefetch_bytes
                        .saturating_add(bytes as u64);
                    issued = true;
                }
            }
        }
        if recheck {
            self.wake_queue.notify_all();
        }
    }
}
