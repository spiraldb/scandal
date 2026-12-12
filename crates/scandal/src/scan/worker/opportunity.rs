//! At the last idle point, let one cold filter page race an outstanding
//! probe. No decode, row selection or predicate discharge happens here.

use super::*;
use crate::compile::QueryMasks;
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
        predicate: Option<&BoundExpression>,
    ) -> Opportunity {
        let mut offer = Opportunity {
            policy: self.evidence_policy,
            cold_bytes: 0,
            profile: ObjectLatencyProfile::in_memory(),
            independent_work: false,
            overlap: None,
        };
        if self.evidence_policy != EvidencePolicy::Adaptive {
            return offer;
        }
        let mut requests = Vec::new();
        // Scout pricing must not call fields(), validity() or materialize().
        // Only a named whole field with a resident leaf shares these coordinates.
        // Query ordinals need not match physical ordinals. Resolve the current
        // predicate by name, including when it is a dynamic snapshot.
        let masks = match (data, predicate) {
            (Plan::Struct { .. }, Some(expr)) => QueryMasks::referenced_field_masks(expr),
            _ => masks_for_plan(data, columns),
        };
        match data {
            Plan::Leaf(leaf) => {
                LeaseState::collect_leaf_reads_masked(leaf.as_ref(), live, &masks, &mut requests);
                if requests.is_empty() {
                    return offer;
                }
            }
            Plan::Struct { fields, row_count } => {
                let [FieldMask::Exact(path) | FieldMask::Prefix(path)] = masks.as_slice() else {
                    return offer;
                };
                let [Field::Name(name)] = path.parts() else {
                    return offer;
                };
                if let Some(sf) = fields.dtype().as_struct_fields_opt()
                    && let Some(idx) = sf.find(name)
                    && let Some(child) = fields.resident_field(FieldId(idx))
                    && let Plan::Leaf(leaf) = child.as_ref()
                    && leaf.row_count() == *row_count
                {
                    LeaseState::collect_leaf_reads_masked(
                        leaf.as_ref(),
                        live,
                        &[FieldMask::All],
                        &mut requests,
                    );
                    if requests.is_empty() {
                        return offer;
                    }
                }
            }
            Plan::Dict { codes, values, .. } => {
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
                || self.scheduler.read_is_committed(*request)
            {
                continue;
            }
            let bytes = request.target.read.len();
            offer.cold_bytes = offer.cold_bytes.saturating_add(bytes as u64);
            let Some(backend) = self.scheduler.latency_profile(request.target.object) else {
                continue;
            };
            profile.get_or_insert(backend);
            if fallback.is_none()
                && matches!(data, Plan::Leaf(_) | Plan::Struct { .. })
                && offer.overlap.is_none()
                && request.placement().is_host()
                && backend.is_high_latency()
                && self.scheduler.limits().concurrency > 1
                && bytes > 0
                && bytes <= self.overlap_grant(backend)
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
                profile = self.scheduler.latency_profile(*id);
            }
        }
        offer.profile = profile.unwrap_or_else(ObjectLatencyProfile::in_memory);
        if offer.profile.is_high_latency() {
            offer.independent_work = self.scheduler.has_formable_io()
                || self.scheduler.in_flight_reads() > 0
                || self.deque.summary().ready_count > 0;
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
                PendingEvidence::Scout {
                    overlap,
                    retained_evidence,
                    ..
                } => (overlap, retained_evidence),
                PendingEvidence::Lease { overlap, state, .. } => {
                    (overlap, &mut state.lease.lease_evidence)
                }
                PendingEvidence::Column { .. } | PendingEvidence::PreFilterWave { .. } => continue,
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
                    if !profile.is_high_latency()
                        || bytes > available
                        || bytes as u64 > Opportunity::round_trip_bytes(profile)
                    {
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

impl Worker {
    pub(super) fn leaf_row_elem_bytes(data: &Plan, filter_cols: &ColMask) -> u64 {
        match data {
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::leaf_row_elem_bytes(data, filter_cols)
            }
            Plan::Dict { codes, .. } => Self::dtype_elem_bytes(&WindowedPlan::dtype(codes)),
            _ => match plan_dtype(data) {
                Some(DType::Struct(sf, _)) => {
                    let masks = filter_cols.to_field_masks(data.dtype());
                    let indices = FieldMaskOps::resolve_struct_indices(data.dtype(), &masks);
                    indices
                        .into_iter()
                        .filter_map(|idx| sf.field_by_index(idx))
                        .map(|dt| Self::dtype_elem_bytes(&dt))
                        .sum::<u64>()
                        .max(1)
                }
                Some(dt) => Self::dtype_elem_bytes(dt),
                None => 4,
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
