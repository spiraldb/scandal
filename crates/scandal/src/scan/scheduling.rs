//! Rank legal evidence alternatives using current host feedback. A declined
//! index leaves the same compiled predicate for encoded or residual execution.

mod acquisition;
pub(super) mod turn;

use super::EvidencePolicy;
use super::planner::{EvidenceBinding, ProofStrength};
use crate::compile::evidence::CompiledProof;
use crate::io::IoRequest;
use crate::kernel::ObjectLatencyProfile;
use crate::plan::EvidenceCost;
use crate::plan::PreparedIndex;
use std::sync::Arc;
use vortex_array::expr::BoundExpression;

#[derive(Clone, Copy, Debug)]
pub(super) struct Opportunity {
    pub policy: EvidencePolicy,
    pub cold_bytes: u64,
    pub profile: ObjectLatencyProfile,
    pub independent_work: bool,
    pub overlap: Option<IoRequest>,
}

/// A pending probe needs an I/O-capable slot. In-memory probes run inline
/// unless the source itself yields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum IndexAction {
    Skip(IndexSkip),
    Probe,
    Defer { estimated_bytes: usize },
}

/// A declined probe keeps the predicate as a residual. Reasons are stable
/// across inline and deferred execution, including in decision replay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum IndexSkip {
    Unavailable,
    UnknownLeafSize,
    TooManyBytes,
    ExtraRoundTrip,
    Bypassed,
}

impl IndexAction {
    pub(super) fn should_probe(self) -> bool {
        !matches!(self, Self::Skip(_))
    }
}

#[derive(Clone, Debug)]
pub(super) enum IndexProbe {
    Prepared(Arc<dyn PreparedIndex>),
    Direct(BoundExpression),
}

#[derive(Clone, Debug)]
pub(super) struct EvidencePlan {
    pub(super) falsify: Option<Arc<CompiledProof>>,
    pub(super) satisfy: Option<Arc<CompiledProof>>,
    pub(super) strength: ProofStrength,
    pub(super) index: Option<IndexProbe>,
    pub(super) deferred_bytes: Option<usize>,
    /// The zone table is shared by all selected proofs on this source.
    pub(super) zone_bytes: usize,
    /// Cold work can lose its benefit after an earlier acquisition completes.
    pub(super) opportunity: Option<Opportunity>,
}

impl EvidenceBinding {
    pub(super) fn evaluate(
        self,
        action: IndexAction,
        prepared: Option<Arc<dyn PreparedIndex>>,
    ) -> EvidencePlan {
        let index = action.should_probe().then(|| match prepared {
            Some(index) => IndexProbe::Prepared(index),
            None => IndexProbe::Direct(self.predicate),
        });
        EvidencePlan {
            falsify: self.falsify,
            satisfy: self.satisfy,
            strength: self.strength,
            index,
            zone_bytes: 0,
            opportunity: None,
            deferred_bytes: match action {
                IndexAction::Defer { estimated_bytes } => Some(estimated_bytes),
                _ => None,
            },
        }
    }
}

/// Execution order and resource accounting for optional evidence. The decision
/// for a later, unissued probe can change while an earlier one is outstanding.
#[derive(Default)]
pub(super) struct EvidenceQueue {
    entries: Vec<(usize, EvidencePlan)>,
    shared: usize,
    probes: usize,
}

impl EvidenceQueue {
    pub(super) fn push(&mut self, idx: usize, plan: EvidencePlan) {
        if plan.index.is_none() && plan.falsify.is_none() && plan.satisfy.is_none() {
            return;
        }
        self.shared = self.shared.max(plan.zone_bytes);
        self.probes = self.probes.saturating_add(
            plan.deferred_bytes
                .unwrap_or_default()
                .saturating_sub(plan.zone_bytes),
        );
        self.entries.push((idx, plan));
    }

    pub(super) fn bytes(&self) -> usize {
        self.shared.saturating_add(self.probes)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn into_ordered(mut self) -> Vec<(usize, EvidencePlan)> {
        self.entries.sort_by_key(|(_, plan)| plan.deferred_bytes);
        self.entries
    }
}

impl EvidencePlan {
    /// Called only before an unissued operation. A probe already in flight
    /// retains its session and completes normally.
    pub(super) fn still_useful(
        &self,
        scheduler: &crate::io::IoScheduler,
        zone_cost: impl FnOnce() -> EvidenceCost,
    ) -> bool {
        let (Some(mut offer), Some(estimated_bytes)) = (self.opportunity, self.deferred_bytes)
        else {
            return true;
        };
        // A preceding proof may have materialized the shared zone table.
        // Reuse it even if a racing data read is now committed.
        if (self.falsify.is_some() || self.satisfy.is_some())
            && zone_cost() == EvidenceCost::InMemory
        {
            return true;
        }
        if offer.policy != EvidencePolicy::Adaptive {
            return true;
        }
        if let Some(request) = offer.overlap {
            if scheduler.read_is_committed(request) {
                offer.cold_bytes = offer
                    .cold_bytes
                    .saturating_sub(request.target.read.len() as u64);
                offer.overlap = None;
            } else if scheduler.prefetch_headroom_bytes() < request.target.read.len()
                || scheduler.in_flight_reads() >= scheduler.limits().concurrency
            {
                offer.overlap = None;
            }
        }
        offer.independent_work = scheduler.has_formable_io() || scheduler.in_flight_reads() > 0;
        IndexAction::choose(Some(EvidenceCost::IoIndex { estimated_bytes }), || offer)
            .should_probe()
    }
}

impl Opportunity {
    #[cfg(test)]
    pub(super) fn test(cold_bytes: u64, remote: bool) -> Self {
        Self {
            policy: EvidencePolicy::Adaptive,
            cold_bytes,
            profile: if remote {
                ObjectLatencyProfile::object_store()
            } else {
                ObjectLatencyProfile::in_memory()
            },
            independent_work: false,
            overlap: None,
        }
    }

    pub(super) fn round_trip_bytes(profile: ObjectLatencyProfile) -> u64 {
        (u128::from(profile.rtt_ns) * u128::from(profile.bandwidth_bytes_per_sec) / 1_000_000_000)
            .min(u128::from(u64::MAX)) as u64
    }
}

impl IndexAction {
    pub(super) fn choose(
        cost: Option<EvidenceCost>,
        opportunity: impl FnOnce() -> Opportunity,
    ) -> Self {
        let estimated_bytes = match cost {
            None => return Self::Skip(IndexSkip::Unavailable),
            Some(EvidenceCost::InMemory) => return Self::Probe,
            Some(EvidenceCost::IoIndex { estimated_bytes }) => estimated_bytes,
        };
        let offer = opportunity();
        match offer.policy {
            EvidencePolicy::AlwaysWait => return Self::Defer { estimated_bytes },
            EvidencePolicy::AlwaysRead => return Self::Skip(IndexSkip::Bypassed),
            EvidencePolicy::Adaptive => {}
        }
        let bytes = offer.cold_bytes;
        if bytes == 0 {
            return Self::Skip(IndexSkip::UnknownLeafSize);
        }
        // A conservative prior until a source has measured rejection rates.
        if estimated_bytes as u64 > bytes / 5 {
            return Self::Skip(IndexSkip::TooManyBytes);
        }
        // A remote probe costs another TTFB on the critical path unless
        // useful work can hide it or a bounded filter read can race it.
        // For an isolated request, require a fifth of the measured BDP
        // (1 MiB at the default 50 ms / 100 MiB/s backend profile).
        if offer.profile.is_high_latency()
            && !offer.independent_work
            && offer.overlap.is_none()
            && bytes < Opportunity::round_trip_bytes(offer.profile) / 5
        {
            return Self::Skip(IndexSkip::ExtraRoundTrip);
        }
        Self::Defer { estimated_bytes }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::{ByteRead, IoIntent, IoRequestId, ObjectId, Priority, ReadTarget};

    #[test]
    fn overlapping_read_or_useful_work_changes_the_same_remote_decision() {
        let pick = |offer| {
            IndexAction::choose(
                Some(EvidenceCost::IoIndex {
                    estimated_bytes: 32,
                }),
                || offer,
            )
        };
        let mut offer = Opportunity::test(4096, true);
        assert_eq!(pick(offer), IndexAction::Skip(IndexSkip::ExtraRoundTrip));
        offer.independent_work = true;
        assert!(pick(offer).should_probe());
        offer.independent_work = false;
        offer.overlap = Some(IoRequest::new(
            IoRequestId(0),
            ReadTarget::new(ObjectId(0), ByteRead::range(0, 4096)),
            IoIntent::Fetch(Priority::Demand),
        ));
        assert!(pick(offer).should_probe());
        offer.cold_bytes = 0;
        assert!(!pick(offer).should_probe());
        offer.policy = EvidencePolicy::AlwaysWait;
        assert!(pick(offer).should_probe());
        offer.policy = EvidencePolicy::AlwaysRead;
        assert!(!pick(offer).should_probe());
        assert_eq!(
            IndexAction::choose(Some(EvidenceCost::InMemory), || unreachable!()),
            IndexAction::Probe
        );
    }
}
