//! Rank legal evidence alternatives using current host feedback. A declined
//! index leaves the same compiled predicate for encoded or residual execution.

mod acquisition;
pub(super) use acquisition::BindingTrace;
pub(super) mod observe;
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
    pub probe_headroom: Option<usize>,
    /// The alternative covers every physical input of this filter.
    pub complete_input: bool,
}

/// A pending probe needs an I/O-capable slot. In-memory probes run inline
/// unless the source itself yields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvidenceAction {
    Skip(EvidenceSkip),
    Probe,
    Defer { estimated_bytes: usize },
}

/// A declined probe keeps the predicate as a residual. Reasons are stable
/// across inline and deferred execution, including in decision replay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvidenceSkip {
    Unavailable,
    UnknownLeafSize,
    TooManyBytes,
    ExtraRoundTrip,
    Bypassed,
    CheaperAlternative,
}

impl EvidenceAction {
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
    pub(super) decision_id: u64,
    pub(super) falsify: Option<Arc<CompiledProof>>,
    pub(super) satisfy: Option<Arc<CompiledProof>>,
    pub(super) strength: ProofStrength,
    pub(super) index: Option<IndexProbe>,
    index_bytes: Option<usize>,
    /// A single cold zone table serves every selected proof on this source.
    zone_bytes: Option<usize>,
    /// Cold work can lose its benefit after an earlier acquisition completes.
    pub(super) opportunity: Option<Opportunity>,
}

impl EvidenceBinding {
    pub(super) fn evaluate(
        self,
        action: EvidenceAction,
        prepared: Option<Arc<dyn PreparedIndex>>,
    ) -> EvidencePlan {
        let index = action.should_probe().then(|| match prepared {
            Some(index) => IndexProbe::Prepared(index),
            None => IndexProbe::Direct(self.predicate),
        });
        EvidencePlan {
            decision_id: 0,
            falsify: self.falsify,
            satisfy: self.satisfy,
            strength: self.strength,
            index,
            zone_bytes: None,
            opportunity: None,
            index_bytes: match action {
                EvidenceAction::Defer { estimated_bytes } => Some(estimated_bytes),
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
        self.shared = self.shared.max(plan.zone_bytes.unwrap_or_default());
        self.probes = self
            .probes
            .saturating_add(plan.index_bytes.unwrap_or_default());
        self.entries.push((idx, plan));
    }

    pub(super) fn bytes(&self) -> usize {
        self.shared.saturating_add(self.probes)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn into_ordered(mut self) -> Vec<(usize, EvidencePlan)> {
        self.entries.sort_by_key(|(_, plan)| plan.deferred_bytes());
        self.entries
    }
}

impl EvidencePlan {
    pub(super) fn deferred_bytes(&self) -> Option<usize> {
        match (self.zone_bytes, self.index_bytes) {
            (Some(zone), Some(index)) => Some(zone.saturating_add(index)),
            (zone, index) => zone.or(index),
        }
    }

    /// Called only before an unissued operation. A probe already in flight
    /// retains its session and completes normally.
    pub(super) fn reprice(
        &mut self,
        scheduler: &crate::io::IoScheduler,
        source: &dyn crate::plan::EvidenceSource,
        peers: Option<usize>,
        observer: Option<&observe::Observer>,
    ) -> bool {
        let (Some(mut offer), Some(estimated_bytes)) = (self.opportunity, self.deferred_bytes())
        else {
            return true;
        };
        if offer.policy != EvidencePolicy::Adaptive {
            return true;
        }
        // The preceding operation may have populated a shared zone table
        // or index. Prepared handles own their original price.
        // Adaptive chooses at most one cold operation. Resident proofs can
        // still yield while an unrelated index remains cold.
        let zones = self.zone_bytes.is_some();
        let cost = if zones {
            Some(source.zone_stat_cost())
        } else if let Some(IndexProbe::Direct(predicate)) = &self.index {
            source.index_cost(predicate)
        } else {
            Some(EvidenceCost::IoIndex { estimated_bytes })
        };
        if let Some(request) = offer.overlap
            && scheduler.read_is_committed(request)
        {
            offer.cold_bytes = offer
                .cold_bytes
                .saturating_sub(request.target.read.len() as u64);
            offer.overlap = None;
        }
        offer.price_race(scheduler, peers);
        offer.independent_work = scheduler.has_formable_io() || scheduler.in_flight_reads() > 0;
        let action = EvidenceAction::choose(cost, || offer);
        if let Some(observer) = observer {
            observer.emit(observe::EvidenceEvent::Repriced {
                id: self.decision_id,
                price: offer.into(),
                cost,
                zones,
                action,
            });
        }
        let bytes = if zones {
            &mut self.zone_bytes
        } else {
            &mut self.index_bytes
        };
        if let EvidenceAction::Defer { estimated_bytes } = action {
            *bytes = Some(estimated_bytes);
            self.opportunity = Some(offer);
        } else {
            *bytes = None;
            self.opportunity = None;
        }
        if !action.should_probe() {
            if zones {
                self.falsify = None;
                self.satisfy = None;
            } else {
                self.index = None;
            }
        }
        self.index.is_some() || self.falsify.is_some() || self.satisfy.is_some()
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
            probe_headroom: Some(usize::MAX),
            complete_input: true,
        }
    }

    /// Exact read identity survives changes to admission. Charge both reads
    /// before using overlap to justify an otherwise serial metadata lookup.
    pub(super) fn price_race(&mut self, scheduler: &crate::io::IoScheduler, peers: Option<usize>) {
        self.probe_headroom = self.overlap.and_then(|request| {
            self.profile = scheduler.latency_profile(request.target.object)?;
            let slots = scheduler
                .limits()
                .concurrency
                .saturating_sub(scheduler.in_flight_reads());
            if slots < 2 {
                return None;
            }
            Self::room(scheduler, request, peers?)
        });
    }

    pub(super) fn room(
        scheduler: &crate::io::IoScheduler,
        request: IoRequest,
        peers: usize,
    ) -> Option<usize> {
        let bytes = request.target.read.len();
        let profile = scheduler.latency_profile(request.target.object)?;
        if !profile.is_high_latency()
            || bytes as u64 > Self::round_trip_bytes(profile)
            || scheduler
                .budget()
                .is_some_and(|budget| !budget.can_cache_segment(bytes))
        {
            return None;
        }
        (scheduler.prefetch_headroom_bytes() / peers).checked_sub(bytes)
    }

    pub(super) fn race(&self, estimated_bytes: usize) -> Option<IoRequest> {
        (self.policy == EvidencePolicy::Adaptive && estimated_bytes <= self.probe_headroom?)
            .then_some(self.overlap?)
    }

    pub(super) fn round_trip_bytes(profile: ObjectLatencyProfile) -> u64 {
        (u128::from(profile.rtt_ns) * u128::from(profile.bandwidth_bytes_per_sec) / 1_000_000_000)
            .min(u128::from(u64::MAX)) as u64
    }
}

impl EvidenceAction {
    pub(super) fn choose(
        cost: Option<EvidenceCost>,
        opportunity: impl FnOnce() -> Opportunity,
    ) -> Self {
        let estimated_bytes = match cost {
            None => return Self::Skip(EvidenceSkip::Unavailable),
            Some(EvidenceCost::InMemory) => return Self::Probe,
            Some(EvidenceCost::IoIndex { estimated_bytes }) => estimated_bytes,
        };
        let offer = opportunity();
        match offer.policy {
            EvidencePolicy::AlwaysWait => return Self::Defer { estimated_bytes },
            EvidencePolicy::AlwaysRead => return Self::Skip(EvidenceSkip::Bypassed),
            EvidencePolicy::Adaptive => {}
        }
        let bytes = offer.cold_bytes;
        if bytes == 0 {
            return Self::Skip(EvidenceSkip::UnknownLeafSize);
        }
        // A conservative prior until a source has measured rejection rates.
        if estimated_bytes as u64 > bytes / 5 {
            return Self::Skip(EvidenceSkip::TooManyBytes);
        }
        // A remote probe costs another TTFB on the critical path unless
        // useful work can hide it or a bounded filter read can race it.
        // For an isolated request, require a fifth of the measured BDP
        // (1 MiB at the default 50 ms / 100 MiB/s backend profile).
        if offer.profile.is_high_latency()
            && !offer.independent_work
            && offer.race(estimated_bytes).is_none()
            && bytes < Opportunity::round_trip_bytes(offer.profile) / 5
        {
            return Self::Skip(EvidenceSkip::ExtraRoundTrip);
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
            EvidenceAction::choose(
                Some(EvidenceCost::IoIndex {
                    estimated_bytes: 32,
                }),
                || offer,
            )
        };
        let mut offer = Opportunity::test(4096, true);
        assert_eq!(
            pick(offer),
            EvidenceAction::Skip(EvidenceSkip::ExtraRoundTrip)
        );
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
            EvidenceAction::choose(Some(EvidenceCost::InMemory), || unreachable!()),
            EvidenceAction::Probe
        );
    }
}
