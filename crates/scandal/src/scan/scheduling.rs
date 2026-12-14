//! Rank legal evidence alternatives using current host feedback. A declined
//! index leaves the same compiled predicate for encoded or residual execution.

mod acquisition;
pub(super) use acquisition::{Acquisition, BindingTrace};
pub(super) mod observe;
pub(super) mod turn;

use super::EvidencePolicy;
use super::planner::{EvidenceBinding, ProofStrength};
use crate::compile::evidence::CompiledProof;
use crate::io::IoRequest;
use crate::kernel::ObjectLatencyProfile;
use crate::plan::EvidenceCost;
use crate::plan::{IoCx, PreparedIndex, SecondaryIndex, ZoneSource};
use std::sync::Arc;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;

#[derive(Clone, Copy, Debug)]
pub(super) struct EvidenceCostInputs {
    pub policy: EvidencePolicy,
    pub cold_bytes: u64,
    pub profile: ObjectLatencyProfile,
    pub independent_work: bool,
    pub overlap: Option<IoRequest>,
    pub probe_headroom_bytes: Option<usize>,
    /// The alternative covers every physical input of this filter.
    pub complete_input: bool,
}

/// Evidence admission distinguishes resident operations from probes that
/// can suspend on storage. Both can request compute from the host.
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
    /// No estimated cold bytes remain. This includes an unknown size, a resident
    /// input, or bytes already committed when repricing an offer.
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
    Direct(Arc<dyn SecondaryIndex>, BoundExpression),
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
    pub(super) evidence_cost_inputs: Option<EvidenceCostInputs>,
}

impl EvidenceBinding {
    pub(super) fn evaluate(
        self,
        action: EvidenceAction,
        probe: Option<IndexProbe>,
    ) -> EvidencePlan {
        let index = probe.filter(|_| action.should_probe());
        EvidencePlan {
            decision_id: 0,
            falsify: self.falsify,
            satisfy: self.satisfy,
            strength: self.strength,
            index,
            zone_bytes: None,
            evidence_cost_inputs: None,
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
}

impl EvidenceQueue {
    pub(super) fn push(&mut self, idx: usize, plan: EvidencePlan) {
        self.entries.push((idx, plan));
    }

    pub(super) fn bytes(&self) -> usize {
        let mut shared = 0;
        let mut probes = 0usize;
        for (_, plan) in &self.entries {
            shared = shared.max(plan.zone_bytes.unwrap_or_default());
            probes = probes.saturating_add(plan.index_bytes.unwrap_or_default());
        }
        shared.saturating_add(probes)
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
    pub(super) async fn reprice(
        &mut self,
        io: &mut IoCx<'_>,
        source: Option<&Arc<dyn ZoneSource>>,
        peers: impl FnOnce() -> Option<usize>,
        evidence_observer: Option<&observe::EvidenceObserver>,
    ) -> VortexResult<bool> {
        let (Some(mut cost_inputs), Some(estimated_bytes)) =
            (self.evidence_cost_inputs, self.deferred_bytes())
        else {
            return Ok(true);
        };
        if cost_inputs.policy != EvidencePolicy::Adaptive {
            return Ok(true);
        }
        // The preceding operation may have populated a shared zone table
        // or index. Prepared handles own their original price.
        // Adaptive chooses at most one cold operation. Resident proofs can
        // still yield while an unrelated index remains cold.
        let zones = self.zone_bytes.is_some();
        let cost = if zones {
            let source = source.cloned();
            io.compute(move |_| Ok(source.as_deref().and_then(ZoneSource::zone_stat_cost)))
                .await?
        } else if let Some(IndexProbe::Direct(source, predicate)) = &self.index {
            let source = Arc::clone(source);
            let predicate = predicate.clone();
            io.compute(move |_| Ok(source.index_cost(&predicate)))
                .await?
        } else {
            Some(EvidenceCost::RequiresIo { estimated_bytes })
        };
        let scheduler = io.scheduler();
        if let Some(request) = cost_inputs.overlap
            && scheduler.read_commitment_hint(request)
        {
            cost_inputs.cold_bytes = cost_inputs
                .cold_bytes
                .saturating_sub(request.target.read.len() as u64);
            cost_inputs.overlap = None;
        }
        cost_inputs.price_race(scheduler, peers());
        cost_inputs.independent_work = scheduler.has_io_overlap();
        let action = EvidenceAction::choose(cost, || cost_inputs);
        if let Some(evidence_observer) = evidence_observer {
            evidence_observer.emit(observe::EvidenceEvent::Repriced {
                id: self.decision_id,
                cost_snapshot: cost_inputs.into(),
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
            self.evidence_cost_inputs = Some(cost_inputs);
        } else {
            *bytes = None;
            self.evidence_cost_inputs = None;
        }
        if !action.should_probe() {
            if zones {
                self.falsify = None;
                self.satisfy = None;
            } else {
                self.index = None;
            }
        }
        Ok(self.index.is_some() || self.falsify.is_some() || self.satisfy.is_some())
    }
}

impl EvidenceCostInputs {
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
            probe_headroom_bytes: Some(usize::MAX),
            complete_input: true,
        }
    }

    /// Exact read identity survives changes to admission. Charge both reads
    /// before using overlap to justify an otherwise serial metadata lookup.
    pub(super) fn price_race(&mut self, scheduler: &crate::io::IoScheduler, peers: Option<usize>) {
        self.probe_headroom_bytes = self.overlap.and_then(|request| {
            self.profile = scheduler.latency_profile(request.target.object)?;
            // The probe's object may be opaque. Don't assume that it can
            // run on a different object from the candidate page.
            Self::room(scheduler, request, peers?, 2, self.profile)
        });
    }

    pub(super) fn room(
        scheduler: &crate::io::IoScheduler,
        request: IoRequest,
        peers: usize,
        slots: usize,
        profile: ObjectLatencyProfile,
    ) -> Option<usize> {
        let bytes = request.target.read.len();
        if !profile.is_high_latency()
            || bytes as u64 > Self::round_trip_bytes(profile)
            || scheduler
                .budget()
                .is_some_and(|budget| !budget.can_cache_segment(bytes))
        {
            return None;
        }
        (scheduler.speculative_headroom(request.target.object, slots)? / peers).checked_sub(bytes)
    }

    pub(super) fn race(&self, estimated_bytes: usize) -> Option<IoRequest> {
        (self.policy == EvidencePolicy::Adaptive && estimated_bytes <= self.probe_headroom_bytes?)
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
        evidence_cost_inputs: impl FnOnce() -> EvidenceCostInputs,
    ) -> Self {
        let estimated_bytes = match cost {
            None => return Self::Skip(EvidenceSkip::Unavailable),
            Some(EvidenceCost::InMemory) => return Self::Probe,
            Some(EvidenceCost::RequiresIo { estimated_bytes }) => estimated_bytes,
        };
        let cost_inputs = evidence_cost_inputs();
        match cost_inputs.policy {
            EvidencePolicy::WaitForEvidence => return Self::Defer { estimated_bytes },
            EvidencePolicy::SkipOptionalEvidence => return Self::Skip(EvidenceSkip::Bypassed),
            EvidencePolicy::Adaptive => {}
        }
        let bytes = cost_inputs.cold_bytes;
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
        // (0.6 MiB at the default 30 ms / 100 MiB/s backend profile).
        if cost_inputs.profile.is_high_latency()
            && !cost_inputs.independent_work
            && cost_inputs.race(estimated_bytes).is_none()
            && bytes < EvidenceCostInputs::round_trip_bytes(cost_inputs.profile) / 5
        {
            return Self::Skip(EvidenceSkip::ExtraRoundTrip);
        }
        Self::Defer { estimated_bytes }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::{ByteRead, FetchPriority, IoIntent, ObjectId, ReadTarget};

    #[test]
    fn overlapping_read_or_useful_work_changes_the_same_remote_decision() {
        let pick = |cost_inputs| {
            EvidenceAction::choose(
                Some(EvidenceCost::RequiresIo {
                    estimated_bytes: 32,
                }),
                || cost_inputs,
            )
        };
        let mut cost_inputs = EvidenceCostInputs::test(4096, true);
        assert_eq!(
            pick(cost_inputs),
            EvidenceAction::Skip(EvidenceSkip::ExtraRoundTrip)
        );
        cost_inputs.independent_work = true;
        assert!(pick(cost_inputs).should_probe());
        cost_inputs.independent_work = false;
        cost_inputs.overlap = Some(IoRequest::new(
            ReadTarget::new(ObjectId(0), ByteRead::range(0, 4096)),
            IoIntent::Fetch(FetchPriority::Normal),
        ));
        assert!(pick(cost_inputs).should_probe());
        cost_inputs.cold_bytes = 0;
        assert!(!pick(cost_inputs).should_probe());
        cost_inputs.policy = EvidencePolicy::WaitForEvidence;
        assert!(pick(cost_inputs).should_probe());
        cost_inputs.policy = EvidencePolicy::SkipOptionalEvidence;
        assert!(!pick(cost_inputs).should_probe());
        assert_eq!(
            EvidenceAction::choose(Some(EvidenceCost::InMemory), || unreachable!()),
            EvidenceAction::Probe
        );
    }
}
