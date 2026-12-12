//! Rank legal evidence alternatives using current host feedback. A declined
//! index leaves the same compiled predicate for encoded or residual execution.

use super::EvidencePolicy;
use super::planner::{IndexAction, IndexSkip};
use crate::io::IoRequest;
use crate::kernel::ObjectLatencyProfile;
use crate::plan::EvidenceCost;

#[derive(Clone, Copy)]
pub(super) struct Opportunity {
    pub policy: EvidencePolicy,
    pub cold_bytes: u64,
    pub profile: ObjectLatencyProfile,
    pub independent_work: bool,
    pub overlap: Option<IoRequest>,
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
