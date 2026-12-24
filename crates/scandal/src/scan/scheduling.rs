//! Rank legal evidence alternatives using current host feedback. A declined
//! index leaves the same compiled predicate for encoded or residual execution.

mod acquisition;
pub(super) use acquisition::{Acquisition, BindingTrace};
pub(super) mod observe;
pub(super) mod turn;

use super::EvidencePolicy;
use super::planner::{EvidenceBinding, ProofStrength};
use crate::compile::evidence::CompiledProof;
use crate::io::{FetchPriority, IoIntent, IoRequest, IoScheduler, ReadTarget};
use crate::kernel::ObjectLatencyProfile;
use crate::plan::{BoundIndex, ColumnSelection, EvidenceCost, IoContext, ZoneSource};
use rustc_hash::FxHashSet;
use std::sync::Arc;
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
    #[must_use]
    pub fn should_probe(self) -> bool {
        !matches!(self, Self::Skip(_))
    }
}

impl EvidencePolicy {
    /// Compare the uncommitted inputs of an optional proof with the
    /// projected bytes it could eliminate. Stop visiting payload as soon
    /// as the lower bound on savings is sufficient to admit the proof.
    pub(crate) fn admits_reads(
        self,
        scheduler: &IoScheduler,
        targets: &[ReadTarget],
        payload: impl FnOnce(&mut dyn FnMut(ReadTarget) -> bool),
    ) -> bool {
        if self == Self::WaitForEvidence || targets.is_empty() {
            return true;
        }
        let mut seen = FxHashSet::default();
        let mut missing = |target| {
            seen.insert(target)
                && !scheduler.read_commitment_hint(IoRequest::new(
                    target,
                    IoIntent::Fetch(FetchPriority::Normal),
                ))
        };
        let mut cold = targets.iter().copied().filter(|&target| missing(target));
        let Some(first) = cold.next() else {
            return true;
        };
        let estimated_bytes =
            cold.fold(first.read.len(), |sum, t| sum.saturating_add(t.read.len()));
        let mut inputs = EvidenceCostInputs {
            policy: self,
            cold_bytes: 0,
            profile: scheduler
                .latency_profile(first.object)
                .unwrap_or_else(ObjectLatencyProfile::in_memory),
            independent_work: scheduler.has_io_overlap(),
            overlap: None,
            probe_headroom_bytes: None,
            complete_input: false,
        };
        let mut admitted = false;
        payload(&mut |target| {
            if missing(target) {
                inputs.cold_bytes = inputs.cold_bytes.saturating_add(target.read.len() as u64);
                admitted = EvidenceAction::choose(
                    Some(EvidenceCost::RequiresIo { estimated_bytes }),
                    || inputs,
                )
                .should_probe();
            }
            admitted
        });
        admitted
    }
}

#[derive(Clone, Debug)]
pub(super) struct EvidencePlan {
    pub(super) decision_id: u64,
    pub(super) columns: ColumnSelection,
    pub(super) falsify: Option<Arc<CompiledProof>>,
    pub(super) satisfy: Option<Arc<CompiledProof>>,
    pub(super) strength: ProofStrength,
    pub(super) index: Option<Arc<dyn BoundIndex>>,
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
        probe: Option<Arc<dyn BoundIndex>>,
    ) -> EvidencePlan {
        let index = probe.filter(|_| action.should_probe());
        EvidencePlan {
            decision_id: 0,
            columns: self.columns,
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
        io: &mut IoContext<'_>,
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
        // or index. Always query zone stats column-scoped and bound index
        // cost live so cached filters immediately see `EvidenceCost::InMemory`.
        // Adaptive chooses at most one cold operation. Resident proofs can
        // still yield while an unrelated index remains cold.
        let zones = self.zone_bytes.is_some();
        let cost = if zones {
            let source = source.cloned();
            let columns = self.columns.clone();
            io.compute(move |_| Ok(source.as_deref().and_then(|s| s.zone_stat_cost(&columns))))
                .await?
        } else if let Some(bound) = &self.index {
            let bound = Arc::clone(bound);
            io.compute(move |_| Ok(bound.cost())).await?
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
            || bytes as u64 > profile.round_trip_bytes()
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
            && bytes < cost_inputs.profile.round_trip_bytes() / 5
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

    #[test]
    fn reprice_uses_column_scoped_zone_stat_cost() -> VortexResult<()> {
        use futures::FutureExt as _;
        use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};

        use crate::compile::ScanProgram;
        use crate::io::{IoLimits, IoScheduler};
        use crate::plan::{FieldOrdinal, ZoneBounds, col, lit, lt};
        use crate::scan::planner::EvidenceScope;

        #[derive(Debug)]
        struct PerColZones(DType);

        impl ZoneSource for PerColZones {
            fn zone_bounds(&self) -> ZoneBounds {
                ZoneBounds::Fixed {
                    rows_per_zone: 16,
                    row_count: 16,
                }
            }

            fn zone_stat_cost(&self, columns: &ColumnSelection) -> Option<EvidenceCost> {
                if columns.is_all() {
                    // Whole-table cost exceeds cold_bytes / 5 and would falsely skip!
                    Some(EvidenceCost::RequiresIo {
                        estimated_bytes: 1_000_000,
                    })
                } else if columns.contains_field(FieldOrdinal(1), &self.0) {
                    Some(EvidenceCost::RequiresIo {
                        estimated_bytes: 32,
                    })
                } else {
                    Some(EvidenceCost::InMemory)
                }
            }
        }

        let dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let dtype = DType::Struct(
            StructFields::new(FieldNames::from(["a", "b"]), vec![dt.clone(), dt]),
            Nullability::NonNullable,
        );
        let program =
            ScanProgram::project_all(&dtype, Some(lt(col("b"), lit(7_i64)).bind(&dtype)?));
        let binding = EvidenceScope::Root
            .bind(0, &program.conjuncts[0], None, &[])
            .unwrap();
        let source: Arc<dyn ZoneSource> = Arc::new(PerColZones(dtype));
        let Acquisition::Probe(mut plan) = binding.plan_acquisition(
            source.zone_stat_cost(&program.conjuncts[0].filter_cols),
            None,
            None,
            EvidenceCostInputs::test(4096, false),
        ) else {
            panic!("expected deferred zone plan");
        };
        assert_eq!(plan.deferred_bytes(), Some(32));

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let kept = plan
            .reprice(&mut io, Some(&source), || None, None)
            .now_or_never()
            .expect("inline reprice")?;
        assert!(
            kept,
            "column-scoped reprice must NOT falsely skip on all-columns cost"
        );
        assert!(plan.falsify.is_some());
        assert_eq!(plan.deferred_bytes(), Some(32));
        Ok(())
    }

    #[test]
    fn reprice_queries_bound_index_cost_live() -> VortexResult<()> {
        use std::ops::Range;
        use std::sync::atomic::{AtomicBool, Ordering};

        use futures::FutureExt as _;
        use futures::future::BoxFuture;
        use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};

        use crate::compile::ScanProgram;
        use crate::io::{IoLimits, IoScheduler};
        use crate::plan::{IndexEvidence, col, eq, lit};
        use crate::scan::planner::EvidenceScope;

        #[derive(Debug)]
        struct LiveBound(Arc<AtomicBool>);

        impl BoundIndex for LiveBound {
            fn cost(&self) -> Option<EvidenceCost> {
                if self.0.load(Ordering::Acquire) {
                    Some(EvidenceCost::InMemory)
                } else {
                    Some(EvidenceCost::RequiresIo {
                        estimated_bytes: 64,
                    })
                }
            }

            fn eval<'a>(
                &'a self,
                _: Range<u64>,
                _: &'a mut IoContext<'_>,
            ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
                Box::pin(async { Ok(IndexEvidence::Unknown) })
            }
        }

        let dtype = DType::Struct(
            StructFields::new(
                FieldNames::from(["k"]),
                vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
            ),
            Nullability::NonNullable,
        );
        let program =
            ScanProgram::project_all(&dtype, Some(eq(col("k"), lit(42_i64)).bind(&dtype)?));
        let binding = EvidenceScope::Root
            .bind(0, &program.conjuncts[0], None, &[])
            .unwrap();
        let cached = Arc::new(AtomicBool::new(false));
        let bound: Arc<dyn BoundIndex> = Arc::new(LiveBound(Arc::clone(&cached)));
        let Acquisition::Probe(mut plan) = binding.plan_acquisition(
            None,
            Some((bound.cost().unwrap(), bound)),
            None,
            EvidenceCostInputs::test(4096, false),
        ) else {
            panic!("expected deferred index plan");
        };
        assert_eq!(plan.deferred_bytes(), Some(64));

        // Simulate an earlier conjunct populating the shared Bloom cache.
        cached.store(true, Ordering::Release);

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let kept = plan
            .reprice(&mut io, None, || None, None)
            .now_or_never()
            .expect("inline reprice")?;
        assert!(kept);
        assert!(plan.index.is_some());
        assert_eq!(
            plan.deferred_bytes(),
            None,
            "reprice must observe live transition RequiresIo -> InMemory"
        );
        Ok(())
    }
}
