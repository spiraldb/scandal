//! Opening evidence can eliminate partitions before they are constructed.
//! Only the planner sees predicates. A format resolves a single physical
//! statistics input without deciding what the next input should be.
use std::iter;
use std::ops::Range;
use std::sync::Arc;

use rustc_hash::FxHashSet;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_error::VortexResult;
use vortex_expr::stats::stat_fn::StatFn;
use vortex_session::VortexSession;

use super::resident::ResidentSelection;
use crate::compile::CompiledConjunct;
use crate::compile::evidence::{CompiledProof, ProofBatch, ProofColumn, ResidentProof, ZoneFacts};
use crate::format::ExpansionRequest;
use crate::io::ObjectId;
use crate::kernel::ObjectLatencyProfile;
use crate::plan::{
    BooleanOperator, EvidenceCost, FieldOrdinal, IoContext, RowSet, ValueBound, ZoneSource,
};
use crate::scan::EvidencePolicy;
use crate::scan::scheduling::EvidenceAction;

#[cfg(test)]
mod tests;

/// Only ranges that still contain candidates can require more evidence.
pub struct ZoneDemand<'a> {
    pub(super) live: &'a RowSet,
    pub(super) policy: EvidencePolicy,
    pub(super) width: usize,
    pub(super) session: &'a VortexSession,
}

impl<'a> ZoneDemand<'a> {
    /// Surviving physical row positions that still need evidence.
    #[must_use]
    pub const fn live(&self) -> &'a RowSet {
        self.live
    }

    /// Active optional-evidence admission policy for this resolution.
    #[must_use]
    pub const fn policy(&self) -> EvidencePolicy {
        self.policy
    }

    /// Maximum concurrent child evidence fetches allowed for this input.
    #[must_use]
    pub const fn width(&self) -> usize {
        self.width
    }

    /// Session used to decode statistics tables.
    #[must_use]
    pub const fn session(&self) -> &'a VortexSession {
        self.session
    }
}

/// File-relative physical facts. Unknown ranges stay unknown after alignment.
pub trait ZoneInputs: Sync {
    type Descriptor: Send + Sync;

    /// Describe a physical input without acquiring it. None means no usable statistics.
    fn describe(&self, input: &BoundExpression) -> VortexResult<Option<Self::Descriptor>>;

    /// Whether resolving this descriptor requires no transfer.
    fn resident(_descriptor: &Self::Descriptor) -> bool {
        true
    }

    /// Opt in to resolving a mixed descriptor under SkipOptionalEvidence.
    /// The provider must use ZoneDemand::resolve to omit cold tables.
    fn has_resident_parts(&self, _descriptor: &Self::Descriptor) -> bool {
        false
    }

    /// Reject requests known to be absent before loading the table.
    fn supports(_descriptor: &Self::Descriptor, _agg: &AggregateFnRef) -> bool {
        true
    }

    /// Narrow a descriptor for a single aggregate. Mixed inputs can omit
    /// tables that would only provide facts for other aggregates.
    fn for_aggregate(
        descriptor: Self::Descriptor,
        agg: &AggregateFnRef,
    ) -> Option<Self::Descriptor> {
        Self::supports(&descriptor, agg).then_some(descriptor)
    }

    /// Backing object for latency-profile and payload-size ROI gating on cold parts.
    fn cold_object(&self) -> Option<ObjectId> {
        None
    }

    /// Estimated physical bytes required to acquire the cold parts of `descriptor`
    /// (`None` when resident or unknown).
    fn cold_evidence_bytes(&self, _descriptor: &Self::Descriptor) -> Option<usize> {
        None
    }

    /// Estimated payload bytes (`cold_bytes`) that pruning can avoid reading.
    /// Defaults to `io.scheduler().object_len(object)` when [`Self::cold_object`] is `Some`.
    fn estimated_payload_bytes(&self, _io: &IoContext<'_>) -> Option<u64> {
        None
    }

    fn column(
        &self,
        input: &BoundExpression,
        descriptor: &Self::Descriptor,
        demand: &ZoneDemand<'_>,
        io: &mut IoContext<'_>,
    ) -> impl Future<Output = VortexResult<Option<ProofColumn>>> + Send;
}

/// Surviving file-relative windows and their cardinality.
#[derive(Default)]
pub struct PrunedWindows {
    pub windows: Vec<Range<u64>>,
    pub rows: u64,
    pub static_zones: u64,
    pub dynamic_zones: u64,
}

impl PrunedWindows {
    #[must_use]
    pub fn all(rows: u64) -> Self {
        Self {
            windows: iter::once(0..rows).collect(),
            rows,
            ..Self::default()
        }
    }
}

/// Bound to a single expansion. Cache physical facts and misses across
/// independent conjuncts, never the result of evaluating a live expression.
pub struct OpeningEvidence<'a, S: ZoneInputs> {
    rows: u64,
    dtype: &'a DType,
    whole: Option<Arc<dyn ZoneSource>>,
    source: &'a S,
    session: &'a VortexSession,
    policy: EvidencePolicy,
    width: usize,
    inputs: Vec<Input<S::Descriptor>>,
}

struct Input<D> {
    key: BoundExpression,
    descriptor: Option<D>,
    facts: Option<ProofColumn>,
}

impl<D> Input<D> {
    fn resolve(&mut self, facts: Option<ProofColumn>) {
        if facts.is_none() {
            self.descriptor = None;
        }
        self.facts = facts;
    }
}

impl<'a, S: ZoneInputs> OpeningEvidence<'a, S> {
    pub fn new(
        rows: u64,
        dtype: &'a DType,
        whole: Option<Arc<dyn ZoneSource>>,
        source: &'a S,
        session: &'a VortexSession,
    ) -> Self {
        Self {
            rows,
            dtype,
            whole,
            source,
            session,
            policy: EvidencePolicy::default(),
            width: usize::MAX,
            inputs: Vec::new(),
        }
    }

    /// Acquire an eligible ranking key only from resident statistics covering
    /// physical spans that survived opening proofs. Its bounds affect
    /// scheduling, never row membership, and must never trigger cold I/O.
    pub async fn ranking(
        self,
        request: &ExpansionRequest,
        live: &RowSet,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<(Arc<ZoneFacts>, ValueBound)>> {
        let Some((_, bound)) = request.ranking_bound(self.dtype) else {
            return Ok(None);
        };
        if live.is_empty() {
            return Ok(None);
        }
        let Some(desc) = self.source.describe(&bound.input)? else {
            return Ok(None);
        };
        let Some(desc) = S::for_aggregate(desc, &bound.merge_function()) else {
            return Ok(None);
        };
        if !S::resident(&desc) && !self.source.has_resident_parts(&desc) {
            return Ok(None);
        }
        let demand = ZoneDemand {
            live,
            policy: EvidencePolicy::SkipOptionalEvidence,
            width: io.admission_width(Some(request)),
            session: self.session,
        };
        let Some(column) = self.source.column(&bound.input, &desc, &demand, io).await? else {
            return Ok(None);
        };
        let session = self.session.clone();
        io.compute(move |_| {
            let facts = column.facts(&mut session.create_execution_ctx())?;
            Ok(Some((facts, bound)))
        })
        .await
    }

    pub async fn prune(
        mut self,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<PrunedWindows> {
        if !request.allows_open_pruning() {
            return Ok(PrunedWindows::all(self.rows));
        }
        self.policy = request.evidence_policy;
        self.width = io.admission_width(Some(request));
        Ok(self
            .run::<false, false>(request.open_conjuncts(), request.dynamic_slots(), io)
            .await?
            .0)
    }

    /// Prunes windows and, when `check_satisfaction` is `true`, checks static
    /// `satisfy_proof`s in the same pass using already-resolved resident inputs
    /// and the surviving `live` [`RowSet`].
    ///
    /// Returns `Some(satisfiable)` when all `satisfy_proof`s could be evaluated
    /// without issuing cold I/O (or when `live` is empty), and `None` when
    /// open pruning is disabled, `check_satisfaction` is `false`, or any
    /// `satisfy_proof` still needs non-resident inputs.
    pub async fn prune_checking_satisfaction(
        mut self,
        request: &ExpansionRequest,
        check_satisfaction: bool,
        io: &mut IoContext<'_>,
    ) -> VortexResult<(PrunedWindows, Option<FxHashSet<FieldOrdinal>>)> {
        if !request.allows_open_pruning() {
            return Ok((PrunedWindows::all(self.rows), None));
        }
        self.policy = request.evidence_policy;
        self.width = io.admission_width(Some(request));
        if check_satisfaction {
            self.run::<true, true>(request.open_conjuncts(), request.dynamic_slots(), io)
                .await
        } else {
            let (pruned, _) = self
                .run::<false, false>(request.open_conjuncts(), request.dynamic_slots(), io)
                .await?;
            Ok((pruned, None))
        }
    }

    pub async fn evaluate<const SATISFACTION: bool>(
        self,
        conjuncts: &[CompiledConjunct],
        io: &mut IoContext<'_>,
    ) -> VortexResult<(PrunedWindows, FxHashSet<FieldOrdinal>)> {
        let (pruned, sat) = self.run::<SATISFACTION, false>(conjuncts, &[], io).await?;
        Ok((pruned, sat.unwrap_or_default()))
    }

    async fn run<const SATISFACTION: bool, const RESIDENT_SAT_ONLY: bool>(
        mut self,
        conjuncts: &[CompiledConjunct],
        dynamic: &[usize],
        io: &mut IoContext<'_>,
    ) -> VortexResult<(PrunedWindows, Option<FxHashSet<FieldOrdinal>>)> {
        if self.rows == 0 {
            return Ok((Default::default(), SATISFACTION.then(FxHashSet::default)));
        }
        if conjuncts.is_empty() {
            return Ok((
                PrunedWindows::all(self.rows),
                SATISFACTION.then(FxHashSet::default),
            ));
        }
        let proofs = || ResidentSelection::proofs(conjuncts, dynamic);
        if let Some(whole) = self.whole.take() {
            let bounds = whole.zone_bounds();
            if bounds.len() == 1 && bounds.covers(self.rows) {
                let mut batch = ProofBatch::new(whole.as_ref(), &bounds, true);
                let mut ctx = self.session.create_execution_ctx();
                for (snapshot, proof) in proofs() {
                    if let Some(mask) = batch.eval_resident(proof, io, &mut ctx).await?
                        && mask.len() == 1
                        && mask.value(0)
                    {
                        return Ok((
                            PrunedWindows {
                                static_zones: u64::from(!snapshot),
                                dynamic_zones: u64::from(snapshot),
                                ..Default::default()
                            },
                            SATISFACTION.then(FxHashSet::default),
                        ));
                    }
                }
            }
        }
        let mut selection = ResidentSelection::all(self.rows);
        // Resident facts from either generation may retire a cold probe.
        // Within each tier, credit static proofs before live snapshots.
        let mut deferred = Vec::new();
        for (snapshot, proof) in proofs() {
            if selection.candidates.is_empty() {
                break;
            }
            self.describe(proof)?;
            let available = self.dependencies(proof, false);
            let cheap = self.dependencies(proof, true);
            if available != cheap && self.policy != EvidencePolicy::SkipOptionalEvidence {
                deferred.push((snapshot, proof));
            }
            if !cheap.is_empty() {
                selection = self.reject(proof, cheap, selection, snapshot, io).await?;
            }
        }
        for (snapshot, proof) in deferred {
            if selection.candidates.is_empty() {
                break;
            }
            // An earlier resolution may have discovered a missing table.
            let inputs = self.dependencies(proof, false);
            if !inputs.is_empty() {
                selection = self.reject(proof, inputs, selection, snapshot, io).await?;
            }
        }
        let live = selection.candidates;
        let mut satisfiable = SATISFACTION.then(FxHashSet::default);
        if SATISFACTION && !live.is_empty() {
            for c in conjuncts {
                if let Some(proof) = &c.satisfy_proof {
                    self.describe(proof)?;
                    let available = self.dependencies(proof, false);
                    let inputs = if RESIDENT_SAT_ONLY {
                        let resident = self.dependencies(proof, true);
                        if resident != available {
                            satisfiable = None;
                            break;
                        }
                        resident
                    } else {
                        available
                    };
                    if !inputs.is_empty() {
                        let rows = live.clone();
                        if self
                            .apply(proof, inputs, &live, io, move |proof| {
                                proof.is_some_and(|p| !rows.intersect(&p.rows()).is_empty())
                            })
                            .await?
                            && let Some(sat) = &mut satisfiable
                        {
                            match c.filter_cols.indices() {
                                Some(ids) => sat.extend(ids.iter().copied()),
                                None => sat.extend(
                                    (0..self
                                        .dtype
                                        .as_struct_fields_opt()
                                        .map_or(1, |f| f.nfields()))
                                        .map(FieldOrdinal),
                                ),
                            }
                        }
                    }
                }
            }
        }
        let pruned = io
            .compute(move |_| {
                Ok(PrunedWindows {
                    rows: live.len(),
                    windows: live.to_runs_vec(),
                    static_zones: selection.static_zones_pruned,
                    dynamic_zones: selection.dynamic_zones_pruned,
                })
            })
            .await?;
        Ok((pruned, satisfiable))
    }

    fn describe(&mut self, proof: &CompiledProof) -> VortexResult<()> {
        for slot in &*proof.stat_slots {
            if slot.shareable && !self.inputs.iter().any(|input| input.key == slot.input) {
                self.inputs.push(Input {
                    key: slot.input.clone(),
                    descriptor: self.source.describe(&slot.input)?,
                    facts: None,
                });
            }
        }
        Ok(())
    }

    /// A disjunction of proofs can succeed through either branch (for
    /// example, falsifying a conjunction). Other operators conservatively
    /// require all inputs. This only selects reads, never proves rows.
    fn dependencies(&self, proof: &CompiledProof, resident_only: bool) -> Vec<usize> {
        let mut inputs = Vec::new();
        self.collect(
            &proof.raw_proof,
            resident_only || self.policy == EvidencePolicy::SkipOptionalEvidence,
            &mut inputs,
        );
        inputs
    }

    fn collect(
        &self,
        expr: &BoundExpression,
        resident_only: bool,
        inputs: &mut Vec<usize>,
    ) -> bool {
        if let Some(stat) = expr.as_opt::<StatFn>() {
            let Some(id) = self
                .inputs
                .iter()
                .position(|input| &input.key == expr.child(0))
            else {
                return false;
            };
            let input = &self.inputs[id];
            let usable = input.descriptor.as_ref().is_some_and(|desc| {
                (!resident_only
                    || input.facts.is_some()
                    || S::resident(desc)
                    || (self.policy == EvidencePolicy::SkipOptionalEvidence
                        && self.source.has_resident_parts(desc)))
                    && S::supports(desc, stat.aggregate_fn())
            });
            if usable && !inputs.contains(&id) {
                inputs.push(id);
            }
            return usable;
        }
        let start = inputs.len();
        let alternative = expr.as_opt::<Boolean>() == Some(&BooleanOperator::Or);
        let mut any = false;
        for child in expr.children() {
            if self.collect(child, resident_only, inputs) {
                any = true;
            } else if !alternative {
                inputs.truncate(start);
                return false;
            }
        }
        any || !alternative
    }

    fn cold_policy_for(&self, missing: &[usize], io: &IoContext<'_>) -> EvidencePolicy {
        if self.policy != EvidencePolicy::Adaptive || missing.is_empty() {
            return self.policy;
        }
        let Some(object) = self.source.cold_object() else {
            return self.policy;
        };
        let mut has_cold = false;
        let mut estimated_bytes = 0usize;
        for &id in missing {
            if let Some(desc) = &self.inputs[id].descriptor
                && !S::resident(desc)
            {
                has_cold = true;
                if let Some(bytes) = self.source.cold_evidence_bytes(desc) {
                    estimated_bytes = estimated_bytes.saturating_add(bytes);
                }
            }
        }
        if !has_cold {
            return self.policy;
        }
        let cold_bytes = self
            .source
            .estimated_payload_bytes(io)
            .or_else(|| io.scheduler().object_len(object))
            .unwrap_or(0);
        let profile = io
            .scheduler()
            .latency_profile(object)
            .unwrap_or_else(ObjectLatencyProfile::in_memory);
        let action = EvidenceAction::admit_cold_evidence(
            self.policy,
            Some(EvidenceCost::RequiresIo { estimated_bytes }),
            cold_bytes,
            profile,
            io.scheduler().has_io_overlap(),
        );
        if action.should_probe() {
            self.policy
        } else {
            EvidencePolicy::SkipOptionalEvidence
        }
    }

    async fn reject(
        &mut self,
        proof: &Arc<CompiledProof>,
        inputs: Vec<usize>,
        mut selection: ResidentSelection,
        snapshot: bool,
        io: &mut IoContext<'_>,
    ) -> VortexResult<ResidentSelection> {
        let active = selection.candidates.clone();
        self.apply(proof, inputs, &active, io, move |proof| {
            if let Some(proof) = proof {
                selection.apply(proof, snapshot);
            }
            selection
        })
        .await
    }

    async fn apply<T: Send + 'static>(
        &mut self,
        proof: &Arc<CompiledProof>,
        ids: Vec<usize>,
        live: &RowSet,
        io: &mut IoContext<'_>,
        apply: impl FnOnce(Option<ResidentProof>) -> T + Send + 'static,
    ) -> VortexResult<T> {
        let bindings = &self.inputs;
        let mut missing = Vec::new();
        for &id in &ids {
            if bindings[id].facts.is_none() {
                missing.push(id);
            }
        }
        let effective_policy = self.cold_policy_for(&missing, io);
        if effective_policy == EvidencePolicy::SkipOptionalEvidence {
            missing.retain(|&id| {
                bindings[id]
                    .descriptor
                    .as_ref()
                    .is_some_and(|desc| S::resident(desc) || self.source.has_resident_parts(desc))
            });
        }
        let budget = io.admission_width(None).min(self.width);
        let width = budget.min(missing.len().max(1));
        let demand = &ZoneDemand {
            live,
            policy: effective_policy,
            width: budget / width,
            session: self.session,
        };
        if let [id] = missing.as_slice() {
            let input = &bindings[*id];
            if let Some(desc) = &input.descriptor {
                let facts = self.source.column(&input.key, desc, demand, io).await?;
                self.inputs[*id].resolve(facts);
            }
        } else if !missing.is_empty() {
            let source = self.source;
            let acquired: Vec<_> = IoContext::try_collect_children(missing, width, |id| {
                let input = &bindings[id];
                let scope = io.child_scope();
                async move {
                    let mut session = scope.session();
                    let facts = match &input.descriptor {
                        Some(desc) => {
                            source
                                .column(
                                    &input.key,
                                    desc,
                                    demand,
                                    &mut IoContext::new(&scope, &mut session),
                                )
                                .await?
                        }
                        None => None,
                    };
                    Ok::<_, vortex_error::VortexError>((id, facts))
                }
            })
            .await?;
            for (id, facts) in acquired {
                self.inputs[id].resolve(facts);
            }
        }
        let inputs: Vec<_> = ids
            .into_iter()
            .filter_map(|id| {
                let input = &self.inputs[id];
                Some((input.key.clone(), input.facts.clone()?))
            })
            .collect();
        let proof = Arc::clone(proof);
        let rows = self.rows;
        let session = self.session.clone();
        io.compute(move |_| {
            let result = proof.evaluate_columns(
                rows,
                |input| {
                    Ok(inputs
                        .iter()
                        .find(|(key, _)| key == input)
                        .map(|(_, facts)| facts.clone()))
                },
                &mut session.create_execution_ctx(),
            )?;
            Ok(apply(result))
        })
        .await
    }
}
