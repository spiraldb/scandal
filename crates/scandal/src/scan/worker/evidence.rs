//! Bind evidence once and execute only the remaining operations.

mod pricing;
use pricing::Offer;
mod resident;
mod subtree;
pub(super) use resident::{FieldWave, Resident};
mod sources;
pub(super) use sources::Sources;

use super::alternative::FilterReadRace;
use super::opportunity::{FilterInput, InputPreview};
use super::*;
use crate::compile::evidence::ProofBatch;
use crate::scan::EvidenceEvent;
use crate::scan::EvidencePolicy;
use crate::scan::planner::{CachedDynamicProofs, EvidenceBinding, EvidenceScope};
use crate::scan::scheduling::BindingTrace;
use crate::scan::scheduling::{Acquisition, EvidencePlan, EvidenceQueue, IndexProbe};
use futures::future::BoxFuture;
use resident::FieldJob;

impl IndexProbe {
    fn probe<'a>(
        &'a self,
        rows: Range<u64>,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        match self {
            Self::Direct(source, predicate) => source.eval_index(predicate, rows, io),
            Self::Prepared(index) => index.eval(rows, io),
        }
    }
}

struct PathCandidate {
    // None while a preceding field proof can still settle this predicate.
    leaf: Option<(Arc<Plan>, bool)>,
    idx: usize,
    dynamic: Option<CachedDynamicProofs>,
}

pub(super) struct DeferredPath {
    c_idx: usize,
    sources: Sources,
    data: Arc<Plan>,
    data_rows: u64,
    zones: Option<EvidenceCost>,
    binding: EvidenceBinding,
    generation: Option<u64>,
    nullable_parent: bool,
}

#[derive(Debug)]
pub(super) struct SubtreeEvidence {
    pub(super) physical_rows: u64,
    pub(super) zones: Option<(Arc<dyn ZoneSource>, ZoneBounds)>,
    pub(super) generations: Option<SmallVec<[u64; 4]>>,
}

#[derive(Debug)]
pub(super) struct EvidenceTask {
    pub(super) node: NodeTask<PruningEvidence>,
    pub(super) filter_read_race: Option<Arc<FilterReadRace>>,
}

impl EvidenceTask {
    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<VortexResult<PruningEvidence>> {
        self.node.poll(cx)
    }
}

impl ScanWorker {
    fn bound_generation(&self, conjunct: usize) -> Option<u64> {
        self.planner
            .proofs
            .get(conjunct)
            .and_then(Option::as_ref)
            .map(|p| p.dyn_gen)
    }

    fn binding_trace(
        &self,
        conjunct: usize,
        field_path: bool,
        generation: Option<u64>,
    ) -> Option<BindingTrace<'_>> {
        Some(BindingTrace {
            evidence_observer: self.registration.bindings.evidence_observer.as_deref()?,
            conjunct,
            generation,
            field_path,
            policy: self.registration.options.evidence_policy,
        })
    }

    /// Bind a path once per snapshot. Evaluate resident fields and zones
    /// before pricing the remaining acquisition candidates together.
    pub(super) fn path_evidence(
        &mut self,
        c_idx: usize,
        execution: &mut MorselExecution,
        wave: &mut FieldWave,
    ) -> VortexResult<()> {
        self.refresh_all_dynamic_proofs();
        // A packed leaf has no child plans. Any wrapping zones and indexes
        // were handled during subtree expansion, even for struct dtypes.
        if matches!(execution.morsel.plan.as_ref(), Plan::Leaf(_)) {
            return Ok(());
        }
        let generation = self.bound_generation(c_idx);
        let conjunct = &self.planner.request.program().conjuncts[c_idx];
        let path = conjunct.single_path_expr.as_ref().map(|(path, _)| path);
        // A plain, already described child has no path index or zones.
        // This only declines optional evidence. Exact evaluation still
        // binds the physical field and parent validity on compute.
        if let Some(path) = path
            && path.parts().len() == 1
            && let Plan::Struct { fields, row_count } = execution.morsel.plan.as_ref()
            && let Some(id) = Self::preview_field(&conjunct.eval, fields.dtype())
            && let Some(Plan::Leaf(leaf)) = fields.resident_field_plan(id).as_deref()
            && leaf.row_count() == *row_count
        {
            return Ok(());
        }
        let key = (
            c_idx,
            path.cloned().unwrap_or_else(FieldPath::root),
            generation.unwrap_or_default(),
        );
        if !execution.evaluated_col_evidence.insert(key) {
            return Ok(());
        }
        if matches!(execution.morsel.plan.as_ref(), Plan::Struct { .. })
            && path.is_none_or(|path| path.parts().len() > 1)
            && let Some(binding) = self.planner.evidence_binding(
                c_idx,
                EvidenceScope::Root,
                &execution.satisfaction_by_slot,
            )
        {
            FieldJob::collect(&mut wave.fields, c_idx, generation, binding);
        }
        if let Some(path) = path {
            let mut candidate = PathCandidate {
                leaf: None,
                idx: c_idx,
                dynamic: self.planner.proofs.get(c_idx).cloned().flatten(),
            };
            // Price already described inputs together before an intervening
            // CPU turn can publish reads. A preceding proof keeps its place.
            // Only an empty path is already bound. A resident field used
            // for pricing cannot establish its ancestor validity.
            if path.parts().is_empty() && wave.fields.is_empty() && wave.pending.is_empty() {
                let Some(leaf) = resolve_path_in_plan(&execution.morsel.plan, path)? else {
                    return Ok(());
                };
                let Some(rows) = leaf.leaf_plan.row_domain().exact_rows() else {
                    return Ok(());
                };
                if let Some(sources) = Sources::known(&leaf.leaf_plan, rows) {
                    if let Some(path) = candidate.bind(
                        self.planner.request.program(),
                        execution,
                        leaf.any_ancestor_nullable,
                        rows,
                        sources,
                    ) {
                        wave.paths.push(path);
                    }
                    return Ok(());
                }
                candidate.leaf = Some((leaf.leaf_plan, leaf.any_ancestor_nullable));
            }
            wave.pending.push(candidate);
        }
        Ok(())
    }
}

impl PathCandidate {
    // A nested path is a fallback for a missing field proof. Delay lowering
    // it until the answer arrives, preserving the wave's predicate snapshot.
    fn resolve(
        mut self,
        program: &ScanProgram,
        execution: &MorselExecution,
    ) -> VortexResult<Option<DeferredPath>> {
        let conjunct = &program.conjuncts[self.idx];
        let Some((path, _)) = &conjunct.single_path_expr else {
            return Ok(None);
        };
        let (plan, nullable_parent) = match self.leaf.take() {
            Some(leaf) => leaf,
            None => {
                let Some(leaf) = resolve_path_in_plan(&execution.morsel.plan, path)? else {
                    return Ok(None);
                };
                (leaf.leaf_plan, leaf.any_ancestor_nullable)
            }
        };
        let Some(data_rows) = plan.row_domain().exact_rows() else {
            return Ok(None);
        };
        let sources = Sources::gather(&plan, data_rows);
        Ok(self.bind(program, execution, nullable_parent, data_rows, sources))
    }

    fn bind(
        self,
        program: &ScanProgram,
        execution: &MorselExecution,
        nullable_parent: bool,
        data_rows: u64,
        (sources, data): (Sources, Arc<Plan>),
    ) -> Option<DeferredPath> {
        if !sources.available()
            || execution.morsel.plan.row_domain().exact_rows() != Some(data_rows)
        {
            return None;
        }
        let c_idx = self.idx;
        let conjunct = &program.conjuncts[c_idx];
        let scope = EvidenceScope::Path {
            conjunct: c_idx,
            nullable_parent,
        };
        let binding = scope.bind(
            c_idx,
            conjunct,
            self.dynamic.as_ref(),
            &execution.satisfaction_by_slot,
        )?;
        let zones = sources.cost();
        Some(DeferredPath {
            c_idx,
            sources,
            data,
            data_rows,
            zones,
            binding,
            generation: self.dynamic.map(|snapshot| snapshot.dyn_gen),
            nullable_parent,
        })
    }
}

impl ComputeSnapshot {
    fn path_offers(
        &self,
        policy: EvidencePolicy,
        paths: impl IntoIterator<Item = DeferredPath>,
        execution: &mut MorselExecution,
        active_rows: &RowSet,
    ) -> Vec<(Offer, Sources, u64)> {
        for idx in 0..execution.satisfaction_by_slot.len() {
            Selection::new(active_rows, &mut execution.satisfaction_by_slot).promote(idx);
        }
        let residuals = self.residuals(&execution.satisfaction_by_slot);
        // One regional page cannot cover a wave of outstanding filters.
        // Independent work can still justify acquiring several proofs together.
        let single_residual = residuals.remaining().nth(1).is_none();

        let mut offers = Vec::new();
        for DeferredPath {
            c_idx,
            sources,
            data,
            data_rows,
            zones,
            binding,
            generation,
            nullable_parent,
        } in paths
        {
            if residuals.covers(c_idx) || generation != self.generation(c_idx) {
                continue;
            }
            let lookup = sources.lookup(&binding.predicate, |_| None);
            let offer = Offer::new(c_idx, generation, binding, zones, lookup, policy, |_| {
                InputPreview::collect(
                    &execution.morsel.plan,
                    &residuals.outstanding(c_idx, active_rows),
                    FilterInput::Field {
                        data: &data,
                        can_race: single_residual && !nullable_parent,
                    },
                )
            });
            offers.push((offer, sources, data_rows));
        }
        offers
    }
}

impl ScanWorker {
    fn spawn_path_evidence(
        &self,
        offers: Vec<(Offer, Sources, u64)>,
        context: &SubtreeContext,
    ) -> Option<(SmallVec<[PreFilterEvidenceTask; 1]>, usize)> {
        let mut tasks = SmallVec::new();
        let mut bytes = 0usize;
        for (offer, sources, data_rows) in offers {
            let c_idx = offer.idx;
            let generation = offer.generation;
            let Acquisition::Probe(plan) = offer.admit(self, context, true) else {
                continue;
            };
            bytes = bytes.saturating_add(plan.deferred_bytes().unwrap_or(0));
            let bounds = sources.bounds().cloned();
            let progress = PruningEvidence::new(bounds.as_ref().map_or(0, ZoneBounds::len));
            let task =
                self.evidence_task(sources.zones, 0..data_rows, vec![(c_idx, plan)], progress);
            tasks.push(PreFilterEvidenceTask {
                c_idx,
                generation,
                bounds,
                task,
            });
        }
        (!tasks.is_empty()).then_some((tasks, bytes))
    }

    fn evidence_task(
        &self,
        zones: Option<(Arc<dyn ZoneSource>, ZoneBounds)>,
        row_range: Range<u64>,
        pending: Vec<(usize, EvidencePlan)>,
        mut progress: PruningEvidence,
    ) -> EvidenceTask {
        let filter_read_race = FilterReadRace::for_queue(&pending, &self.registration.shared_scan);
        let competing = filter_read_race.clone();
        let scope = filter_read_race.as_ref().map_or_else(
            || Arc::clone(&self.registration.io_scope),
            |_| Arc::new(self.registration.io_scope.child()),
        );
        let session = self.registration.request.session().clone();
        let evidence_observer = self.registration.bindings.evidence_observer.clone();
        let node = NodeTask::for_worker(Arc::new(zones), (), scope, move |zones, _, io| {
            Box::pin(async move {
                let evidence_observer = evidence_observer.as_deref();
                let mut ctx = ExecutionCtx::new(session);
                let bounds = zones.as_ref().map(|(_, bounds)| bounds);
                let source = zones.as_ref().map(|(source, _)| source);
                let mut batch = zones.as_ref().map(|(source, bounds)| {
                    ProofBatch::new(
                        source.as_ref(),
                        bounds,
                        pending.len() > 1
                            || pending
                                .first()
                                .is_some_and(|(_, p)| p.falsify.is_some() && p.satisfy.is_some()),
                    )
                });
                let mut waited_for_cold = false;
                for (idx, mut plan) in pending {
                    if waited_for_cold
                        && !plan
                            .reprice(
                                io,
                                source,
                                || competing.as_deref().and_then(FilterReadRace::peers),
                                evidence_observer,
                            )
                            .await?
                    {
                        continue;
                    }
                    waited_for_cold |= plan.deferred_bytes().is_some();
                    let mut lookup = None;
                    let operation = async {
                        if let (Some(proof), Some(batch)) = (&plan.falsify, &mut batch) {
                            let mask = batch.eval(proof, io, &mut ctx).await?;
                            progress.falsify(&mask, plan.strength);
                            if let Some(evidence_observer) = evidence_observer {
                                evidence_observer.emit(EvidenceEvent::ZonesEvaluated {
                                    id: plan.decision_id,
                                    satisfaction_by_slot: false,
                                });
                            }
                            if progress.exhausted_in(bounds) {
                                return Ok(());
                            }
                        }
                        if let (Some(proof), Some(batch)) = (&plan.satisfy, &mut batch) {
                            let mask = batch.eval(proof, io, &mut ctx).await?;
                            progress.satisfy(idx, mask, plan.strength);
                            if let Some(evidence_observer) = evidence_observer {
                                evidence_observer.emit(EvidenceEvent::ZonesEvaluated {
                                    id: plan.decision_id,
                                    satisfaction_by_slot: true,
                                });
                            }
                            if progress.proven(idx) {
                                return Ok(());
                            }
                        }
                        if let Some(probe) = &plan.index {
                            if let Some(evidence_observer) = evidence_observer {
                                evidence_observer.emit(EvidenceEvent::ProbeStarted {
                                    id: plan.decision_id,
                                });
                            }
                            lookup = Some(probe.probe(row_range.clone(), io).await?);
                        }
                        Ok(())
                    };
                    if let Some(alt) = &competing {
                        // Resident operations ran first. Once the input wins,
                        // resume the residual without reusing the abandoned
                        // session or counting its pending I/O as useful work.
                        if alt.resolve(&plan, operation).await?.is_break() {
                            break;
                        }
                    } else {
                        operation.await?;
                    }
                    // Settle the race before transferring accumulated proofs.
                    // Dropping a losing operation cannot undo an earlier proof.
                    if let Some(answer) = lookup {
                        let rows = row_range.end;
                        let id = plan.decision_id;
                        let observe = evidence_observer.is_some();
                        let (updated, event) = io
                            .compute(move |_| {
                                let answer = answer.within_child(rows);
                                let event =
                                    observe.then(|| EvidenceEvent::probe_finished(id, &answer));
                                progress.index(idx, answer, plan.strength);
                                Ok((progress, event))
                            })
                            .await?;
                        progress = updated;
                        if let (Some(observer), Some(event)) = (evidence_observer, event) {
                            observer.emit(event);
                        }
                    }
                    if progress.exhausted_in(bounds) {
                        break;
                    }
                }
                Ok(progress)
            })
        });
        EvidenceTask {
            node,
            filter_read_race,
        }
    }
}
