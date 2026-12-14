//! Bind evidence once and execute only the remaining operations.

mod sources;
pub(super) use sources::Sources;

use super::alternative::FilterReadRace;
use super::opportunity::FilterInput;
use super::*;
use crate::compile::evidence::ProofBatch;
use crate::plan::FieldProofs;
use crate::scan::EvidenceEvent;
use crate::scan::planner::expansion::EvidenceUse;
use crate::scan::planner::{EvidenceBinding, EvidenceScope};
use crate::scan::scheduling::BindingTrace;
use crate::scan::scheduling::{Acquisition, EvidencePlan, EvidenceQueue, IndexProbe};
use futures::future::BoxFuture;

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

pub(super) enum EvidencePoll {
    Ready(Option<PruningEvidence>),
    Pending { task: EvidenceTask, bytes: usize },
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
            evidence_observer: self.registration.evidence_observer.as_deref()?,
            conjunct,
            generation,
            field_path,
            policy: self.registration.options.evidence_policy,
        })
    }

    /// A comparison of fields (or a path inside a packed leaf) has no
    /// single executable child. Evaluate each root proof on its own cuts.
    fn field_proofs(
        &mut self,
        idx: usize,
        execution: &mut MorselExecution,
        active: &mut RowSet,
    ) -> VortexResult<bool> {
        self.refresh_all_dynamic_proofs();
        let generation = self.bound_generation(idx);
        let key = (idx, FieldPath::root(), generation.unwrap_or_default());
        if execution.evaluated_col_evidence.contains(&key) {
            return Ok(true);
        }
        let found = self.apply_field_proofs(
            idx,
            &mut execution.morsel.plan.field_proofs(),
            active,
            &mut execution.satisfaction_by_slot,
        )?;
        if found {
            execution.evaluated_col_evidence.insert(key);
        }
        Ok(found)
    }

    /// A field proof only transfers row selections and static satisfaction
    /// to its owner. Dynamic snapshots may narrow rows but cannot satisfy.
    fn apply_field_proofs(
        &mut self,
        idx: usize,
        fields: &mut FieldProofs<'_>,
        active: &mut RowSet,
        satisfaction: &mut SatisfactionBySlot,
    ) -> VortexResult<bool> {
        let Some(binding) = self
            .planner
            .evidence_binding(idx, EvidenceScope::Root, satisfaction)
        else {
            return Ok(false);
        };
        let generation = self.bound_generation(idx);
        let mut found = false;
        for (satisfies, proof) in [(false, binding.falsify), (true, binding.satisfy)] {
            let Some(proof) = proof else { continue };
            let Some(result) = fields.evaluate(&proof, &mut self.exec_ctx)? else {
                continue;
            };
            found = true;
            let mut progress = PruningEvidence::new(
                result.bounds.len(),
                self.planner.request.program().conjuncts.len(),
            );
            if satisfies {
                progress.satisfy(idx, result.mask, binding.strength);
            } else {
                progress.falsify(&result.mask, binding.strength);
            }
            if !self.apply_column_evidence(
                idx,
                generation,
                Some(&result.bounds),
                progress,
                active,
                satisfaction,
            ) {
                break;
            }
        }
        if found {
            Selection::new(active, satisfaction).promote(idx);
        }
        Ok(found)
    }

    /// Keep the bound snapshot while sibling proofs narrow the selection.
    /// Price the remaining paths only after all inline checks have run.
    pub(super) fn path_evidence(
        &mut self,
        c_idx: usize,
        execution: &mut MorselExecution,
        active_rows: &mut RowSet,
    ) -> VortexResult<Option<DeferredPath>> {
        let program = self.planner.request.program();
        let program_count = program.conjuncts.len();
        let Some((path, _)) = &program.conjuncts[c_idx].single_path_expr else {
            self.field_proofs(c_idx, execution, active_rows)?;
            return Ok(None);
        };
        let path = path.clone();
        if path.parts().len() > 1 && self.field_proofs(c_idx, execution, active_rows)? {
            return Ok(None);
        }
        let Some(leaf) = resolve_path_in_plan(&execution.morsel.plan, &path)? else {
            return Ok(None);
        };
        let Some(data_rows) = leaf.leaf_plan.row_domain().exact_rows() else {
            return Ok(None);
        };
        let (sources, data) = Sources::gather(&leaf.leaf_plan, Some(data_rows));
        if !sources.available() {
            return Ok(None);
        };
        self.refresh_all_dynamic_proofs();
        let generation = self.bound_generation(c_idx);
        if !execution
            .evaluated_col_evidence
            .insert((c_idx, path, generation.unwrap_or_default()))
        {
            return Ok(None);
        }
        let Some(mut binding) = self.planner.evidence_binding(
            c_idx,
            EvidenceScope::Path {
                conjunct: c_idx,
                nullable_parent: leaf.any_ancestor_nullable,
            },
            &execution.satisfaction_by_slot,
        ) else {
            return Ok(None);
        };
        if execution.morsel.plan.row_domain().exact_rows() != Some(data_rows) {
            return Ok(None);
        }
        let zones = sources.cost();
        if zones == Some(EvidenceCost::InMemory)
            && let Some((evidence, bounds)) = &sources.zones
        {
            let mut result = PruningEvidence::new(bounds.len(), program_count);
            let mut batch = ProofBatch::new(
                evidence.as_ref(),
                bounds,
                binding.falsify.is_some() && binding.satisfy.is_some(),
            );
            self.consume_resident_proofs(c_idx, &mut binding, &mut batch, &mut result)?;
            if !self.apply_column_evidence(
                c_idx,
                generation,
                Some(bounds),
                result,
                active_rows,
                &mut execution.satisfaction_by_slot,
            ) {
                return Ok(None);
            }
            Selection::new(active_rows, &mut execution.satisfaction_by_slot).promote(c_idx);
            if self
                .planner
                .residuals(&execution.satisfaction_by_slot)
                .covers(c_idx)
            {
                return Ok(None);
            }
        }
        Ok(Some(DeferredPath {
            c_idx,
            sources,
            data,
            data_rows,
            zones,
            binding,
            generation,
            nullable_parent: leaf.any_ancestor_nullable,
        }))
    }

    pub(super) fn spawn_path_evidence(
        &self,
        paths: impl IntoIterator<Item = DeferredPath>,
        execution: &mut MorselExecution,
        remaining: &[usize],
        active_rows: &RowSet,
    ) -> Option<(SmallVec<[PreFilterEvidenceTask; 1]>, usize)> {
        for &idx in remaining {
            Selection::new(active_rows, &mut execution.satisfaction_by_slot).promote(idx);
        }
        let residuals = self.planner.residuals(&execution.satisfaction_by_slot);
        // One regional page cannot cover a wave of outstanding filters.
        // Independent work can still justify acquiring several proofs together.
        let single_residual = residuals.remaining().nth(1).is_none();

        let mut tasks = SmallVec::new();
        let mut bytes = 0usize;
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
            if residuals.covers(c_idx) {
                continue;
            }
            let Acquisition::Probe(plan) = binding.plan_path(
                zones,
                self.binding_trace(c_idx, true, generation),
                |predicate| sources.lookup(predicate, |_| None),
                || {
                    self.evidence_cost_inputs(
                        &execution.morsel.plan,
                        &execution.morsel.subtree_context,
                        &residuals.outstanding(c_idx, active_rows),
                        FilterInput::Field {
                            data: &data,
                            can_race: single_residual && !nullable_parent,
                        },
                    )
                },
            ) else {
                continue;
            };
            bytes = bytes.saturating_add(plan.deferred_bytes().unwrap_or(0));
            let bounds = sources.bounds().cloned();
            let progress = PruningEvidence::new(
                bounds.as_ref().map_or(0, ZoneBounds::len),
                self.planner.request.program().conjuncts.len(),
            );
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

    #[expect(clippy::too_many_arguments)]
    fn plan_evidence(
        &mut self,
        idx: usize,
        binding: EvidenceBinding,
        sources: &Sources,
        subtree: &PendingSubtree,
        rows: u64,
        zone_cost: Option<EvidenceCost>,
        progress: &PruningEvidence,
    ) -> Acquisition {
        let lookup = sources.lookup(&binding.predicate, |source| {
            if !binding.can_prepare {
                return None;
            }
            self.planner
                .get_or_prepare_index(source, idx)
                .map(|(cost, index)| (cost, IndexProbe::Prepared(index)))
        });
        binding.plan_acquisition(
            zone_cost,
            lookup,
            self.binding_trace(idx, false, self.bound_generation(idx)),
            |predicate, columns| {
                let live = subtree.rows(rows);
                let demand = self
                    .planner
                    .residuals(&subtree.satisfaction_by_slot)
                    .outstanding(idx, &live);
                self.evidence_cost_inputs(
                    &subtree.plan,
                    &subtree.subtree_context,
                    &progress.preview(idx, sources.bounds(), demand),
                    FilterInput::Root(predicate, columns),
                )
            },
        )
    }

    /// Take each completed proof out of the binding. If a later operation yields,
    /// the remaining work cannot replay a completed proof or an earlier index.
    fn consume_resident_proofs(
        &mut self,
        idx: usize,
        binding: &mut EvidenceBinding,
        batch: &mut ProofBatch<'_>,
        progress: &mut PruningEvidence,
    ) -> VortexResult<()> {
        let mut io = IoCx::new(&self.registration.io_scope, &mut self.io_session);
        if let Some(proof) = &binding.falsify
            && let Some(mask) = batch.eval_now(proof, &mut io, &mut self.exec_ctx)
        {
            progress.falsify(&mask?, binding.strength);
            binding.falsify = None;
        }
        if !progress.exhausted()
            && let Some(proof) = &binding.satisfy
            && let Some(mask) = batch.eval_now(proof, &mut io, &mut self.exec_ctx)
        {
            progress.satisfy(idx, mask?, binding.strength);
            binding.satisfy = None;
        }
        Ok(())
    }

    /// Check the already resident child partitions before admitting a
    /// lookup or a delete read. Deletes preserve physical coordinates.
    pub(super) fn prune_before_io(
        &mut self,
        mut plan: &Arc<Plan>,
        satisfaction: &mut SatisfactionBySlot,
        active: &mut RowSet,
    ) -> VortexResult<()> {
        while let Plan::Deleted { data, .. } = plan.as_ref() {
            plan = data;
        }
        if !matches!(plan.as_ref(), Plan::Struct { .. }) {
            return Ok(());
        }
        self.refresh_all_dynamic_proofs();
        let mut fields = plan.field_proofs();
        for idx in 0..self.planner.request.program().conjuncts.len() {
            self.apply_field_proofs(idx, &mut fields, active, satisfaction)?;
            if active.is_empty() {
                return Ok(());
            }
        }
        // A later rejection may leave only rows covered by an earlier proof.
        for idx in 0..satisfaction.len() {
            Selection::new(active, satisfaction).promote(idx);
        }
        Ok(())
    }

    pub(super) fn acquire_subtree_evidence(
        &mut self,
        subtree: &mut PendingSubtree,
        sources: &Sources,
        demand: EvidenceUse,
        rows: u64,
    ) -> VortexResult<EvidencePoll> {
        let bounds = sources.bounds();
        let zone_count = bounds.map_or(0, ZoneBounds::len);
        if demand != EvidenceUse::Evaluate {
            // Pure projection needs neither a rejection vector nor a live
            // mask. Ranking can consult a sparse subset of the facts later.
            return Ok(EvidencePoll::Ready(
                (bounds.is_some() && self.planner.request.program().is_aggregate()).then(|| {
                    PruningEvidence::new(zone_count, self.planner.request.program().conjuncts.len())
                }),
            ));
        }
        self.refresh_all_dynamic_proofs();
        let n = self.planner.request.program().conjuncts.len();
        let mut progress = PruningEvidence::new(zone_count, n);
        let mut batch = sources.batch(
            n > 1
                || self
                    .planner
                    .request
                    .program()
                    .conjuncts
                    .first()
                    .is_some_and(|c| c.satisfy_proof.is_some() && c.falsify_proof.is_some()),
        );
        // Finish resident checks before pricing any competing index. A
        // later sibling can rule out every page that the first probe saves.
        let mut offers = SmallVec::<[_; 1]>::new();
        let zone_cost = sources.cost();
        for idx in 0..n {
            let Some(mut binding) = self.planner.evidence_binding(
                idx,
                EvidenceScope::Root,
                &subtree.satisfaction_by_slot,
            ) else {
                continue;
            };
            if zone_cost == Some(EvidenceCost::InMemory)
                && let Some(batch) = &mut batch
            {
                self.consume_resident_proofs(idx, &mut binding, batch, &mut progress)?;
                if progress.exhausted() {
                    return Ok(EvidencePoll::Ready(Some(progress)));
                }
                if progress.proven(idx) {
                    continue;
                }
            }
            if sources.has_indexes() || binding.falsify.is_some() || binding.satisfy.is_some() {
                offers.push((idx, binding));
            }
        }
        if offers.is_empty() {
            return Ok(EvidencePoll::Ready(Some(progress)));
        }
        let mut active = subtree.rows(rows).into_owned();
        self.prune_before_io(
            &subtree.plan,
            &mut subtree.satisfaction_by_slot,
            &mut active,
        )?;
        progress.restrict_acquisition(&active, rows);
        // Keep the scope of each proof attached even if a competing read
        // retires an outstanding probe before it returns.
        subtree.restrict(active, rows);
        if progress.exhausted_in(bounds) {
            return Ok(EvidencePoll::Ready(Some(progress)));
        }
        let mut pending = EvidenceQueue::default();
        for (idx, binding) in offers {
            if progress.proven(idx)
                || self
                    .planner
                    .residuals(&subtree.satisfaction_by_slot)
                    .covers(idx)
            {
                continue;
            }
            if let Acquisition::Probe(plan) =
                self.plan_evidence(idx, binding, sources, subtree, rows, zone_cost, &progress)
            {
                pending.push(idx, plan);
            }
        }
        if pending.is_empty() {
            return Ok(EvidencePoll::Ready(Some(progress)));
        }
        let bytes = pending.bytes();
        let pending = pending.into_ordered();
        let task = self.evidence_task(sources.zones.clone(), 0..rows, pending, progress);
        Ok(EvidencePoll::Pending { task, bytes })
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
        let evidence_observer = self.registration.evidence_observer.clone();
        let node = NodeTask::for_worker(Arc::new(zones), (), scope, move |zones, _, io| {
            Box::pin(async move {
                let evidence_observer = evidence_observer.as_deref();
                let mut ctx = ExecutionCtx::new(session);
                let bounds = zones.as_ref().map(|(_, bounds)| bounds);
                let source = zones.as_ref().map(|(source, _)| source.as_ref());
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
                        && !plan.reprice(
                            io.scheduler(),
                            source,
                            competing.as_deref().and_then(FilterReadRace::peers),
                            evidence_observer,
                        )
                    {
                        continue;
                    }
                    waited_for_cold |= plan.deferred_bytes().is_some();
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
                            let result = probe
                                .probe(row_range.clone(), io)
                                .await?
                                .within_child(row_range.end);
                            if let Some(evidence_observer) = evidence_observer {
                                evidence_observer.finish(plan.decision_id, &result);
                            }
                            progress.index(idx, result, plan.strength);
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
