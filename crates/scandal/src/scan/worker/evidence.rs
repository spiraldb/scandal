//! Bind evidence once and execute only the remaining operations.

use super::alternative::Alternative;
use super::opportunity::FilterInput;
use super::*;
use crate::compile::evidence::ProofBatch;
use crate::scan::EvidenceEvent;
use crate::scan::planner::expansion::ZoneDemand;
use crate::scan::planner::fields::FieldDemand;
use crate::scan::planner::{EvidenceBinding, EvidenceScope};
use crate::scan::scheduling::BindingTrace;
use crate::scan::scheduling::{EvidencePlan, EvidenceQueue, IndexProbe};
use futures::future::BoxFuture;

impl IndexProbe {
    fn probe<'a>(
        &'a self,
        source: &'a dyn EvidenceSource,
        rows: Range<u64>,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        match self {
            Self::Direct(predicate) => source.eval_index(predicate, rows, io),
            Self::Prepared(index) => index.eval(rows, io),
        }
    }
}
pub(super) struct DeferredPath {
    c_idx: usize,
    source: Arc<dyn EvidenceSource>,
    bounds: ZoneBounds,
    data: Arc<Plan>,
    zones: Option<EvidenceCost>,
    binding: EvidenceBinding,
    generation: Option<u64>,
    nullable_parent: bool,
}

#[derive(Debug)]
pub(super) struct IndexScope {
    pub(super) source: Arc<dyn EvidenceSource>,
    pub(super) bounds: ZoneBounds,
    pub(super) generations: Option<SmallVec<[u64; 4]>>,
}

#[derive(Debug)]
pub(super) struct EvidenceTask {
    pub(super) node: NodeTask<PruningEvidence>,
    pub(super) alternative: Option<Arc<Alternative>>,
}

impl EvidenceTask {
    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<VortexResult<PruningEvidence>> {
        self.node.poll(cx)
    }
}

pub(super) enum Acquisition {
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
            observer: self.shared.observer.as_deref()?,
            conjunct,
            generation,
            field_path,
            policy: self.evidence_policy,
        })
    }

    /// Keep the bound snapshot while sibling proofs narrow the selection.
    /// Price the remaining paths only after all inline checks have run.
    pub(super) fn path_evidence(
        &mut self,
        c_idx: usize,
        execution: &mut MorselExecution,
        active_rows: &mut RowSet,
    ) -> VortexResult<Option<DeferredPath>> {
        let bp = self.planner.request.blueprint();
        let bp_count = bp.conjuncts.len();
        let Some((path, _)) = &bp.conjuncts[c_idx].single_path_expr else {
            return Ok(None);
        };
        let Some(leaf) = resolve_path_in_plan(&execution.morsel.plan, path)? else {
            return Ok(None);
        };
        let Plan::Indexed { data, evidence } = leaf.leaf_plan.as_ref() else {
            return Ok(None);
        };
        let path = path.clone();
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
        let bounds = evidence.zone_bounds();
        if bounds.is_empty()
            || !bounds.covers_plan(data)
            || !execution.morsel.plan.has_exact_row_count()
            || execution.morsel.plan.row_count() != data.row_count()
        {
            return Ok(None);
        }
        let zones = evidence.zone_stat_cost();
        if zones == Some(EvidenceCost::InMemory) {
            let mut result = PruningEvidence::new(bounds.len(), bp_count);
            let mut batch = ProofBatch::new(
                evidence.as_ref(),
                &bounds,
                binding.falsify.is_some() && binding.satisfy.is_some(),
            );
            self.consume_resident_proofs(c_idx, &mut binding, &mut batch, &mut result)?;
            if !self.apply_column_evidence(
                c_idx,
                &bounds,
                result,
                active_rows,
                &mut execution.satisfaction_by_slot,
            ) {
                return Ok(None);
            }
            FieldDemand::promote_partial(&mut execution.satisfaction_by_slot, c_idx, active_rows);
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
            source: Arc::clone(evidence),
            bounds,
            data: Arc::clone(data),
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
            FieldDemand::promote_partial(&mut execution.satisfaction_by_slot, idx, active_rows);
        }
        let residuals = self.planner.residuals(&execution.satisfaction_by_slot);
        // One regional page cannot cover a wave of outstanding filters.
        // Independent work can still justify acquiring several proofs together.
        let single_residual = remaining
            .iter()
            .filter(|&&idx| !residuals.covers(idx))
            .nth(1)
            .is_none();

        let mut tasks = SmallVec::new();
        let mut bytes = 0usize;
        for DeferredPath {
            c_idx,
            source,
            bounds,
            data,
            zones,
            binding,
            generation,
            nullable_parent,
        } in paths
        {
            if residuals.covers(c_idx) {
                continue;
            }
            let Some(plan) = binding.plan_path(
                zones,
                self.binding_trace(c_idx, true, generation),
                |predicate| source.index_cost(predicate),
                || {
                    self.opportunity(
                        &execution.morsel.plan,
                        &execution.morsel.subtree_context,
                        active_rows,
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
            let progress = PruningEvidence::new(
                bounds.len(),
                self.planner.request.blueprint().conjuncts.len(),
            );
            let task = self.evidence_task(
                source,
                &bounds,
                0..data.row_count(),
                vec![(c_idx, plan)],
                progress,
            );
            tasks.push(PreFilterEvidenceTask {
                c_idx,
                bounds,
                task,
            });
        }
        (!tasks.is_empty()).then_some((tasks, bytes))
    }

    fn plan_index(
        &mut self,
        idx: usize,
        binding: EvidenceBinding,
        source: &Arc<dyn EvidenceSource>,
        subtree: &PendingSubtree,
        zone_cost: Option<EvidenceCost>,
    ) -> EvidencePlan {
        let prepared = if binding.can_prepare {
            self.planner.get_or_prepare_index(source, idx)
        } else {
            None
        };
        let (cost, prepared) = match prepared {
            Some((cost, index)) => (Some(cost), Some(index)),
            None => (source.index_cost(&binding.predicate), None),
        };
        binding.plan_acquisition(
            zone_cost,
            cost,
            prepared,
            self.binding_trace(idx, false, self.bound_generation(idx)),
            |predicate, columns| {
                self.opportunity(
                    &subtree.plan,
                    &subtree.subtree_context,
                    &subtree.rows(),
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
        let mut io = IoCx::new(&self.shared.io_scope, &mut self.io_session);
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

    /// Bind before polling. Residency is checked at completion because
    /// acquisition itself may make a cold source available for rechecks.
    pub(super) fn index_scope(
        &self,
        source: &Arc<dyn EvidenceSource>,
        bounds: ZoneBounds,
    ) -> IndexScope {
        IndexScope {
            source: source.clone(),
            bounds,
            generations: self
                .planner
                .has_any_dynamic_conjunct()
                .then(|| self.current_dyn_gens()),
        }
    }

    pub(super) fn acquire_index(
        &mut self,
        subtree: &PendingSubtree,
        index: &IndexScope,
        demand: ZoneDemand,
    ) -> VortexResult<Acquisition> {
        let IndexScope { source, bounds, .. } = index;
        if demand != ZoneDemand::Evaluate {
            // Pure projection needs neither a rejection vector nor a live
            // mask. Ranking can consult a sparse subset of the facts later.
            return Ok(Acquisition::Ready(
                self.planner.request.blueprint().is_reduction().then(|| {
                    PruningEvidence::new(
                        bounds.len(),
                        self.planner.request.blueprint().conjuncts.len(),
                    )
                }),
            ));
        }
        let data = subtree.plan.as_ref();
        self.refresh_all_dynamic_proofs();
        let n = self.planner.request.blueprint().conjuncts.len();
        let mut progress = PruningEvidence::new(bounds.len(), n);
        let mut batch = ProofBatch::new(
            source.as_ref(),
            bounds,
            n > 1
                || self
                    .planner
                    .request
                    .blueprint()
                    .conjuncts
                    .first()
                    .is_some_and(|c| c.satisfy_proof.is_some() && c.falsify_proof.is_some()),
        );
        let mut pending = EvidenceQueue::default();
        let zone_cost = source.zone_stat_cost();
        for idx in 0..n {
            let Some(mut binding) = self.planner.evidence_binding(
                idx,
                EvidenceScope::Root,
                &subtree.satisfaction_by_slot,
            ) else {
                continue;
            };
            if zone_cost == Some(EvidenceCost::InMemory) {
                self.consume_resident_proofs(idx, &mut binding, &mut batch, &mut progress)?;
                if progress.exhausted() {
                    return Ok(Acquisition::Ready(Some(progress)));
                }
                if progress.proven(idx) {
                    continue;
                }
            }
            let plan = self.plan_index(idx, binding, source, subtree, zone_cost);
            pending.push(idx, plan);
        }
        if pending.is_empty() {
            return Ok(Acquisition::Ready(Some(progress)));
        }
        progress.restrict_acquisition(&subtree.rows(), data.row_count());
        if progress.exhausted_in(bounds) {
            return Ok(Acquisition::Ready(Some(progress)));
        }
        let bytes = pending.bytes();
        let pending = pending.into_ordered();
        let task = self.evidence_task(
            Arc::clone(source),
            bounds,
            0..data.row_count(),
            pending,
            progress,
        );
        Ok(Acquisition::Pending { task, bytes })
    }

    fn evidence_task(
        &self,
        evidence: Arc<dyn EvidenceSource>,
        bounds: &ZoneBounds,
        row_range: Range<u64>,
        pending: Vec<(usize, EvidencePlan)>,
        mut progress: PruningEvidence,
    ) -> EvidenceTask {
        let alternative = Alternative::for_queue(&pending, &self.shared.run);
        let competing = alternative.clone();
        let scope = alternative.as_ref().map_or_else(
            || Arc::clone(&self.shared.io_scope),
            |_| Arc::new(self.shared.io_scope.child()),
        );
        let session = self.shared.request.session().clone();
        let observer = self.shared.observer.clone();
        let node = NodeTask::for_worker(
            evidence,
            bounds.clone(),
            scope,
            move |source, bounds, io| {
                Box::pin(async move {
                    let observer = observer.as_deref();
                    let mut ctx = ExecutionCtx::new(session);
                    let mut batch = ProofBatch::new(
                        source,
                        bounds,
                        pending.len() > 1
                            || pending
                                .first()
                                .is_some_and(|(_, p)| p.falsify.is_some() && p.satisfy.is_some()),
                    );
                    let mut waited_for_cold = false;
                    for (idx, mut plan) in pending {
                        if waited_for_cold
                            && !plan.reprice(
                                io.scheduler(),
                                source,
                                competing.as_deref().and_then(Alternative::peers),
                                observer,
                            )
                        {
                            continue;
                        }
                        waited_for_cold |= plan.deferred_bytes().is_some();
                        let operation = async {
                            if let Some(proof) = &plan.falsify {
                                let mask = batch.eval(proof, io, &mut ctx).await?;
                                progress.falsify(&mask, plan.strength);
                                if let Some(observer) = observer {
                                    observer.emit(EvidenceEvent::ZonesEvaluated {
                                        id: plan.decision_id,
                                        satisfaction_by_slot: false,
                                    });
                                }
                                if progress.exhausted_in(bounds) {
                                    return Ok(());
                                }
                            }
                            if let Some(proof) = &plan.satisfy {
                                let mask = batch.eval(proof, io, &mut ctx).await?;
                                progress.satisfy(idx, mask, plan.strength);
                                if let Some(observer) = observer {
                                    observer.emit(EvidenceEvent::ZonesEvaluated {
                                        id: plan.decision_id,
                                        satisfaction_by_slot: true,
                                    });
                                }
                                if progress.proven(idx) {
                                    return Ok(());
                                }
                            }
                            if let Some(probe) = &plan.index {
                                if let Some(observer) = observer {
                                    observer.emit(EvidenceEvent::ProbeStarted {
                                        id: plan.decision_id,
                                    });
                                }
                                let result = probe.probe(source, row_range.clone(), io).await?;
                                if let Some(observer) = observer {
                                    observer.finish(plan.decision_id, &result);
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
            },
        );
        EvidenceTask { node, alternative }
    }
}
