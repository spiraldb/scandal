//! Inspect one source at a time. Only completed proofs leave their binding.
//! A cold source remains a candidate until the worker prices the residual.

use crate::scan::planner::evaluation::FilterCursor;
use futures::future::BoxFuture;
use rustc_hash::FxHashSet;

use super::subtree::{BeforeIo, SubtreeAcquisition};
use super::*;
use crate::compile::evidence::CompiledProof;
use crate::scan::planner::ProofStrength;
use crate::scan::planner::fields::FieldDemand;
use crate::scan::planner::metadata_aggregates::FieldAggregates;

pub(super) struct FieldJob {
    idx: usize,
    proof: Arc<CompiledProof>,
    satisfies: bool,
    strength: ProofStrength,
}

impl FieldJob {
    pub(super) fn collect(jobs: &mut Vec<Self>, idx: usize, binding: EvidenceBinding) {
        for (satisfies, proof) in [(false, binding.falsify), (true, binding.satisfy)] {
            if let Some(proof) = proof {
                jobs.push(Self {
                    idx,
                    proof,
                    satisfies,
                    strength: binding.strength,
                });
            }
        }
    }

    pub(super) fn evaluate(
        plan: &Plan,
        mut jobs: Vec<Self>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<ColumnEvidence>> {
        if jobs.is_empty() {
            return Ok(Vec::new());
        }
        // A field source can decode a whole statistics table. Resolve it
        // here and share hits and misses only within this plan snapshot.
        // Resolve competing resident exclusions in the same order as opening
        // evidence. Only a subsequent snapshot can claim the remaining rows.
        jobs.sort_by_key(|job| job.strength == ProofStrength::Dynamic);
        let mut fields = plan.field_proofs();
        let mut answers = Vec::new();
        for job in jobs {
            let Some(result) = fields.evaluate(&job.proof, ctx)? else {
                continue;
            };
            let mut progress = PruningEvidence::new(result.bounds.len());
            if job.satisfies {
                progress.satisfy(job.idx, result.mask, job.strength);
            } else {
                progress.falsify(&result.mask, job.strength);
            }
            let exhausted = progress.exhausted();
            answers.push(ColumnEvidence {
                idx: job.idx,
                bounds: Some(result.bounds),
                progress,
            });
            if exhausted {
                break;
            }
        }
        Ok(answers)
    }
}

impl EvidenceBinding {
    /// Synchronous fast path using `ProofBatch::eval_resident_sync` on the worker's
    /// `ExecutionCtx`. Returns `Ok(true)` if every proof on this binding was resolved
    /// synchronously, or `Ok(false)` if any proof requires async fallback.
    pub(super) fn consume_resident_sync(
        &mut self,
        idx: usize,
        batch: &mut ProofBatch<'_>,
        progress: &mut PruningEvidence,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        let mut all_sync = true;
        if let Some(proof) = &self.falsify {
            match batch.eval_resident_sync(proof, ctx)? {
                Some(mask) => {
                    progress.falsify(&mask, self.strength);
                    self.falsify = None;
                }
                None => all_sync = false,
            }
        }
        if !progress.exhausted()
            && let Some(proof) = &self.satisfy
        {
            match batch.eval_resident_sync(proof, ctx)? {
                Some(mask) => {
                    progress.satisfy(idx, mask, self.strength);
                    self.satisfy = None;
                }
                None => all_sync = false,
            }
        }
        Ok(all_sync)
    }

    pub(super) async fn consume_resident(
        &mut self,
        idx: usize,
        batch: &mut ProofBatch<'_>,
        progress: &mut PruningEvidence,
        io: &mut IoContext<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        if let Some(proof) = &self.falsify
            && let Some(mask) = batch.eval_resident(proof, io, ctx).await?
        {
            progress.falsify(&mask, self.strength);
            self.falsify = None;
        }
        if !progress.exhausted()
            && let Some(proof) = &self.satisfy
            && let Some(mask) = batch.eval_resident(proof, io, ctx).await?
        {
            progress.satisfy(idx, mask, self.strength);
            self.satisfy = None;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(in crate::scan::worker) struct FieldWave {
    pub(super) fields: Vec<FieldJob>,
    pub(super) pending: Vec<PathCandidate>,
    pub(super) paths: Vec<DeferredPath>,
}

impl FieldWave {
    pub(in crate::scan::worker) fn is_empty(&self) -> bool {
        self.fields.is_empty() && self.pending.is_empty() && self.paths.is_empty()
    }
}

pub(in crate::scan::worker) struct FilterWave {
    execution: MorselExecution,
    cursor: FilterCursor,
    buffers: ReadBuffers,
    paths: Vec<DeferredPath>,
}

pub(in crate::scan::worker) enum Resident {
    Zones(SubtreeAcquisition),
    SubtreeOffers(SubtreeAcquisition, Vec<Offer>),
    PathOffers(FilterWave, Vec<(Offer, Sources, u64)>),
    Aggregates(
        MorselExecution,
        ReadBuffers,
        FieldDemand,
        Option<FieldAggregates>,
    ),
    Fields(FilterWave, Option<AppliedFields>),
    BeforeIo(BeforeIo, AppliedFields),
    Subtree(
        PendingSubtree,
        DiscoveryGuard,
        SubtreeEvidence,
        AppliedSubtree,
    ),
}

impl ScanWorker {
    pub(in crate::scan::worker) fn poll_resident(
        &mut self,
        bytes: usize,
        run: impl for<'a, 's> FnOnce(&'a mut IoContext<'s>) -> BoxFuture<'a, VortexResult<Resident>>
        + Send
        + 'static,
    ) -> VortexResult<()> {
        let scope = Arc::clone(&self.registration.io_scope);
        let task = NodeTask::for_worker(Arc::new(()), (), scope, move |_, _, io| run(io));
        self.poll_pending_evidence_slot(PendingEvidence::Resident(task), bytes)?;
        Ok(())
    }

    pub(in crate::scan::worker) fn start_field_wave(
        &mut self,
        wave: FieldWave,
        execution: MorselExecution,
        cursor: FilterCursor,
        buffers: ReadBuffers,
    ) -> VortexResult<()> {
        let filter = FilterWave {
            execution,
            cursor,
            buffers,
            paths: wave.paths,
        };
        let needs_binding = !wave.fields.is_empty() || !wave.pending.is_empty();
        if !needs_binding
            && !filter
                .paths
                .iter()
                .any(|p| p.zones == Some(EvidenceCost::InMemory))
        {
            return self.finish_field_wave(filter);
        }
        let session = self.registration.request.session().clone();
        let program = Arc::clone(self.planner.request.program());
        let observe = self.registration.bindings.evidence_observer.is_some();
        self.poll_resident(filter.buffers.total_bytes(), move |io| {
            Box::pin(async move {
                // Coalesce field binding, in-memory zone proofs, and reduction into one
                // `io.compute` turn using pure synchronous `eval_resident_sync` (zero
                // `IoScope`/`IoSession`/`IoContext`, preserves the scan's `ExecutionCtx`).
                // On the first path that needs async work, stop and defer `path_idx..`
                // in exact order so `Static`-before-`Dynamic` and `exhausted()` semantics
                // are strictly preserved.
                let (mut filter, mut answers, deferred_from, partial_progress, pre_applied) = io
                    .compute(move |ctx| {
                        let mut filter = filter;
                        let mut answers = if needs_binding {
                            FieldJob::evaluate(&filter.execution.morsel.plan, wave.fields, ctx)?
                        } else {
                            Vec::new()
                        };
                        if needs_binding
                            && !wave.pending.is_empty()
                            && !answers.last().is_some_and(|a| a.progress.exhausted())
                        {
                            let answered: FxHashSet<_> = answers.iter().map(|a| a.idx).collect();
                            for candidate in wave.pending {
                                let was_answered = answered.contains(&candidate.idx);
                                if was_answered {
                                    // Preserve per-field `Plan::Indexed` lookups even when
                                    // `field_zones` already ran resident zone stats without
                                    // proving the conjunct. Only skip lowering when the field
                                    // source explicitly declares no per-field secondary index.
                                    let already_proven = answers.iter().any(|a| {
                                        a.idx == candidate.idx && a.progress.proven(candidate.idx)
                                    });
                                    let needs_index_lookup = !already_proven
                                        && match filter.execution.morsel.plan.as_ref() {
                                            Plan::Struct { fields, .. } => {
                                                match ScanWorker::preview_field(
                                                    &program.conjuncts[candidate.idx].eval,
                                                    fields.dtype(),
                                                ) {
                                                    Some(id) => fields.may_have_field_index(id),
                                                    None => true,
                                                }
                                            }
                                            _ => false,
                                        };
                                    if !needs_index_lookup {
                                        continue;
                                    }
                                    if let Some(mut path) =
                                        candidate.resolve(&program, &filter.execution)?
                                    {
                                        path.binding.falsify = None;
                                        path.binding.satisfy = None;
                                        if path.sources.has_indexes() {
                                            filter.paths.push(path);
                                        }
                                    }
                                    continue;
                                }
                                if let Some(path) =
                                    candidate.resolve(&program, &filter.execution)?
                                {
                                    filter.paths.push(path);
                                }
                            }
                        }
                        filter
                            .paths
                            .sort_by_key(|path| path.binding.strength == ProofStrength::Dynamic);
                        let mut deferred_from: Option<usize> = None;
                        let mut partial_progress: Option<PruningEvidence> = None;
                        for (path_idx, path) in filter.paths.iter_mut().enumerate() {
                            if answers.last().is_some_and(|a| a.progress.exhausted()) {
                                break;
                            }
                            if path.zones == Some(EvidenceCost::InMemory)
                                && let Some((source, bounds)) = &path.sources.zones
                            {
                                let mut progress = PruningEvidence::new(bounds.len());
                                let mut batch = ProofBatch::new(
                                    source.as_ref(),
                                    bounds,
                                    path.binding.falsify.is_some()
                                        && path.binding.satisfy.is_some(),
                                );
                                let mut pending = false;
                                if let Some(proof) = &path.binding.falsify {
                                    match batch.eval_resident_sync(proof, ctx)? {
                                        Some(mask) => {
                                            progress.falsify(&mask, path.binding.strength);
                                            path.binding.falsify = None;
                                        }
                                        None => pending = true,
                                    }
                                }
                                if !pending
                                    && !progress.exhausted()
                                    && let Some(proof) = &path.binding.satisfy
                                {
                                    match batch.eval_resident_sync(proof, ctx)? {
                                        Some(mask) => {
                                            progress.satisfy(
                                                path.c_idx,
                                                mask,
                                                path.binding.strength,
                                            );
                                            path.binding.satisfy = None;
                                        }
                                        None => pending = true,
                                    }
                                }
                                if pending {
                                    deferred_from = Some(path_idx);
                                    partial_progress = Some(progress);
                                    break;
                                }
                                answers.push(ColumnEvidence {
                                    idx: path.c_idx,
                                    bounds: Some(bounds.clone()),
                                    progress,
                                });
                            }
                        }
                        if deferred_from.is_none() {
                            let applied = if answers.iter().all(|a| a.progress.unchanged()) {
                                None
                            } else {
                                let rows = std::mem::take(&mut filter.execution.morsel.live_rows);
                                let slots =
                                    std::mem::take(&mut filter.execution.satisfaction_by_slot);
                                Some(AppliedFields::reduce(rows, slots, answers, observe))
                            };
                            return Ok((filter, Vec::new(), None, None, Some(applied)));
                        }
                        Ok((filter, answers, deferred_from, partial_progress, None))
                    })
                    .await?;
                if let Some(applied) = pre_applied {
                    return Ok(Resident::Fields(filter, applied));
                }
                if let Some(start_idx) = deferred_from {
                    let mut ctx = ExecutionCtx::new(session);
                    let mut partial = partial_progress;
                    for path in &mut filter.paths[start_idx..] {
                        if answers.last().is_some_and(|a| a.progress.exhausted()) {
                            break;
                        }
                        if path.zones == Some(EvidenceCost::InMemory)
                            && let Some((source, bounds)) = &path.sources.zones
                        {
                            let mut progress = partial
                                .take()
                                .unwrap_or_else(|| PruningEvidence::new(bounds.len()));
                            let mut batch = ProofBatch::new(
                                source.as_ref(),
                                bounds,
                                path.binding.falsify.is_some() && path.binding.satisfy.is_some(),
                            );
                            path.binding
                                .consume_resident(
                                    path.c_idx,
                                    &mut batch,
                                    &mut progress,
                                    io,
                                    &mut ctx,
                                )
                                .await?;
                            answers.push(ColumnEvidence {
                                idx: path.c_idx,
                                bounds: Some(bounds.clone()),
                                progress,
                            });
                        }
                    }
                }
                if answers.iter().all(|answer| answer.progress.unchanged()) {
                    return Ok(Resident::Fields(filter, None));
                }
                let rows = std::mem::take(&mut filter.execution.morsel.live_rows);
                let slots = std::mem::take(&mut filter.execution.satisfaction_by_slot);
                let applied = io
                    .compute(move |_| Ok(AppliedFields::reduce(rows, slots, answers, observe)))
                    .await?;
                Ok(Resident::Fields(filter, Some(applied)))
            })
        })
    }

    pub(in crate::scan::worker) fn resume_resident(
        &mut self,
        result: Resident,
    ) -> VortexResult<()> {
        match result {
            Resident::Aggregates(execution, buffers, demand, fields) => {
                self.finish_field_aggregates(execution, buffers, demand, fields)
            }
            Resident::Zones(acquisition) => self.check_before_lookup(acquisition),
            Resident::SubtreeOffers(acquisition, offers) => self.admit_subtree(acquisition, offers),
            Resident::PathOffers(mut wave, offers) => {
                if self.revalidate_satisfaction(&mut wave.execution.satisfaction_by_slot) {
                    return self.rerun_invalidated_dynamic_filter(wave.execution, &wave.buffers);
                }
                self.admit_paths(wave, offers)
            }
            Resident::BeforeIo(next, answers) => self.finish_before_io(next, Some(answers)),
            Resident::Subtree(subtree, guard, evidence, applied) => {
                self.publish_subtree_evidence(subtree, guard, &evidence, Some(applied))
            }
            Resident::Fields(mut filter, answers) => {
                if let Some(applied) = answers {
                    filter.execution.morsel.live_rows =
                        applied.publish(self, &mut filter.execution.satisfaction_by_slot);
                }
                if filter.execution.morsel.live_rows.is_empty() {
                    self.prune_morsel(filter.execution);
                    return Ok(());
                }
                if self.revalidate_satisfaction(&mut filter.execution.satisfaction_by_slot) {
                    return self
                        .rerun_invalidated_dynamic_filter(filter.execution, &filter.buffers);
                }
                self.finish_field_wave(filter)
            }
        }
    }

    fn finish_field_wave(&mut self, mut wave: FilterWave) -> VortexResult<()> {
        if wave.paths.is_empty() {
            return self.admit_paths(wave, Vec::new());
        }
        let snapshot = self.compute_snapshot();
        let policy = self.registration.options.evidence_policy;
        let bytes = wave.buffers.total_bytes();
        let price = move |_: &mut ExecutionCtx| {
            let offers =
                snapshot.path_offers(policy, std::mem::take(&mut wave.paths), &mut wave.execution);
            Ok(Resident::PathOffers(wave, offers))
        };
        self.poll_resident(bytes, move |io| Box::pin(io.compute(price)))
    }

    fn admit_paths(
        &mut self,
        wave: FilterWave,
        offers: Vec<(Offer, Sources, u64)>,
    ) -> VortexResult<()> {
        let FilterWave {
            execution,
            cursor,
            buffers,
            ..
        } = wave;
        if let Some((tasks, bytes)) =
            self.spawn_path_evidence(offers, &execution.morsel.subtree_context)
        {
            let bytes = bytes.saturating_add(buffers.total_bytes());
            self.poll_pending_evidence_slot(
                PendingEvidence::Fields {
                    execution,
                    cursor,
                    selection: FieldSelection::Ready,
                    carried_bufs: buffers,
                    tasks,
                },
                bytes,
            )?;
            Ok(())
        } else {
            self.advance_filter_step(execution, cursor, &buffers)
        }
    }
}
