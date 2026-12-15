//! Inspect one source at a time. Only completed proofs leave their binding.
//! A cold source remains a candidate until the worker prices the residual.

use rustc_hash::FxHashSet;

use super::subtree::{BeforeIo, SubtreeAcquisition};
use super::*;
use crate::compile::evidence::CompiledProof;
use crate::scan::planner::ProofStrength;
use crate::scan::planner::fields::FieldDemand;
use crate::scan::planner::metadata_aggregates::FieldAggregates;
use crate::scan::worker::filter::{Admission, Offers, Prepared};

pub(super) struct FieldJob {
    idx: usize,
    generation: Option<u64>,
    proof: Arc<CompiledProof>,
    satisfies: bool,
    strength: ProofStrength,
}

impl FieldJob {
    pub(super) fn collect(
        jobs: &mut Vec<Self>,
        idx: usize,
        generation: Option<u64>,
        binding: EvidenceBinding,
    ) {
        for (satisfies, proof) in [(false, binding.falsify), (true, binding.satisfy)] {
            if let Some(proof) = proof {
                jobs.push(Self {
                    idx,
                    generation,
                    proof,
                    satisfies,
                    strength: binding.strength,
                });
            }
        }
    }

    pub(super) fn evaluate(
        plan: &Plan,
        jobs: Vec<Self>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<ColumnEvidence>> {
        if jobs.is_empty() {
            return Ok(Vec::new());
        }
        // A field source can decode a whole statistics table. Resolve it
        // here and share hits and misses only within this plan snapshot.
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
                generation: job.generation,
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
    pub(super) async fn consume_resident(
        &mut self,
        idx: usize,
        batch: &mut ProofBatch<'_>,
        progress: &mut PruningEvidence,
        io: &mut IoCx<'_>,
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
    order: Vec<usize>,
    step: usize,
    active_rows: RowSet,
    buffers: ReadBuffers,
    paths: Vec<DeferredPath>,
}

pub(in crate::scan::worker) enum Resident {
    Filter(Box<Prepared>),
    Outcome(Box<ComputeOutput>),
    FilterOffers(Box<(Admission, Offers)>),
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
        run: impl for<'a, 's> FnOnce(&'a mut IoCx<'s>) -> BoxFuture<'a, VortexResult<Resident>>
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
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        buffers: ReadBuffers,
    ) -> VortexResult<()> {
        let filter = FilterWave {
            execution,
            order,
            step,
            active_rows,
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
                // A simple path can decode a page index just like a cross-field
                // proof. Resolve both in one CPU turn, in predicate order.
                let (mut filter, mut answers) = if needs_binding {
                    io.compute(move |ctx| {
                        let mut filter = filter;
                        let answers =
                            FieldJob::evaluate(&filter.execution.morsel.plan, wave.fields, ctx)?;
                        if !wave.pending.is_empty()
                            && !answers.last().is_some_and(|a| a.progress.exhausted())
                        {
                            let answered: FxHashSet<_> = answers.iter().map(|a| a.idx).collect();
                            for candidate in wave.pending {
                                if !answered.contains(&candidate.idx)
                                    && let Some(path) =
                                        candidate.resolve(&program, &filter.execution)?
                                {
                                    filter.paths.push(path);
                                }
                            }
                        }
                        Ok((filter, answers))
                    })
                    .await?
                } else {
                    (filter, Vec::new())
                };
                let mut ctx = ExecutionCtx::new(session);
                for path in &mut filter.paths {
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
                            path.binding.falsify.is_some() && path.binding.satisfy.is_some(),
                        );
                        path.binding
                            .consume_resident(path.c_idx, &mut batch, &mut progress, io, &mut ctx)
                            .await?;
                        answers.push(ColumnEvidence {
                            idx: path.c_idx,
                            generation: path.generation,
                            bounds: Some(bounds.clone()),
                            progress,
                        });
                    }
                }
                if answers.iter().all(|answer| answer.progress.unchanged()) {
                    return Ok(Resident::Fields(filter, None));
                }
                let rows = std::mem::take(&mut filter.active_rows);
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
            Resident::FilterOffers(result) => {
                let (admission, offers) = *result;
                self.admit_filter(admission, offers)
            }
            Resident::Filter(prepared) => self.accept_filter(*prepared),
            Resident::Outcome(output) => {
                let completed = self.complete_turn::<false>(*output)?;
                debug_assert!(completed.is_none());
                Ok(())
            }
            Resident::Aggregates(execution, buffers, demand, fields) => {
                self.finish_field_aggregates(execution, buffers, demand, fields)
            }
            Resident::Zones(acquisition) => self.check_before_lookup(acquisition),
            Resident::SubtreeOffers(acquisition, offers) => self.admit_subtree(acquisition, offers),
            Resident::PathOffers(mut wave, offers) => {
                if self.revalidate_satisfaction(&mut wave.execution.satisfaction_by_slot) {
                    wave.execution.morsel.live_rows = wave.active_rows;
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
                    filter.active_rows =
                        applied.publish(self, &mut filter.execution.satisfaction_by_slot);
                }
                if filter.active_rows.is_empty() {
                    self.prune_morsel(filter.execution);
                    return Ok(());
                }
                if self.revalidate_satisfaction(&mut filter.execution.satisfaction_by_slot) {
                    filter.execution.morsel.live_rows = filter.active_rows;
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
            let offers = snapshot.path_offers(
                policy,
                std::mem::take(&mut wave.paths),
                &mut wave.execution,
                &wave.active_rows,
            );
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
            order,
            step,
            active_rows,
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
                    order,
                    step,
                    selection: FieldSelection::Ready(active_rows),
                    carried_bufs: buffers,
                    tasks,
                },
                bytes,
            )?;
            Ok(())
        } else {
            self.advance_filter_step(execution, order, step, active_rows, &buffers)
        }
    }
}
