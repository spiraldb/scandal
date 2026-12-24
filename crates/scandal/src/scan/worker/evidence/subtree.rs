//! A subtree owns its discovery guard across resident evaluation, optional
//! lookup and delete admission. Each operation runs at most once per binding.

use super::*;
use crate::scan::planner::expansion::EvidenceUse;

pub(in crate::scan::worker) struct SubtreeAcquisition {
    subtree: PendingSubtree,
    guard: DiscoveryGuard,
    sources: Sources,
    rows: u64,
    generations: Option<SmallVec<[u64; 4]>>,
    bindings: Vec<(usize, Option<u64>, EvidenceBinding)>,
    progress: PruningEvidence,
}

#[expect(
    clippy::large_enum_variant,
    reason = "The suspended operation is already boxed and owns this continuation"
)]
pub(in crate::scan::worker) enum BeforeIo {
    Delete {
        subtree: PendingSubtree,
        guard: DiscoveryGuard,
        rows: u64,
        deletes: Arc<dyn DeleteSource>,
    },
    Lookup(SubtreeAcquisition),
}

impl BeforeIo {
    fn scope(&mut self) -> (&mut PendingSubtree, u64) {
        match self {
            Self::Delete { subtree, rows, .. } => (subtree, *rows),
            Self::Lookup(lookup) => (&mut lookup.subtree, lookup.rows),
        }
    }
}

impl ScanWorker {
    pub(in crate::scan::worker) fn acquire_subtree_evidence(
        &mut self,
        mut subtree: PendingSubtree,
        guard: DiscoveryGuard,
        known: Option<(Sources, Arc<Plan>)>,
        rows: u64,
        generations: Option<SmallVec<[u64; 4]>>,
        demand: EvidenceUse,
    ) -> VortexResult<()> {
        let n = self.planner.request.program().conjuncts.len();
        let bindings = if demand == EvidenceUse::Evaluate {
            self.refresh_all_dynamic_proofs();
            (0..n)
                .filter_map(|idx| {
                    self.planner
                        .evidence_binding(idx, EvidenceScope::Root, &subtree.satisfaction_by_slot)
                        .map(|binding| (idx, self.bound_generation(idx), binding))
                })
                .collect()
        } else {
            Vec::new()
        };
        let plan = subtree.plan.clone();
        let make_acquisition = move |(sources, data): (Sources, Arc<Plan>)| -> SubtreeAcquisition {
            subtree.plan = data;
            let progress = PruningEvidence::new(sources.bounds().map_or(0, ZoneBounds::len));
            SubtreeAcquisition {
                subtree,
                guard,
                sources,
                rows,
                generations,
                bindings,
                progress,
            }
        };
        // Fast path: when `known` sources are already resident, evaluate all
        // `EvidenceCost::InMemory` bindings synchronously on `self.exec_ctx` without
        // boxing a `NodeTask` or allocating a fresh `ExecutionCtx`.
        let pending_acquisition = match known {
            Some(known_sources) => {
                let mut acquisition = make_acquisition(known_sources);
                if acquisition.bindings.is_empty() {
                    return self.check_before_lookup(acquisition);
                }
                let share = n > 1
                    || acquisition.bindings.first().is_some_and(|(_, _, binding)| {
                        binding.falsify.is_some() && binding.satisfy.is_some()
                    });
                let mut all_sync = true;
                if let Some(mut batch) = acquisition.sources.batch(share) {
                    acquisition
                        .bindings
                        .sort_by_key(|(_, generation, _)| generation.is_some());
                    for (idx, _, binding) in &mut acquisition.bindings {
                        if acquisition.sources.cost(&binding.columns)
                            != Some(EvidenceCost::InMemory)
                        {
                            continue;
                        }
                        if !binding.consume_resident_sync(
                            *idx,
                            &mut batch,
                            &mut acquisition.progress,
                            &mut self.exec_ctx,
                        )? {
                            all_sync = false;
                        }
                        if acquisition.progress.exhausted() {
                            all_sync = true;
                            break;
                        }
                    }
                }
                if all_sync {
                    return self.check_before_lookup(acquisition);
                }
                Ok(acquisition)
            }
            None => Err(make_acquisition),
        };

        let session = self.registration.request.session().clone();
        self.poll_resident(0, move |io| {
            Box::pin(async move {
                let mut acquisition = match pending_acquisition {
                    Ok(acq) => acq,
                    Err(make_acquisition) => {
                        io.compute(move |_| Ok(make_acquisition(Sources::gather(&plan, rows))))
                            .await?
                    }
                };
                if acquisition.bindings.is_empty() {
                    return Ok(Resident::Zones(acquisition));
                }
                let share = n > 1
                    || acquisition.bindings.first().is_some_and(|(_, _, binding)| {
                        binding.falsify.is_some() && binding.satisfy.is_some()
                    });
                if let Some(mut batch) = acquisition.sources.batch(share) {
                    let mut ctx = ExecutionCtx::new(session);
                    acquisition
                        .bindings
                        .sort_by_key(|(_, generation, _)| generation.is_some());
                    for (idx, _, binding) in &mut acquisition.bindings {
                        if acquisition.sources.cost(&binding.columns)
                            != Some(EvidenceCost::InMemory)
                        {
                            continue;
                        }
                        binding
                            .consume_resident(
                                *idx,
                                &mut batch,
                                &mut acquisition.progress,
                                io,
                                &mut ctx,
                            )
                            .await?;
                        if acquisition.progress.exhausted() {
                            break;
                        }
                    }
                }
                Ok(Resident::Zones(acquisition))
            })
        })
    }

    pub(super) fn check_before_lookup(
        &mut self,
        mut acquisition: SubtreeAcquisition,
    ) -> VortexResult<()> {
        if !acquisition.sources.available() {
            // No partition survived validation and no lookup can use these
            // bindings. Descend without preparing a sibling proof wave.
            acquisition.bindings.clear();
            return self.admit_subtree(acquisition, Vec::new());
        }
        let indexed = acquisition.sources.has_indexes();
        acquisition.bindings.retain(|(idx, _, binding)| {
            !acquisition.progress.proven(*idx)
                && (indexed || binding.falsify.is_some() || binding.satisfy.is_some())
        });
        if acquisition.bindings.is_empty() || acquisition.progress.exhausted() {
            return self.admit_subtree(acquisition, Vec::new());
        }
        self.prune_before_io(BeforeIo::Lookup(acquisition))
    }

    // A sibling field can settle part or all of a root predicate. Only now
    // can we compare each offer with the exact inputs it could still avoid.
    fn price_subtree(
        &mut self,
        mut acquisition: SubtreeAcquisition,
        active: RowSet,
        promote: bool,
    ) -> VortexResult<()> {
        let snapshot = self.compute_snapshot();
        let policy = self.registration.options.evidence_policy;
        let indexes = Arc::clone(&self.planner.prepared_indexes);
        let price = move |_: &mut ExecutionCtx| {
            let subtree = &mut acquisition.subtree;
            let sources = &acquisition.sources;
            let progress = &mut acquisition.progress;
            let bindings = std::mem::take(&mut acquisition.bindings);
            if promote {
                let slots = &mut subtree.satisfaction_by_slot;
                for idx in 0..slots.len() {
                    Selection::new(&active, slots).promote(idx);
                }
            }
            subtree.restrict(active.clone(), acquisition.rows);
            progress.restrict_acquisition(&active, acquisition.rows);
            let mut offers = Vec::new();
            if progress.exhausted_in(sources.bounds()) {
                return Ok(Resident::SubtreeOffers(acquisition, offers));
            }
            let residuals = snapshot.residuals(&subtree.satisfaction_by_slot);
            for (idx, generation, binding) in bindings {
                if generation != snapshot.generation(idx) || residuals.covers(idx) {
                    continue;
                }
                let demand =
                    progress.preview(idx, sources.bounds(), residuals.outstanding(idx, &active));
                if demand.is_empty() {
                    continue;
                }
                let lookup = sources.lookup(|source| {
                    if binding.can_prepare {
                        indexes.get_or_bind(&snapshot.bindings.program, source, idx)
                    } else {
                        source
                            .bind_index(&binding.predicate)
                            .map(Arc::<dyn crate::plan::BoundIndex>::from)
                    }
                });
                let cost = sources.cost(&binding.columns);
                offers.push(Offer::new(
                    idx,
                    generation,
                    binding,
                    cost,
                    lookup,
                    policy,
                    |b| {
                        InputPreview::collect(
                            &subtree.plan,
                            &demand,
                            FilterInput::Root(&b.predicate, &b.columns),
                        )
                    },
                ));
            }
            Ok(Resident::SubtreeOffers(acquisition, offers))
        };
        self.poll_resident(0, move |io| Box::pin(io.compute(price)))
    }

    pub(super) fn admit_subtree(
        &mut self,
        acquisition: SubtreeAcquisition,
        offers: Vec<Offer>,
    ) -> VortexResult<()> {
        let SubtreeAcquisition {
            subtree,
            guard,
            sources,
            rows,
            generations,
            progress,
            ..
        } = acquisition;
        let mut pending = EvidenceQueue::default();
        for offer in offers {
            let idx = offer.idx;
            if let Acquisition::Probe(plan) = offer.admit(self, &subtree.subtree_context, false) {
                pending.push(idx, plan);
            }
        }
        let evidence = SubtreeEvidence {
            physical_rows: rows,
            zones: sources.zones,
            generations,
        };
        if pending.is_empty() {
            return self.finish_subtree_evidence(subtree, guard, evidence, progress);
        }
        let bytes = pending.bytes();
        let task = self.evidence_task(
            evidence.zones.clone(),
            0..rows,
            pending.into_ordered(),
            progress,
        );
        self.poll_pending_evidence_slot(
            PendingEvidence::Subtree {
                subtree,
                subtree_evidence: evidence,
                discovery_guard: guard,
                task,
            },
            bytes,
        )?;
        Ok(())
    }

    pub(in crate::scan::worker) fn check_before_delete(
        &mut self,
        subtree: PendingSubtree,
        guard: DiscoveryGuard,
        rows: u64,
        deletes: Arc<dyn DeleteSource>,
    ) -> VortexResult<()> {
        self.prune_before_io(BeforeIo::Delete {
            subtree,
            guard,
            rows,
            deletes,
        })
    }

    fn prune_before_io(&mut self, mut next: BeforeIo) -> VortexResult<()> {
        let (subtree, _) = next.scope();
        let mut plan = &subtree.plan;
        while let Plan::Visibility {
            data,
            visibility: crate::plan::RowVisibility::Deferred(_),
        } = plan.as_ref()
        {
            plan = data;
        }
        let n = self.planner.request.program().conjuncts.len();
        if n == 0 || !matches!(plan.as_ref(), Plan::Struct { .. }) {
            return self.finish_before_io(next, None);
        }
        self.refresh_all_dynamic_proofs();
        let plan = Arc::clone(plan);
        let mut jobs = Vec::new();
        for idx in 0..n {
            if let Some(binding) = self.planner.evidence_binding(
                idx,
                EvidenceScope::Root,
                &subtree.satisfaction_by_slot,
            ) {
                FieldJob::collect(&mut jobs, idx, binding);
            }
        }
        if jobs.is_empty() {
            return self.finish_before_io(next, None);
        }
        let observe = self.registration.bindings.evidence_observer.is_some();
        let (subtree, rows) = next.scope();
        let active = subtree.rows(rows).into_owned();
        let slots = std::mem::take(&mut subtree.satisfaction_by_slot);
        self.poll_resident(0, move |io| {
            Box::pin(async move {
                let answers = io
                    .compute(move |ctx| {
                        let answers = FieldJob::evaluate(&plan, jobs, ctx)?;
                        Ok(AppliedFields::reduce(active, slots, answers, observe))
                    })
                    .await?;
                Ok(Resident::BeforeIo(next, answers))
            })
        })
    }

    pub(super) fn finish_before_io(
        &mut self,
        mut next: BeforeIo,
        answers: Option<AppliedFields>,
    ) -> VortexResult<()> {
        let promote = answers.is_none();
        let (subtree, rows) = next.scope();
        let active = match answers {
            Some(applied) => applied.publish(self, &mut subtree.satisfaction_by_slot),
            None => subtree.rows(rows).into_owned(),
        };
        match next {
            BeforeIo::Delete {
                mut subtree,
                guard,
                deletes,
                ..
            } => {
                if promote {
                    let satisfaction = &mut subtree.satisfaction_by_slot;
                    for idx in 0..satisfaction.len() {
                        Selection::new(&active, satisfaction).promote(idx);
                    }
                }
                subtree.restrict(active.clone(), rows);
                if active.is_empty() {
                    self.registration.output.retire_if_placed(
                        subtree.subtree_context.row_placement.delivery_row_range(),
                    );
                    return Ok(());
                }
                let task = self.spawn_delete_task(deletes, active);
                self.poll_pending_node_slot(
                    PendingNodeTask::Delete {
                        subtree,
                        discovery_guard: guard,
                        task,
                    },
                    0,
                )?;
                Ok(())
            }
            BeforeIo::Lookup(acquisition) => self.price_subtree(acquisition, active, promote),
        }
    }

    pub(in crate::scan::worker) fn finish_subtree_evidence(
        &mut self,
        mut subtree: PendingSubtree,
        guard: DiscoveryGuard,
        evidence: SubtreeEvidence,
        progress: PruningEvidence,
    ) -> VortexResult<()> {
        let program = Arc::clone(self.planner.request.program());
        if !program.is_aggregate() && progress.unchanged() {
            return self.publish_subtree_evidence(subtree, guard, &evidence, None);
        }
        let aggregate = program
            .is_aggregate()
            .then(|| subtree.subtree_context.residual_aggregate_rows.clone());
        let total = evidence.physical_rows;
        let bounds = evidence.zones.as_ref().map(|(_, bounds)| bounds.clone());
        let active = subtree.rows(total).into_owned();
        let slots = std::mem::take(&mut subtree.satisfaction_by_slot);
        let observe = self.registration.bindings.evidence_observer.is_some();
        self.poll_resident(0, move |io| {
            Box::pin(async move {
                let applied = io
                    .compute(move |_| {
                        Ok(AppliedSubtree::reduce(
                            aggregate.as_ref().map(|demand| (program.as_ref(), demand)),
                            progress,
                            bounds.as_ref(),
                            total,
                            &active,
                            slots,
                            observe,
                        ))
                    })
                    .await?;
                Ok(Resident::Subtree(subtree, guard, evidence, applied))
            })
        })
    }

    pub(super) fn publish_subtree_evidence(
        &mut self,
        subtree: PendingSubtree,
        guard: DiscoveryGuard,
        evidence: &SubtreeEvidence,
        applied: Option<AppliedSubtree>,
    ) -> VortexResult<()> {
        if let Some((subtree, _guard)) =
            self.apply_subtree_evidence(subtree, guard, evidence, applied)?
        {
            self.registration.publish(subtree, None);
        }
        Ok(())
    }
}
