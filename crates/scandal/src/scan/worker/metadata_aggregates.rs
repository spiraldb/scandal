//! Probe only immediately available metadata. Zone math and state updates
//! consume owned answers after the driver relinquishes its I/O session.

use super::application::AggregateSelection;
use super::evidence::Resident;
use super::*;
use crate::compile::program::PartialMergeStrategy;
use crate::plan::SumBounds;
use crate::scan::compute::metadata::{
    Answers, GroupFacts, MeasureColumn, MeasureFacts, MetadataFacts, MetadataScope,
};
use crate::scan::planner::fields::FieldDemand;
use crate::scan::planner::metadata_aggregates::{
    FieldAggregates, GroupRequest, MeasureRequests, ZoneAggregateCoverage,
};

impl ScanWorker {
    /// A missing, deferred or incorrectly shaped answer leaves the exact input
    /// selection to the decode path. Never zip a prefix onto unrelated zones.
    fn resident_partials(
        &mut self,
        source: &Arc<dyn ZoneSource>,
        requests: &[AggRequest],
        mask: &ZoneSelection,
    ) -> VortexResult<Option<Answers>> {
        if let Some(job) = Arc::clone(source).resident_aggregates(requests, mask) {
            return Ok(Some(Answers::Resident(job)));
        }
        // Only the legacy asynchronous fallback needs a cost check. A
        // resident job is intrinsically incapable of requesting storage.
        if source.zone_stat_cost_all() != Some(EvidenceCost::InMemory) {
            return Ok(None);
        }
        let mut io = IoContext::new(&self.registration.io_scope, &mut self.io_session);
        let mut io = io.immediate();
        let mut task = source.eval_aggregates(requests, mask, &mut io);
        let Poll::Ready(result) = task.as_mut().poll(&mut Context::from_waker(Waker::noop()))
        else {
            return Ok(None);
        };
        let columns = result?;
        if columns.len() != requests.len()
            || columns.iter().any(|c| c.len() != mask.selected_count())
        {
            return Ok(None);
        }
        Ok(Some(Answers::Ready(columns)))
    }

    fn measure_facts(
        &mut self,
        source: &Arc<dyn ZoneSource>,
        coverage: ZoneAggregateCoverage,
        whole_domain: Option<ZoneSelection>,
        slots: impl Iterator<Item = usize>,
        requests: &[AggRequest],
        answers: Answers,
    ) -> VortexResult<MeasureFacts> {
        let mut columns = Vec::with_capacity(requests.len());
        for (slot, request) in slots.zip(requests) {
            let strategy = self.planner.request.partial_merge_strategy(slot);
            let mut proof = None;
            if strategy == PartialMergeStrategy::NeedsProof
                && let Some(bounds) = SumBounds::for_request(request)
                && !matches!(&answers, Answers::Ready(ready) if ready[columns.len()].iter().all(Option::is_none))
            {
                let selected = whole_domain
                    .as_ref()
                    .unwrap_or_else(|| coverage.eligible_zones());
                if let Some(columns) = self.resident_partials(source, &bounds.requests, selected)? {
                    proof = Some((bounds, columns));
                }
            }
            columns.push(MeasureColumn {
                slot,
                strategy,
                proof,
            });
        }
        Ok(MeasureFacts {
            coverage,
            whole_domain,
            columns,
            answers,
        })
    }

    pub(super) fn subtree_facts(
        &mut self,
        subtree: &mut PendingSubtree,
        source: &Arc<dyn ZoneSource>,
        data_rows: u64,
        decision: &PruningResult,
        selection: AggregateSelection,
    ) -> VortexResult<Option<MetadataFacts>> {
        let AggregateSelection {
            coverage,
            inputs,
            live_rows,
        } = selection;
        let program = self.planner.request.program();
        let data = &subtree.plan;
        let selected = subtree.selection.is_some();
        if !program.is_aggregate() {
            return Ok(None);
        }
        let program = Arc::clone(program);
        let group = GroupRequest::new(&program);
        if (group.is_none() && !program.is_scalar_aggregate()) || !data.proves_all_rows_visible() {
            return Ok(None);
        }
        if let Some(group) = group {
            // Root binding has already verified that grouped states can be reordered.
            if coverage.has_eligible_zones()
                && let Some(columns) =
                    self.resident_partials(source, &group.requests, coverage.eligible_zones())?
            {
                return Ok(Some(MetadataFacts::Groups(GroupFacts {
                    coverage,
                    fields: vec![((0..group.requests.len()).collect(), columns)],
                    counts: Vec::new(),
                })));
            }
            return Ok(None);
        }
        let bounds = coverage.bounds().clone();
        let live_count = decision.live_zones.count() as u64;
        let report = !subtree.subtree_context.reported_aggregate_zones;
        let requests = program.aggregates();
        let demand = &subtree.subtree_context.residual_aggregate_rows;
        let measures = MeasureRequests::select(requests, |slot| {
            demand.outstanding(slot)
                && self
                    .partial_window()
                    .is_none_or(|window| window.permits(slot, Some(live_rows)))
                && program.has_stable_aggregate_input(slot)
                && (self.planner.request.can_reorder_slot(slot)
                    || (demand.needs_whole(slot) && !(selected || decision.restricted)))
        });
        if coverage.has_eligible_zones()
            && !measures.requests.is_empty()
            && let Some(columns) =
                self.resident_partials(source, &measures.requests, coverage.eligible_zones())?
        {
            // A local overflow bound cannot justify reordering across
            // siblings. Include every live zone for a whole-domain proof.
            let whole_domain = self
                .reduction_row_count
                .filter(|&rows| data_rows == rows)
                .map(|_| ZoneSelection::new(bounds.len(), decision.live_zones.clone()));
            let facts = self.measure_facts(
                source,
                coverage,
                whole_domain,
                measures.slots(),
                &measures.requests,
                columns,
            )?;
            return Ok(Some(MetadataFacts::Measures {
                inputs,
                fields: vec![facts],
                report: report.then(|| (bounds.clone(), live_count)),
                dynamic: self.planner.has_any_dynamic_conjunct(),
            }));
        }
        if report {
            subtree.subtree_context.reported_aggregate_zones = true;
            self.stats.zones_with_residual_rows += live_count;
            self.flush_telemetry();
        }
        Ok(None)
    }

    pub(super) fn start_field_aggregates(
        &mut self,
        execution: MorselExecution,
        buffers: ReadBuffers,
        demand: FieldDemand,
    ) -> VortexResult<()> {
        let request = Arc::clone(&self.planner.request);
        let window = match &self.registration.delivery {
            ResultDelivery::ScalarPartials(window) => Some(Arc::clone(window)),
            _ => None,
        };
        self.poll_resident(buffers.total_bytes(), move |io| {
            Box::pin(async move {
                // Binding may decode a page index just to learn the boundaries.
                // Keep the exact morsel with its snapshot until the reply arrives.
                let projection = demand.projection;
                let (execution, fields) = io
                    .compute(move |_| {
                        let fields = FieldAggregates::prepare(
                            &request,
                            &execution.morsel,
                            projection,
                            window.as_deref(),
                        )?;
                        Ok((execution, fields))
                    })
                    .await?;
                Ok(Resident::Aggregates(execution, buffers, demand, fields))
            })
        })
    }

    pub(super) fn finish_field_aggregates(
        &mut self,
        mut execution: MorselExecution,
        buffers: ReadBuffers,
        demand: FieldDemand,
        fields: Option<FieldAggregates>,
    ) -> VortexResult<()> {
        if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
            return self.rerun_invalidated_dynamic_filter(execution, &buffers);
        }
        let Some(fields) = fields else {
            return self.project_remaining(execution, &buffers, demand);
        };
        let facts = match fields {
            FieldAggregates::Groups { coverage, fields } => {
                let mut answers = Vec::with_capacity(fields.batches.len());
                for field in fields.batches {
                    let Some(values) = self.resident_partials(
                        &field.source,
                        &field.requests,
                        coverage.eligible_zones(),
                    )?
                    else {
                        return self.project_remaining(execution, &buffers, demand);
                    };
                    answers.push((field.slots, values));
                }
                MetadataFacts::Groups(GroupFacts {
                    coverage,
                    fields: answers,
                    counts: fields.counts,
                })
            }
            FieldAggregates::Measures {
                inputs,
                fields,
                report,
            } => {
                let morsel = &execution.morsel;
                let whole = self.reduction_row_count.is_some_and(|rows| {
                    morsel.plan.row_domain().exact_rows() == Some(rows)
                        && morsel.live_rows.len() == rows
                });
                let mut answers = Vec::with_capacity(fields.len());
                for (field, coverage) in fields {
                    let Some(columns) = self.resident_partials(
                        &field.source,
                        &field.requests,
                        coverage.eligible_zones(),
                    )?
                    else {
                        continue;
                    };
                    let whole_domain = whole.then(|| coverage.eligible_zones().clone());
                    answers.push(self.measure_facts(
                        &field.source,
                        coverage,
                        whole_domain,
                        field.slots.into_iter(),
                        &field.requests,
                        columns,
                    )?);
                }
                MetadataFacts::Measures {
                    inputs,
                    fields: answers,
                    report,
                    dynamic: self.planner.has_any_dynamic_conjunct(),
                }
            }
        };
        self.queue_metadata(
            MetadataScope::Fields {
                execution,
                buffers,
                demand,
            },
            facts,
        );
        Ok(())
    }

    pub(super) fn queue_metadata(&mut self, scope: MetadataScope, facts: MetadataFacts) {
        let estimated_bytes = match &scope {
            MetadataScope::Fields { buffers, .. } => buffers.total_bytes(),
            MetadataScope::Subtree { .. } => 0,
        };
        self.push_ready_compute(
            ReadyCompute::metadata(Arc::clone(&self.registration.bindings), scope, facts),
            estimated_bytes,
        );
    }
}
