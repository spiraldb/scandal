//! Reduce a proof against the selection that actually precedes it. Only
//! the issuer publishes telemetry and checks live dynamic generations.

use super::*;
use crate::scan::EvidenceEvent;
use crate::scan::planner::metadata_aggregates::{
    AggregateInputs, ResidualAggregateRows, ZoneAggregateCoverage,
};

pub(super) struct ColumnEvidence {
    pub(super) idx: usize,
    pub(super) generation: Option<u64>,
    pub(super) bounds: Option<ZoneBounds>,
    pub(super) progress: PruningEvidence,
}

struct Counts {
    live_before: u64,
    live_after: u64,
    newly_proven: u64,
}

struct Credit {
    column: Option<usize>,
    rejected_at: Option<u64>,
    counts: Option<Counts>,
    static_zones: u64,
    dynamic_zones: u64,
}

impl Credit {
    fn reduce(
        column: Option<usize>,
        generation: Option<u64>,
        progress: PruningEvidence,
        bounds: Option<&ZoneBounds>,
        active: &RowSet,
        satisfaction: &mut SatisfactionBySlot,
        observe: bool,
    ) -> (PruningResult, Self) {
        let prior = observe.then(|| satisfaction.clone());
        let result = progress.finish(bounds, active, satisfaction);
        let live = &result.candidate_rows;
        let counts = prior.map(|prior| {
            let count = |proof: &ConjunctSatisfaction| match proof {
                ConjunctSatisfaction::None => 0,
                ConjunctSatisfaction::Partial(rows) => live.intersect(rows).len(),
                ConjunctSatisfaction::All | ConjunctSatisfaction::AllAtGen(_) => live.len(),
            };
            Counts {
                live_before: active.len(),
                live_after: live.len(),
                newly_proven: prior
                    .iter()
                    .zip(satisfaction.iter())
                    .map(|(old, new)| count(new).saturating_sub(count(old)))
                    .sum(),
            }
        });
        let credit = Self {
            column,
            rejected_at: generation.filter(|_| live.is_empty()),
            counts,
            static_zones: result.static_zones_pruned,
            dynamic_zones: result.dynamic_zones_pruned,
        };
        (result, credit)
    }

    fn publish(self, worker: &mut ScanWorker) {
        if let Some(counts) = self.counts
            && let Some(observer) = &worker.registration.bindings.evidence_observer
        {
            observer.start(|id| EvidenceEvent::ScopeApplied {
                id,
                conjunct: self.column,
                live_before: counts.live_before,
                live_after: counts.live_after,
                newly_proven: counts.newly_proven,
            });
        }
        let pruned = self.static_zones + self.dynamic_zones;
        if pruned != 0 {
            worker.stats.static_zones_pruned += self.static_zones;
            worker.stats.dynamic_zones_pruned += self.dynamic_zones;
            if worker.planner.request.program().is_scalar_aggregate() {
                worker.stats.aggregate_zones_pruned += pruned;
            }
            worker.flush_telemetry();
        }
        if let (Some(idx), Some(generation)) = (self.column, self.rejected_at)
            && generation == worker.conjunct_dyn_gen(idx)
        {
            let ewma = &worker.registration.bindings.ewma;
            ewma.record(idx, 0, 100, 0);
            ewma.record_dynamic_selectivity(idx, generation, 0);
        }
    }
}

pub(super) struct AppliedFields {
    rows: RowSet,
    satisfaction: SatisfactionBySlot,
    credits: SmallVec<[Credit; 1]>,
}

impl AppliedFields {
    pub(super) fn reduce(
        mut rows: RowSet,
        mut satisfaction: SatisfactionBySlot,
        columns: impl IntoIterator<Item = ColumnEvidence>,
        observe: bool,
    ) -> Self {
        let mut credits = SmallVec::new();
        for column in columns {
            if rows.is_empty() {
                break;
            }
            if column.progress.unchanged() {
                continue;
            }
            let (decision, credit) = Credit::reduce(
                Some(column.idx),
                column.generation,
                column.progress,
                column.bounds.as_ref(),
                &rows,
                &mut satisfaction,
                observe,
            );
            rows = decision.candidate_rows;
            credits.push(credit);
        }
        for idx in 0..satisfaction.len() {
            Selection::new(&rows, &mut satisfaction).promote(idx);
        }
        Self {
            rows,
            satisfaction,
            credits,
        }
    }

    pub(super) fn publish(self, worker: &mut ScanWorker, slots: &mut SatisfactionBySlot) -> RowSet {
        *slots = self.satisfaction;
        for credit in self.credits {
            credit.publish(worker);
        }
        self.rows
    }
}

pub(super) struct AggregateSelection {
    pub(super) coverage: ZoneAggregateCoverage,
    pub(super) inputs: AggregateInputs,
    pub(super) live_rows: u64,
}

pub(super) struct AppliedSubtree {
    decision: PruningResult,
    credit: Credit,
    satisfaction: SatisfactionBySlot,
    coverage: Option<AggregateSelection>,
}

impl AppliedSubtree {
    pub(super) fn reduce(
        aggregate: Option<(&ScanProgram, &ResidualAggregateRows)>,
        progress: PruningEvidence,
        bounds: Option<&ZoneBounds>,
        total: u64,
        active: &RowSet,
        mut satisfaction: SatisfactionBySlot,
        observe: bool,
    ) -> Self {
        let (decision, credit) = Credit::reduce(
            None,
            None,
            progress,
            bounds,
            active,
            &mut satisfaction,
            observe,
        );
        let coverage = aggregate.and_then(|(program, demand)| {
            let rows = &decision.candidate_rows;
            if rows.is_empty() {
                return None;
            }
            // A subtree may inherit static satisfaction. Dynamic evidence
            // can reject rows, but never discharge a root predicate.
            let coverage = ZoneAggregateCoverage::selected(bounds?, total, rows)?
                .require_proofs(program.residuals(&satisfaction));
            Some(AggregateSelection {
                coverage,
                inputs: AggregateInputs::new(program.aggregates().len(), demand, rows),
                live_rows: rows.len(),
            })
        });
        Self {
            decision,
            credit,
            satisfaction,
            coverage,
        }
    }

    pub(super) fn publish(
        self,
        worker: &mut ScanWorker,
        subtree: &mut PendingSubtree,
    ) -> (PruningResult, Option<AggregateSelection>) {
        subtree.satisfaction_by_slot = self.satisfaction;
        self.credit.publish(worker);
        // A dynamic generation may change while a host holds the result.
        let expired = worker.revalidate_satisfaction(&mut subtree.satisfaction_by_slot);
        (self.decision, self.coverage.filter(|_| !expired))
    }
}
