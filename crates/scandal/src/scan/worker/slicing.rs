//! Rebase proofs and selections onto physical child leases.

use super::*;

impl Worker {
    pub(super) fn push_sliced_leases(
        &mut self,
        row_range: Range<u64>,
        plan: &Arc<Plan>,
        live_rows: RowSet,
        satisfaction: &[ConjunctSatisfaction],
        retained_evidence: &RegionContext,
    ) -> VortexResult<()> {
        self.push_sliced_leases_with_deletes(
            row_range,
            plan,
            live_rows,
            satisfaction,
            retained_evidence,
            false,
        )
    }

    pub(super) fn push_sliced_leases_with_deletes(
        &mut self,
        row_range: Range<u64>,
        plan: &Arc<Plan>,
        live_rows: RowSet,
        satisfaction: &[ConjunctSatisfaction],
        retained_evidence: &RegionContext,
        has_opaque_deletes: bool,
    ) -> VortexResult<()> {
        if let Plan::RowSequence(sequence) = plan.as_ref() {
            if live_rows.is_empty() {
                self.shared.output.mark_pruned(row_range);
                return Ok(());
            }
            // Keep one mask and proof set until a partition is actually claimed.
            // An ordered LIMIT may never need the rest of the selected children.
            let (run, covered) = PartitionRun::from_sequence(
                row_range.start,
                sequence,
                self.shared.output.is_reverse_rows(),
                SeekGranularity::Row,
            )
            .with_selection(live_rows, has_opaque_deletes)?;
            if row_range.start < covered.start {
                self.shared
                    .output
                    .mark_pruned(row_range.start..covered.start);
            }
            if covered.end < row_range.end {
                self.shared.output.mark_pruned(covered.end..row_range.end);
            }
            let run = run
                .with_satisfaction(satisfaction.iter().cloned().collect())
                .bind_region(retained_evidence.clone(), self.visit_order());
            self.adopt_partition_run(Arc::new(run));
            return Ok(());
        }

        self.shared.frontier.push_lease_with_satisfaction(
            Lease::with_evidence(
                row_range,
                live_rows,
                Arc::clone(plan),
                retained_evidence.clone(),
            )
            .with_opaque_deletes(has_opaque_deletes),
            satisfaction.iter().cloned().collect(),
        );
        Ok(())
    }
}
