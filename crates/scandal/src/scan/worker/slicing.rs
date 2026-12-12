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
        if let Plan::Sequence(seq) = plan.as_ref() {
            if live_rows.is_empty() {
                self.output.mark_pruned(row_range);
                return Ok(());
            }
            if let RowSet::Indices(idxs) = &live_rows
                && seq.region_count() > 16
                && (!seq.may_open_files() || retained_evidence.grant.is_some())
                && self.output.order_buffer().is_none()
            {
                let mut sub_leases: Vec<(Range<u64>, Arc<Plan>, RowSet, SatisfactionVec)> =
                    Vec::new();
                let mut pos = 0usize;
                while pos < idxs.len() {
                    let row = idxs[pos];
                    let Some(c_idx) = seq.child_index_at_row(row) else {
                        break;
                    };
                    let cr = seq.child_row_range(c_idx);
                    let chunk_start = cr.start;
                    let chunk_end = cr.end;
                    let mut group_end = pos + 1;
                    while group_end < idxs.len() && idxs[group_end] < chunk_end {
                        group_end += 1;
                    }
                    let local: Vec<u64> = idxs[pos..group_end]
                        .iter()
                        .map(|&r| r - chunk_start)
                        .collect();
                    let shifted = RowSet::from_indices(local);
                    let sub_sat: SatisfactionVec = satisfaction
                        .iter()
                        .map(|s| s.slice_to_window(chunk_start, chunk_end, &shifted))
                        .collect();
                    let runtime_query = self.planner.sequence_query(seq.dtype(), &sub_sat, true);
                    let sub_plan = seq.materialize(c_idx, runtime_query.as_deref())?;
                    let global_range = row_range.start.saturating_add(chunk_start)
                        ..row_range.start.saturating_add(chunk_end).min(row_range.end);
                    sub_leases.push((global_range, sub_plan, shifted, sub_sat));
                    pos = group_end;
                }
                for (sub_range, sub_plan, sub_rows, sub_sat) in sub_leases.into_iter().rev() {
                    self.push_sliced_leases_with_deletes(
                        sub_range,
                        &sub_plan,
                        sub_rows,
                        &sub_sat,
                        retained_evidence,
                        has_opaque_deletes,
                    )?;
                }
                return Ok(());
            }

            // Defer mask and proof slicing until a worker claims the child. In particular,
            // an ordered LIMIT may never reach most of a preloaded delete vector's sequence.
            let sequence: Arc<dyn crate::plan::PlanSequence> = if self.output.is_reverse_rows() {
                Arc::new(crate::scan::driver::ReversedPlanSequence::new(Arc::clone(
                    seq,
                )))
            } else {
                Arc::clone(seq)
            };
            let (run, covered) =
                ConcatRun::from_sequence(row_range.start, sequence, SeekGranularity::Row)
                    .with_selection(live_rows, has_opaque_deletes, self.output.is_reverse_rows())?;
            if row_range.start < covered.start {
                self.output.mark_pruned(row_range.start..covered.start);
            }
            if covered.end < row_range.end {
                self.output.mark_pruned(covered.end..row_range.end);
            }
            let run = run
                .with_satisfaction(satisfaction.iter().cloned().collect())
                .with_retained_evidence(retained_evidence.clone());
            self.adopt_concat_run(Arc::new(run));
            return Ok(());
        }

        if let Plan::Concat(children) = plan.as_ref() {
            // Fast path for sparse point-row selections (`RowSet::Indices`) on multi-chunk plans:
            // binary-search cumulative chunk ends in O(K log C) instead of intersecting every chunk.
            if let RowSet::Indices(idxs) = &live_rows
                && children.len() > 16
                && let Some(ends) = children.ends()
                && self.output.order_buffer().is_none()
            {
                let mut sub_leases: Vec<(Range<u64>, Arc<Plan>, RowSet, SatisfactionVec)> =
                    Vec::new();
                let mut pos = 0usize;
                while pos < idxs.len() {
                    let row = idxs[pos];
                    let c_idx = ends.partition_point(|&end| end <= row);
                    if c_idx >= children.len() {
                        break;
                    }
                    let chunk_start = if c_idx == 0 { 0 } else { ends[c_idx - 1] };
                    let chunk_end = ends[c_idx];
                    let mut group_end = pos + 1;
                    while group_end < idxs.len() && idxs[group_end] < chunk_end {
                        group_end += 1;
                    }
                    let local: Vec<u64> = idxs[pos..group_end]
                        .iter()
                        .map(|&r| r - chunk_start)
                        .collect();
                    let shifted = RowSet::from_indices(local);
                    let sub_sat: SatisfactionVec = satisfaction
                        .iter()
                        .map(|s| s.slice_to_window(chunk_start, chunk_end, &shifted))
                        .collect();
                    let global_range = row_range.start.saturating_add(chunk_start)
                        ..row_range.start.saturating_add(chunk_end).min(row_range.end);
                    sub_leases.push((global_range, Arc::clone(&children[c_idx]), shifted, sub_sat));
                    pos = group_end;
                }
                for (sub_range, sub_plan, sub_rows, sub_sat) in sub_leases.into_iter().rev() {
                    self.push_sliced_leases_with_deletes(
                        sub_range,
                        &sub_plan,
                        sub_rows,
                        &sub_sat,
                        retained_evidence,
                        has_opaque_deletes,
                    )?;
                }
                return Ok(());
            }

            let reverse_rows = self.output.is_reverse_rows();
            let total_concat_rows = plan.row_count();
            let mut offset = 0_u64;
            let mut sub_leases: Vec<(Range<u64>, Arc<Plan>, RowSet, SatisfactionVec)> =
                Vec::with_capacity(children.len());
            for child in children {
                let child_len = child.row_count();
                let end = offset.saturating_add(child_len);
                let global_range = if reverse_rows {
                    row_range
                        .start
                        .saturating_add(total_concat_rows.saturating_sub(end))
                        ..row_range
                            .start
                            .saturating_add(total_concat_rows.saturating_sub(offset))
                            .min(row_range.end)
                } else {
                    row_range.start.saturating_add(offset)
                        ..row_range.start.saturating_add(end).min(row_range.end)
                };
                let local_rows = live_rows.intersect(&RowSet::from_range(offset..end));
                if local_rows.is_empty() {
                    if global_range.start < global_range.end {
                        self.output.mark_pruned(global_range);
                    }
                } else {
                    let shifted = local_rows.shifted_back(offset);
                    let sub_sat: SatisfactionVec = satisfaction
                        .iter()
                        .map(|s| s.slice_to_window(offset, end, &shifted))
                        .collect();
                    sub_leases.push((global_range, Arc::clone(child), shifted, sub_sat));
                }
                offset = end;
            }
            if reverse_rows {
                for (sub_range, sub_plan, sub_rows, sub_sat) in sub_leases {
                    self.push_sliced_leases_with_deletes(
                        sub_range,
                        &sub_plan,
                        sub_rows,
                        &sub_sat,
                        retained_evidence,
                        has_opaque_deletes,
                    )?;
                }
            } else {
                for (sub_range, sub_plan, sub_rows, sub_sat) in sub_leases.into_iter().rev() {
                    self.push_sliced_leases_with_deletes(
                        sub_range,
                        &sub_plan,
                        sub_rows,
                        &sub_sat,
                        retained_evidence,
                        has_opaque_deletes,
                    )?;
                }
            }
            return Ok(());
        }
        self.frontier.push_lease_with_satisfaction(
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
