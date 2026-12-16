//! Group only zones with exact keys and complete measure states.

use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;

use super::Answers;
use crate::compile::ScanProgram;
use crate::plan::RowSet;
use crate::scan::AccumulatorSet;
use crate::scan::group_by::build_zone_group_batch;
use crate::scan::planner::metadata_aggregates::{GroupRequest, ZoneAggregateCoverage};

pub(in crate::scan) struct GroupFacts {
    pub(in crate::scan) coverage: ZoneAggregateCoverage,
    pub(in crate::scan) fields: Vec<(Vec<usize>, Answers)>,
    pub(in crate::scan) counts: Vec<usize>,
}

impl GroupFacts {
    pub(super) fn evaluate(
        self,
        program: &ScanProgram,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<(ArrayRef, RowSet)>> {
        let Some(group) = GroupRequest::new(program) else {
            return Ok(None);
        };
        let mut columns = vec![Vec::new(); group.requests.len()];
        for (slots, answers) in self.fields {
            let Some(values) = answers.resolve(
                slots.len(),
                self.coverage.eligible_zones().selected_count(),
                ctx,
            )?
            else {
                return Ok(None);
            };
            for (slot, column) in slots.into_iter().zip(values) {
                columns[slot] = column;
            }
        }
        for slot in self.counts {
            columns[slot] = self.coverage.counts(&group.requests[slot]);
        }
        Self::try_group_zones(&self.coverage, &group, &columns)
    }

    /// Root and field-level grouping consume the same column order. Only
    /// forward states for zones with a proven constant key.
    fn try_group_zones(
        coverage: &ZoneAggregateCoverage,
        group: &GroupRequest<'_>,
        columns: &[Vec<Option<Scalar>>],
    ) -> VortexResult<Option<(ArrayRef, RowSet)>> {
        let [min, max, count, measures @ ..] = columns else {
            return Ok(None);
        };
        let mut consumed_zones = coverage.complete(measures);
        let mut groups = Vec::new();
        for (z, (ordinal, complete)) in coverage
            .eligible_zones()
            .ordinals()
            .zip(&mut consumed_zones)
            .enumerate()
        {
            if !*complete {
                continue;
            }
            let Some(span) = coverage.bounds().zone_row_range(ordinal) else {
                return Ok(None);
            };
            let Some(key) = group.constant_key(
                span.end - span.start,
                min[z].as_ref(),
                max[z].as_ref(),
                count[z].as_ref(),
            ) else {
                *complete = false;
                continue;
            };
            groups.push((z, key));
        }
        if groups.is_empty() {
            return Ok(None);
        }
        let residual_rows = coverage.residual_rows(&consumed_zones);
        let aggs = group.aggregates();
        let mut rows = Vec::with_capacity(groups.len());
        for (z, key) in groups {
            let mut state = AccumulatorSet::try_new(aggs)?;
            for (slot, column) in measures.iter().enumerate() {
                let Some(partial) = &column[z] else {
                    return Ok(None);
                };
                state.merge_planned_partial(slot, partial)?;
            }
            let Some(partials) = state
                .export_partials()?
                .into_iter()
                .collect::<Option<Vec<_>>>()
            else {
                return Ok(None);
            };
            rows.push((key, partials));
        }
        let batch = build_zone_group_batch(group.key, aggs, &rows)?;
        Ok(Some((batch, residual_rows)))
    }
}
