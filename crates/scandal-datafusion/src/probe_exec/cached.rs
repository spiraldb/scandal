//! Sorted probes over files planned through the format API, from metadata registration cached
//! or the probe opened.

use std::ops::Range;
use std::sync::Arc;

use datafusion::common::Result as DFResult;
use scandal::compile::{Blueprint, EvidenceEvaluator};
use scandal::format::{OrderedScanHint, ScanHints, ScanRequest};
use scandal::io::IoScheduler;
use scandal::kernel::{ProbeKey, SortDirection, ZoneKeySpan};
use scandal::plan::LazyNode;
use scandal::plan::{ColMask, IoCx};
use scandal::probe::sorted::{MatchMode, SortedProbe, SortedProbeOrderMode};
use scandal_tokio::SharedIoPump;
use vortex_array::ExecutionCtx;

use super::{ScandalSortedProbeExec, slice_and_rebase_spans};
use crate::provider::{drive_with_pump, vortex_to_df_err};

impl ScandalSortedProbeExec {
    /// Probes over one file, opened with finest zones or cached that way, planned by its format
    /// as an ordered scan over the key's finest zones and split into at most `splits` runs at its top-level boundaries. For a semi-join
    /// the runs are balanced by the rows of zones that may hold one of `keys`, so sparse keys
    /// spread across workers instead of landing in one run.
    #[expect(clippy::too_many_arguments)]
    pub(super) async fn plan_cached_probes<K: ProbeKey + 'static>(
        &self,
        file: &dyn LazyNode,
        proj_cols: &ColMask,
        keys: &[K],
        target_morsel_rows: Option<u64>,
        splits: usize,
        scheduler: &Arc<IoScheduler>,
        pump: &Arc<SharedIoPump>,
    ) -> DFResult<Vec<SortedProbe<K>>> {
        let key = self.probe_key_col;
        // The probe reads the key and projected columns itself, so the plan carries just those
        // and prunes nothing: a file opened lazily then reads only their page locations.
        let read_cols = match proj_cols.indices() {
            Some(cols) => ColMask::from_indices(cols.iter().copied().chain([key]).collect()),
            None => ColMask::all(),
        };
        let blueprint =
            Blueprint::compile(file.dtype(), None, read_cols).map_err(vortex_to_df_err)?;
        let request = ScanRequest::new(Arc::new(blueprint)).with_hints(ScanHints {
            target_morsel_rows,
            ordered: Some(OrderedScanHint {
                column: key,
                descending: self.sort_order.direction == SortDirection::Descending,
                verify_within_zones: false,
                fine_zones: true,
            }),
            // The probe skips by the key's finest zones.
            finest_zones: vec![key],
            ..ScanHints::default()
        });
        let scope = scheduler.scope();
        let mut session = scheduler.session(&scope);
        let mut io = IoCx::new(scheduler, &mut session, Some(&scope));
        let planned = drive_with_pump(file.expand(&request, &mut io), pump)
            .await
            .map_err(vortex_to_df_err)?;
        let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
        // The expanded plan answers the key's zones when expanding read them; otherwise the file
        // does, over the whole file the unfiltered probe plans.
        let spans = ZoneKeySpan::<K>::for_plan(&planned, key, self.sort_order, &mut ctx)
            .or_else(|| ZoneKeySpan::<K>::for_node(file, key, self.sort_order, &mut ctx));
        // The plan answers the key's zones; expanding it again reads nothing.
        let plan = drive_with_pump(planned.expand_files(&request, &mut io, 1), pump)
            .await
            .map_err(vortex_to_df_err)?;
        // An anti-join emits every row, so only a semi-join weighs zones by its keys.
        let candidates: Option<Vec<Range<u64>>> = spans
            .as_ref()
            .filter(|_| self.match_mode == MatchMode::Include)
            .map(|spans| {
                spans
                    .iter()
                    .filter(|(_, span)| span.may_hold_any(keys, self.sort_order))
                    .map(|(rows, _)| rows.clone())
                    .collect()
            });
        let weight = |rows: Range<u64>| match &candidates {
            Some(candidates) => candidate_rows(candidates, rows),
            None => rows.end - rows.start,
        };
        Ok(plan
            .split_runs(splits, weight)
            .into_iter()
            .map(|(run, rows)| {
                let run_spans = spans.as_ref().map(|s| slice_and_rebase_spans(s, rows));
                SortedProbe::<K>::open_runs(
                    vec![(run, run_spans)],
                    key,
                    proj_cols.clone(),
                    self.sort_order,
                    SortedProbeOrderMode::Unordered,
                    Arc::clone(scheduler),
                )
                .with_match_mode(self.match_mode)
            })
            .collect())
    }
}

/// The rows of `candidates` (sorted, disjoint) inside `rows`.
fn candidate_rows(candidates: &[Range<u64>], rows: Range<u64>) -> u64 {
    let first = candidates.partition_point(|c| c.end <= rows.start);
    candidates[first..]
        .iter()
        .take_while(|c| c.start < rows.end)
        .map(|c| c.end.min(rows.end) - c.start.max(rows.start))
        .sum()
}
