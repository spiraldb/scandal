//! Sorted probes over a table planned through the format API, in parts in its row domain, from
//! metadata registration cached or the probe opened.

use std::ops::Range;
use std::sync::Arc;

use datafusion::common::Result as DFResult;
use scandal::compile::{Blueprint, EvidenceEvaluator};
use scandal::format::{OrderedScanHint, ScanNeeds, ScanRequest, ScanTuning};
use scandal::io::IoScheduler;
use scandal::kernel::{ProbeKey, SortDirection, ZoneKeySpan};
use scandal::plan::{ColMask, IoCx, Plan};
use scandal::probe::sorted::{MatchMode, SortedProbe, SortedProbeOrderMode, ZoneKeySpans};
use scandal_tokio::SharedIoPump;
use vortex_array::ExecutionCtx;

use super::{ScandalSortedProbeExec, slice_and_rebase_spans};
use crate::provider::{drive_with_pump, vortex_to_df_err};

impl ScandalSortedProbeExec {
    /// Probes over the table `table`, planned by its formats as an ordered scan over the key's
    /// finest zones, in parts in the table's row domain. Each part (a file of a directory, a
    /// data file of an Iceberg table) is sorted on its own, so each is split into at most
    /// `splits` runs at its plan's top-level boundaries, never merged with another. For a
    /// semi-join the runs are balanced by the rows of zones that may hold one of `keys`, so
    /// sparse keys spread across workers instead of landing in one run.
    #[expect(clippy::too_many_arguments)]
    pub(super) async fn plan_table_probes<K: ProbeKey + 'static>(
        &self,
        table: &Arc<Plan>,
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
            Blueprint::compile(table.dtype(), None, read_cols).map_err(vortex_to_df_err)?;
        let request = ScanRequest::new(Arc::new(blueprint))
            .with_tuning(ScanTuning {
                target_morsel_rows,
                ..ScanTuning::default()
            })
            .with_needs(ScanNeeds {
                ordered: Some(OrderedScanHint {
                    column: key,
                    descending: self.sort_order.direction == SortDirection::Descending,
                    verify_within_zones: false,
                    fine_zones: true,
                }),
                // The probe skips by the key's finest zones.
                finest_zones: vec![key],
                ..ScanNeeds::default()
            });
        let scope = scheduler.scope();
        let mut session = scheduler.session(&scope);
        let mut io = IoCx::new(scheduler, &mut session, Some(&scope));
        // One file at a time: each reads only its key's page indexes.
        let parts = drive_with_pump(table.expand_parts(&request, &mut io, 1), pump)
            .await
            .map_err(vortex_to_df_err)?;
        let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
        // The table's own zones, in its row domain, for a part whose plan does not answer its
        // key's zones: what its nodes hold, now that the scan opened them.
        let table_spans = ZoneKeySpan::<K>::for_plan(table, key, self.sort_order, &mut ctx);
        let splits = splits.div_ceil(parts.len().max(1)).max(1);
        let mut probes = Vec::new();
        for part in parts {
            // The part's plan answers the key's zones when expanding read them.
            let spans = ZoneKeySpan::<K>::for_plan(&part.plan, key, self.sort_order, &mut ctx)
                .or_else(|| {
                    table_spans
                        .as_ref()
                        .map(|spans| slice_and_rebase_spans(spans, part.rows.clone()))
                });
            // The plan answers the key's zones; expanding it again reads nothing.
            let plan = drive_with_pump(part.plan.expand_files(&request, &mut io, 1), pump)
                .await
                .map_err(vortex_to_df_err)?;
            // A probe masks its chunks with the deletes they preload, so read lazy ones (an
            // Iceberg deletion vector) now.
            let plan = drive_with_pump(plan.preload_deletes(&mut io), pump)
                .await
                .map_err(vortex_to_df_err)?;
            probes.extend(self.split_probes(&plan, spans, proj_cols, keys, splits, scheduler));
        }
        Ok(probes)
    }

    /// Probes over the sorted `plan`, whose key zones are `spans`, split into at most `splits`
    /// runs.
    fn split_probes<K: ProbeKey + 'static>(
        &self,
        plan: &Arc<Plan>,
        spans: Option<ZoneKeySpans<K>>,
        proj_cols: &ColMask,
        keys: &[K],
        splits: usize,
        scheduler: &Arc<IoScheduler>,
    ) -> Vec<SortedProbe<K>> {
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
        plan.split_runs(splits, weight)
            .into_iter()
            .map(|(run, rows)| {
                let run_spans = spans.as_ref().map(|s| slice_and_rebase_spans(s, rows));
                SortedProbe::<K>::open_runs(
                    vec![(run, run_spans)],
                    self.probe_key_col,
                    proj_cols.clone(),
                    self.sort_order,
                    SortedProbeOrderMode::Unordered,
                    Arc::clone(scheduler),
                )
                .with_match_mode(self.match_mode)
            })
            .collect()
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
