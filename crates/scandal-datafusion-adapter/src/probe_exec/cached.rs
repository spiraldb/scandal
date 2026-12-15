//! Sorted probes over a table planned through the format API, in parts in its row domain, from
//! metadata registration cached or the probe opened.

use std::ops::Range;
use std::sync::Arc;

use datafusion::common::Result as DFResult;
use futures::{StreamExt, TryStreamExt, stream};
use scandal::format::{OrderedScanRequirement, ScanHints, ScanRequirements};
use scandal::io::IoScheduler;
use scandal::kernel::{ProbeKey, SortDirection, ZoneKeySpan};
use scandal::operator::probe::{MatchMode, SortedProbe, SortedProbeOrderMode, ZoneKeySpans};
use scandal::operator::scan::ScanRequest;
use scandal::plan::{ColMask, IoCx, Plan};
use vortex_array::ExecutionCtx;

use super::{ProbeBuild, slice_and_rebase_spans};
use crate::provider::{TableIo, vortex_to_df_err};

impl ProbeBuild {
    /// Probes over the table `table`, planned by its formats as an ordered scan over the key's
    /// finest zones, in parts in the table's row domain. Each part (a file of a directory, a
    /// data file of an Iceberg table) is sorted on its own, so each is split into at most
    /// `splits` runs at its plan's top-level boundaries, never merged with another. For a
    /// semi-join the runs are balanced by the rows of zones that may hold one of `keys`, so
    /// sparse keys spread across workers instead of landing in one run.
    pub(super) async fn plan_table_probes<K: ProbeKey + 'static>(
        &self,
        table: &Arc<Plan>,
        proj_cols: &ColMask,
        keys: &[K],
        target_morsel_rows: Option<u64>,
        splits: usize,
        host: &TableIo,
    ) -> DFResult<Vec<SortedProbe<K>>> {
        let key = self.probe_key_col;
        // The probe reads the key and projected columns itself, so the plan carries just those
        // and prunes nothing: a file opened lazily then reads only their page locations.
        let read_cols = match proj_cols.indices() {
            Some(cols) => ColMask::from_indices(cols.iter().copied().chain([key]).collect()),
            None => ColMask::all(),
        };
        let row_address = table.row_domain().exact_rows().is_some();
        let expansion = ScanRequest::project_columns(table.dtype(), None, read_cols)
            .map_err(vortex_to_df_err)?
            .with_hints(ScanHints {
                target_morsel_rows,
                ..ScanHints::default()
            })
            .with_requirements(ScanRequirements {
                ordered: Some(OrderedScanRequirement {
                    column: key,
                    descending: self.sort_order.direction == SortDirection::Descending,
                    verify_within_zones: false,
                    fine_zones: true,
                }),
                // Deferred chunks must inherit a resolved slice of the file mask.
                preload_deletes: true,
                // Only inherit spans when both expansions preserve physical positions.
                row_address,
                // The probe skips by the key's finest zones.
                finest_zones: vec![key],
                ..ScanRequirements::default()
            })
            .for_expansion(self.probe_source.vortex_session());
        let scope = host.scope();
        let pump = &host.pump;
        let mut session = scope.session();
        let mut io = IoCx::new(&scope, &mut session);
        let concurrency = self.probe_source.config().lazy_footer_concurrency.max(1);
        // File-local probes do not need table offsets. Rebase table
        // summaries only when the snapshot establishes those offsets.
        let mut ctx = ExecutionCtx::new(self.probe_source.vortex_session().clone());
        let (files, table_spans) = if row_address {
            let parts = pump
                .drive_open(table.expand_parts(&expansion, &mut io, concurrency))
                .await
                .map_err(vortex_to_df_err)?;
            let files = parts
                .into_iter()
                .map(|part| (part.plan, Some(part.parent_row_range)))
                .collect::<Vec<_>>();
            (
                files,
                ZoneKeySpan::<K>::for_plan(table, key, self.sort_order, &mut ctx),
            )
        } else {
            let plans = pump
                .drive_open(table.expand_file_plans(&expansion, &mut io, concurrency))
                .await
                .map_err(vortex_to_df_err)?;
            (plans.into_iter().map(|plan| (plan, None)).collect(), None)
        };
        let splits = splits.div_ceil(files.len().max(1)).max(1);
        // Bound the whole wave, including deletes. Drain in table order so physical
        // row spans stay paired with their file even if a later file opens first.
        let per_file = (concurrency / files.len().max(1)).max(1);
        let prepared = stream::iter(files)
            .map(|(file, rows)| {
                let scope = &scope;
                let expansion = &expansion;
                async move {
                    let mut session = scope.session();
                    let mut io = IoCx::new(scope, &mut session);
                    let plan = file.expand_files(expansion, &mut io, per_file).await?;
                    let resolved = plan.preload_deletes(&mut io).await?;
                    Ok((file, rows, plan, resolved))
                }
            })
            .buffered(concurrency);
        futures::pin_mut!(prepared);
        let mut probes = Vec::new();
        while let Some((file, rows, plan, resolved)) = pump
            .drive_open(prepared.try_next())
            .await
            .map_err(vortex_to_df_err)?
        {
            // Compaction can rebase the file's coordinates. Prefer final
            // plan spans and inherit only from a matching physical domain.
            let count = plan.row_domain().exact_rows();
            let spans = ZoneKeySpan::<K>::for_plan(&plan, key, self.sort_order, &mut ctx)
                .or_else(|| {
                    if expansion.requires_positions()
                        && !Arc::ptr_eq(&plan, &file)
                        && count.is_some()
                        && file.row_domain().exact_rows() == count
                    {
                        ZoneKeySpan::<K>::for_plan(&file, key, self.sort_order, &mut ctx)
                    } else {
                        None
                    }
                })
                .or_else(|| {
                    table_spans
                        .as_ref()
                        .zip(rows)
                        .filter(|(_, rows)| count == Some(rows.end - rows.start))
                        .map(|(spans, rows)| slice_and_rebase_spans(spans, rows))
                });
            probes.extend(self.split_probes(
                &resolved,
                spans,
                proj_cols,
                keys,
                splits,
                host.scheduler(),
            )?);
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
    ) -> DFResult<Vec<SortedProbe<K>>> {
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
        Ok(plan
            .split_runs(splits, candidates.as_deref())
            .map_err(vortex_to_df_err)?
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
            .collect())
    }
}
