//! Wave-based manifest-ordered Top-K late-materialization optimizer rule & execution plan
//! ([`WaveTopKRule`] / [`ScandalWaveTopKExec`]).
//!
//! For `ORDER BY <sort_col> DESC|ASC LIMIT K` (`K <= 1024`) over a [`ScandalExec`] carrying
//! per-file manifest `[min, max]` bounds ([`FileManifestBounds`](crate::exact_index::FileManifestBounds)):
//! 1. Orders files by manifest `max(sort_col) DESC` (or `min ASC`) with **zero file-footer I/O**.
//! 2. Probes files in expanding waves (`1, 1, 2, 4, ...`), loading **only** the wave's exact row
//!    index runs and file footers in parallel, scanning **only** `sort_col` + `(file_id, row_idx)`
//!    with intra-file `TopKZoneOrder` + live `DynamicFilterPhysicalExpr` chunk pruning.
//! 3. Stops immediately once `K` winners beat every remaining file's manifest bound (typically
//!    after just **1 file**!).
//! 4. Late-materializes all projected payload columns strictly for the `<= K` winning row IDs.

use std::any::Any;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Int32Type, Int64Type, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt32Type, UInt64Type,
};
use arrow_array::{Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, SortOptions, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result as DFResult, ScalarValue};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, DynamicFilterPhysicalExpr, Literal};
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType,
};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::TryStreamExt;
use scandal::plan::FieldId;
use scandal::scan::OrderMode;

use crate::exact_index::intersect_range_slices;
use crate::exec::ScandalExec;
use crate::provider::{CachedFileMetadata, ScandalFormat, ScandalObjectEntry, ScandalStorage};

/// Maximum `LIMIT K` rewritten onto [`ScandalWaveTopKExec`].
pub const WAVE_TOPK_MAX_FETCH: usize = 1_024;

/// Rewrites single-key integer/timestamp `Sort[PreservingMerge]Exec(fetch = Some(K))` over a
/// manifest-bounded [`ScandalExec`] onto [`ScandalWaveTopKExec`].
#[derive(Debug, Default, Clone)]
pub struct WaveTopKRule;

impl WaveTopKRule {
    /// Creates a new [`WaveTopKRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for WaveTopKRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let res = plan.transform_up(|node| {
            if let Some(rewritten) = try_rewrite_wave_topk(&node)? {
                return Ok(Transformed::yes(rewritten));
            }
            Ok(Transformed::no(node))
        })?;
        Ok(res.data)
    }

    fn name(&self) -> &'static str {
        "scandal_wave_topk"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn downcast_arc<T: ExecutionPlan + 'static>(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<T>> {
    if (plan.as_ref() as &dyn Any).is::<T>() {
        let any_arc: Arc<dyn Any + Send + Sync> = Arc::clone(plan) as Arc<dyn Any + Send + Sync>;
        Arc::downcast::<T>(any_arc).ok()
    } else {
        None
    }
}

fn is_supported_i64_sort_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int64
            | DataType::Int32
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Timestamp(_, _)
    )
}

fn try_rewrite_wave_topk(node: &Arc<dyn ExecutionPlan>) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    // Match either:
    //   SortPreservingMergeExec(fetch=Some(k)) -> SortExec(fetch=Some(k)|None) -> [CoalescePartitionsExec] -> [ProjectionExec] -> ScandalExec
    // or:
    //   SortExec(fetch=Some(k)) -> [CoalescePartitionsExec] -> [ProjectionExec] -> ScandalExec
    let (sort_exprs, fetch, sort_input): (LexOrdering, usize, Arc<dyn ExecutionPlan>) =
        if let Some(spm) = downcast_arc::<SortPreservingMergeExec>(node) {
            let Some(k) = spm.fetch() else {
                return Ok(None);
            };
            let Some(inner_sort) = downcast_arc::<SortExec>(spm.input()) else {
                return Ok(None);
            };
            if spm.expr().len() != 1 || inner_sort.expr().len() != 1 {
                return Ok(None);
            }
            (spm.expr().clone(), k, Arc::clone(inner_sort.input()))
        } else if let Some(sort) = downcast_arc::<SortExec>(node) {
            let Some(k) = sort.fetch() else {
                return Ok(None);
            };
            if sort.expr().len() != 1 {
                return Ok(None);
            }
            (sort.expr().clone(), k, Arc::clone(sort.input()))
        } else {
            return Ok(None);
        };

    if fetch == 0 || fetch > WAVE_TOPK_MAX_FETCH {
        return Ok(None);
    }

    let sort_expr = &sort_exprs[0];
    let Some(sort_col_expr) = (sort_expr.expr.as_ref() as &dyn Any).downcast_ref::<Column>() else {
        return Ok(None);
    };

    // Unwrap optional CoalescePartitionsExec and optional simple ProjectionExec.
    let mut cur = sort_input;
    if let Some(cp) = downcast_arc::<CoalescePartitionsExec>(&cur) {
        cur = Arc::clone(cp.input());
    }

    let (outer_proj, sort_slot_in_scandal, scandal_arc): (
        Option<Arc<ProjectionExec>>,
        usize,
        Arc<ScandalExec>,
    ) = if let Some(proj) = downcast_arc::<ProjectionExec>(&cur) {
        // Require simple column pass-through for the sort key.
        let pe = proj.expr().get(sort_col_expr.index());
        let Some(pe) = pe else {
            return Ok(None);
        };
        let Some(src_col) = (pe.expr.as_ref() as &dyn Any).downcast_ref::<Column>() else {
            return Ok(None);
        };
        let src_idx = src_col.index();
        let mut inner = Arc::clone(proj.input());
        if let Some(cp) = downcast_arc::<CoalescePartitionsExec>(&inner) {
            inner = Arc::clone(cp.input());
        }
        let Some(sc) = downcast_arc::<ScandalExec>(&inner) else {
            return Ok(None);
        };
        (Some(proj), src_idx, sc)
    } else {
        let Some(sc) = downcast_arc::<ScandalExec>(&cur) else {
            return Ok(None);
        };
        (None, sort_col_expr.index(), sc)
    };

    if scandal_arc.has_row_address()
        || scandal_arc.order_mode() != OrderMode::Unordered
        || scandal_arc.is_lazy_files()
        || scandal_arc.has_deletes()
        || scandal_arc.has_inexact_pushed_filter()
        || scandal_arc.nested_field_masks().is_some()
        || scandal_arc.projected_expr().is_some()
        || scandal_arc.limit().is_some()
        || !scandal_arc.dynamic_filters().is_empty()
        || scandal_arc.storage().num_files() == 0
        || !matches!(scandal_arc.format(), ScandalFormat::Vortex)
    {
        return Ok(None);
    }

    let Some(manifest_bounds) = scandal_arc.file_manifest_bounds() else {
        return Ok(None);
    };
    let n_files = scandal_arc.storage().num_files();
    if manifest_bounds.per_file_i64.len() != n_files {
        return Ok(None);
    }

    let Some(&sort_table_idx) = scandal_arc.projection().get(sort_slot_in_scandal) else {
        return Ok(None);
    };
    let sort_field = scandal_arc.table_schema().field(sort_table_idx);
    if !is_supported_i64_sort_type(sort_field.data_type()) {
        return Ok(None);
    }
    let sort_table_col = FieldId(sort_table_idx);

    // Require every file to carry exact manifest [min, max] bounds for `sort_table_col`.
    let mut file_bounds = Vec::with_capacity(n_files);
    for f in 0..n_files {
        let Some(&mm) = manifest_bounds.per_file_i64[f].get(&sort_table_col) else {
            return Ok(None);
        };
        file_bounds.push((f, mm.0, mm.1));
    }

    let wave_exec: Arc<dyn ExecutionPlan> = Arc::new(ScandalWaveTopKExec::new(
        Arc::clone(&scandal_arc),
        sort_table_col,
        sort_slot_in_scandal,
        sort_field.data_type().clone(),
        sort_expr.options,
        fetch,
        file_bounds,
    ));

    if let Some(proj) = outer_proj {
        let rebuilt = Arc::new(ProjectionExec::try_new(proj.expr().to_vec(), wave_exec)?);
        Ok(Some(rebuilt))
    } else {
        Ok(Some(wave_exec))
    }
}

/// Wave-based Top-K execution plan over [`ScandalExec`].
#[derive(Debug)]
pub struct ScandalWaveTopKExec {
    source: Arc<ScandalExec>,
    sort_table_col: FieldId,
    sort_slot_in_scandal: usize,
    sort_data_type: DataType,
    sort_options: SortOptions,
    fetch: usize,
    /// `(file_idx, min_i64, max_i64)` for every file in `source.storage()`.
    file_bounds: Vec<(usize, i64, i64)>,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ScandalWaveTopKExec {
    /// Constructs a new [`ScandalWaveTopKExec`].
    #[must_use]
    pub fn new(
        source: Arc<ScandalExec>,
        sort_table_col: FieldId,
        sort_slot_in_scandal: usize,
        sort_data_type: DataType,
        sort_options: SortOptions,
        fetch: usize,
        file_bounds: Vec<(usize, i64, i64)>,
    ) -> Self {
        let out_schema = source.schema();
        let sort_col_name = out_schema.field(sort_slot_in_scandal).name().clone();
        let ordering = LexOrdering::new(vec![PhysicalSortExpr {
            expr: Arc::new(Column::new(&sort_col_name, sort_slot_in_scandal)),
            options: sort_options,
        }]);
        let eq_props = match ordering {
            Some(ord) => EquivalenceProperties::new_with_orderings(Arc::clone(&out_schema), [ord]),
            None => EquivalenceProperties::new(Arc::clone(&out_schema)),
        };
        let cache = Arc::new(PlanProperties::new(
            eq_props,
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            source,
            sort_table_col,
            sort_slot_in_scandal,
            sort_data_type,
            sort_options,
            fetch,
            file_bounds,
            cache,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    async fn run_wave_topk(&self, task_ctx: Arc<TaskContext>) -> DFResult<RecordBatch> {
        let out_schema = self.source.schema();
        let descending = self.sort_options.descending;
        let k = self.fetch;

        // 1. Order files best-first from manifest bounds (0 footer I/O).
        let mut ordered = self.file_bounds.clone();
        if descending {
            ordered.sort_unstable_by(|a, b| b.2.cmp(&a.2).then_with(|| b.1.cmp(&a.1)));
        } else {
            ordered.sort_unstable_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2)));
        }

        // Zone columns needed for Phase 1 probe (sort key + any residual filter cols).
        let mut probe_zone_cols = vec![self.sort_table_col];
        for pred in self.source.pushed_predicates() {
            for &c in pred.referenced_cols() {
                if !probe_zone_cols.contains(&c) {
                    probe_zone_cols.push(c);
                }
            }
        }

        // Top-K heaps:
        // - descending: min-heap of `(Reverse(val), file_idx, row_idx)` so peek() is worst winner.
        // - ascending:  max-heap of `(val, file_idx, row_idx)` so peek() is worst winner.
        let mut desc_heap: BinaryHeap<(Reverse<i64>, usize, u64)> = BinaryHeap::with_capacity(k + 1);
        let mut asc_heap: BinaryHeap<(i64, usize, u64)> = BinaryHeap::with_capacity(k + 1);
        let mut cached_by_file: BTreeMap<usize, CachedFileMetadata> = BTreeMap::new();

        // Live DynamicFilterPhysicalExpr on projected slot 0 (sort_col) so intra-file chunks
        // tighten immediately after the first chunk!
        let sort_col_name = self
            .source
            .table_schema()
            .field(self.sort_table_col.0)
            .name()
            .clone();
        let dyn_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(&sort_col_name, 0));
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&dyn_col)],
            Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        let mut last_threshold: Option<i64> = None;

        // Wave sizes: 1, 1, 2, 4, 8, ...
        let mut cursor = 0usize;
        let mut wave_size = 1usize;
        while cursor < ordered.len() {
            let current_thresh = if descending {
                (desc_heap.len() >= k).then(|| desc_heap.peek().map(|e| (e.0).0)).flatten()
            } else {
                (asc_heap.len() >= k).then(|| asc_heap.peek().map(|e| e.0)).flatten()
            };

            // Pick files in this wave whose manifest bounds can still beat current_thresh.
            let mut wave_files = Vec::new();
            while cursor < ordered.len() && wave_files.len() < wave_size {
                let (f_idx, f_min, f_max) = ordered[cursor];
                cursor += 1;
                if let Some(th) = current_thresh {
                    if descending && f_max < th {
                        cursor = ordered.len();
                        break;
                    }
                    if !descending && f_min > th {
                        cursor = ordered.len();
                        break;
                    }
                }
                wave_files.push(f_idx);
            }
            if wave_files.is_empty() {
                break;
            }
            wave_size = if wave_size == 1 && cursor == 1 {
                1
            } else {
                (wave_size * 2).min(16)
            };

            // Load wave runs (exact index) AND wave footers concurrently!
            let exact_idx = self.source.exact_row_index();
            let footer_loader = self.source.lazy_footer_loader();
            let existing_cached = self.source.cached_metadata();

            let runs_fut = async {
                if let Some(idx) = exact_idx {
                    Ok(Some(idx.eval_runs(&wave_files).await?))
                } else {
                    Ok::<_, DataFusionError>(None)
                }
            };
            let footers_fut = async {
                if let Some(loader) = footer_loader {
                    Ok(Some(loader.load_files(&wave_files, &probe_zone_cols).await?))
                } else if let Some(all_c) = existing_cached {
                    let sub: Vec<CachedFileMetadata> =
                        wave_files.iter().map(|&f| all_c[f].clone()).collect();
                    Ok(Some(sub))
                } else {
                    Ok::<_, DataFusionError>(None)
                }
            };
            let (wave_runs_opt, wave_footers_opt) = futures::future::try_join(runs_fut, footers_fut).await?;

            // Filter wave files to those with non-empty surviving runs.
            let mut active_files: Vec<usize> = Vec::with_capacity(wave_files.len());
            let mut active_ranges: Vec<Option<Vec<Range<u64>>>> = Vec::with_capacity(wave_files.len());
            let mut active_footers: Vec<CachedFileMetadata> = Vec::with_capacity(wave_files.len());

            for (pos, &f_idx) in wave_files.iter().enumerate() {
                let mut merged_ranges: Option<Vec<Range<u64>>> = self
                    .source
                    .file_row_ranges()
                    .and_then(|arr| arr.get(f_idx).cloned())
                    .flatten();
                if let Some(ref wr) = wave_runs_opt {
                    let idx_runs = &wr[pos];
                    if idx_runs.is_empty() {
                        continue;
                    }
                    merged_ranges = match merged_ranges {
                        None => Some(idx_runs.clone()),
                        Some(prev) => {
                            let inter = intersect_range_slices(&prev, idx_runs);
                            if inter.is_empty() {
                                continue;
                            }
                            Some(inter)
                        }
                    };
                }
                if let Some(ref wf) = wave_footers_opt {
                    cached_by_file.insert(f_idx, wf[pos].clone());
                    active_footers.push(wf[pos].clone());
                }
                active_files.push(f_idx);
                active_ranges.push(merged_ranges);
            }

            if active_files.is_empty() {
                continue;
            }

            // Build narrow Phase-1 probe ScandalExec over ONLY `active_files`, projecting ONLY
            // `[sort_table_col]` + `(file_id, row_idx)` with `TopKZoneOrder` + live `dyn_filter`!
            let sub_storage = subset_storage(self.source.storage(), &active_files)?;
            let has_ranges = active_ranges.iter().any(Option::is_some);
            let probe_parts = self.source.output_partitions().clamp(1, 16);
            let mut probe_exec = ScandalExec::try_new(
                self.source.format(),
                sub_storage,
                Arc::clone(self.source.table_schema()),
                vec![self.sort_table_col.0],
                self.source.pushed_predicates().to_vec(),
                None,
                probe_parts,
                self.source.total_rows(),
                self.source.total_bytes(),
                self.source.config().clone(),
                self.source.vortex_session().clone(),
            )?
            .clone_with_projection_and_row_address(vec![self.sort_table_col.0], true)?
            .with_zone_sort_order(self.sort_table_col, self.sort_options)
            .with_file_row_ranges(has_ranges.then(|| Arc::from(active_ranges)))
            .with_cached_metadata((!active_footers.is_empty()).then(|| Arc::from(active_footers)));

            let dyn_expr: Arc<dyn PhysicalExpr> = Arc::clone(&dyn_filter) as Arc<dyn PhysicalExpr>;
            probe_exec = probe_exec.with_dynamic_filters_vec(vec![dyn_expr]);

            let mut streams = Vec::with_capacity(probe_parts);
            for p_idx in 0..probe_parts {
                streams.push(probe_exec.execute(p_idx, Arc::clone(&task_ctx))?);
            }
            let mut stream = futures::stream::select_all(streams);
            while let Some(batch) = stream.try_next().await? {
                if batch.num_rows() == 0 {
                    continue;
                }
                let sort_arr = batch.column(0);
                let fid_arr = batch.column(1).as_primitive::<UInt32Type>();
                let row_arr = batch.column(2).as_primitive::<UInt64Type>();
                let vals = extract_i64_values(sort_arr.as_ref())?;
                for r in 0..batch.num_rows() {
                    let Some(v) = vals[r] else {
                        continue;
                    };
                    let local_f = fid_arr.value(r) as usize;
                    let orig_f = active_files[local_f];
                    let row_idx = row_arr.value(r);
                    if descending {
                        if desc_heap.len() < k {
                            desc_heap.push((Reverse(v), orig_f, row_idx));
                        } else if let Some(&(Reverse(min_v), _, _)) = desc_heap.peek()
                            && v > min_v
                        {
                            desc_heap.pop();
                            desc_heap.push((Reverse(v), orig_f, row_idx));
                        }
                    } else if asc_heap.len() < k {
                        asc_heap.push((v, orig_f, row_idx));
                    } else if let Some(&(max_v, _, _)) = asc_heap.peek()
                        && v < max_v
                    {
                        asc_heap.pop();
                        asc_heap.push((v, orig_f, row_idx));
                    }
                }

                // Tighten live DynamicFilterPhysicalExpr immediately so remaining chunks in this
                // file are pruned in 0 I/O!
                let new_thresh = if descending {
                    (desc_heap.len() >= k).then(|| desc_heap.peek().map(|e| (e.0).0)).flatten()
                } else {
                    (asc_heap.len() >= k).then(|| asc_heap.peek().map(|e| e.0)).flatten()
                };
                if let Some(th) = new_thresh
                    && last_threshold != Some(th)
                {
                    let improved = match last_threshold {
                        None => true,
                        Some(prev) => {
                            if descending {
                                th > prev
                            } else {
                                th < prev
                            }
                        }
                    };
                    if improved {
                        last_threshold = Some(th);
                        if let Some(sv) = i64_to_scalar(th, &self.sort_data_type) {
                            let op = if descending {
                                Operator::GtEq
                            } else {
                                Operator::LtEq
                            };
                            let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                                Arc::clone(&dyn_col),
                                op,
                                Arc::new(Literal::new(sv)),
                            ));
                            let _ = dyn_filter.update(pred);
                        }
                    }
                }
            }
        }

        // 2. Collect sorted winning `(val, file_idx, row_idx)` tuples.
        let mut winners: Vec<(i64, usize, u64)> = if descending {
            desc_heap
                .into_iter()
                .map(|(Reverse(v), f, r)| (v, f, r))
                .collect()
        } else {
            asc_heap.into_iter().collect()
        };
        if winners.is_empty() {
            return Ok(RecordBatch::new_empty(out_schema));
        }
        if descending {
            winners.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)).then_with(|| a.2.cmp(&b.2)));
        } else {
            winners.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)).then_with(|| a.2.cmp(&b.2)));
        }

        // 3. Phase 2: Late-materialize ONLY the `<= K` winning rows across their owning file(s).
        let mut by_file: BTreeMap<usize, Vec<(u64, usize)>> = BTreeMap::new();
        for (rank, &(_, f_idx, row_idx)) in winners.iter().enumerate() {
            by_file.entry(f_idx).or_default().push((row_idx, rank));
        }

        let n_proj = self.source.projection().len();
        let mut hydrated_batches: Vec<RecordBatch> = Vec::with_capacity(by_file.len());
        let mut rank_for_hydrated_row: Vec<usize> = Vec::with_capacity(winners.len());

        for (f_idx, mut rows_and_ranks) in by_file {
            rows_and_ranks.sort_unstable_by_key(|&(r, _)| r);
            let mut rank_map: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
            let mut ranges: Vec<Range<u64>> = Vec::with_capacity(rows_and_ranks.len());
            for (r, rank) in rows_and_ranks {
                rank_map.entry(r).or_default().push(rank);
                if let Some(last) = ranges.last_mut()
                    && last.end == r
                {
                    last.end = r + 1;
                } else if ranges.last().is_none_or(|last| last.end <= r) {
                    ranges.push(r..r + 1);
                }
            }

            let sub_storage = subset_storage(self.source.storage(), &[f_idx])?;
            let cached_opt = cached_by_file.get(&f_idx).cloned().map(|c| Arc::from(vec![c]));
            let hydrate_exec = ScandalExec::try_new(
                self.source.format(),
                sub_storage,
                Arc::clone(self.source.table_schema()),
                self.source.projection().to_vec(),
                Vec::new(),
                None,
                1,
                winners.len() as u64,
                self.source.total_bytes(),
                self.source.config().clone(),
                self.source.vortex_session().clone(),
            )?
            .clone_with_projection_and_row_address(self.source.projection().to_vec(), true)?
            .with_file_row_ranges(Some(Arc::from(vec![Some(ranges)])))
            .with_cached_metadata(cached_opt);

            let mut stream = hydrate_exec.execute(0, Arc::clone(&task_ctx))?;
            while let Some(batch) = stream.try_next().await? {
                if batch.num_rows() == 0 {
                    continue;
                }
                let row_arr = batch.column(n_proj + 1).as_primitive::<UInt64Type>();
                let payload_cols = batch.columns()[..n_proj].to_vec();
                let payload_batch = RecordBatch::try_new(Arc::clone(&out_schema), payload_cols)?;
                for r in 0..batch.num_rows() {
                    let ridx = row_arr.value(r);
                    let rank = rank_map
                        .get_mut(&ridx)
                        .and_then(Vec::pop)
                        .unwrap_or(usize::MAX);
                    rank_for_hydrated_row.push(rank);
                }
                hydrated_batches.push(payload_batch);
            }
        }

        if hydrated_batches.is_empty() {
            return Ok(RecordBatch::new_empty(out_schema));
        }

        let concat = datafusion::common::arrow::compute::concat_batches(&out_schema, &hydrated_batches)?;
        let mut order: Vec<(usize, u32)> = rank_for_hydrated_row
            .into_iter()
            .enumerate()
            .filter_map(|(pos, rank)| (rank != usize::MAX).then_some((rank, u32::try_from(pos).ok()?)))
            .collect();
        order.sort_unstable_by_key(|&(rank, _)| rank);
        let take_indices = UInt32Array::from_iter_values(order.into_iter().map(|(_, pos)| pos));
        let cols: Vec<_> = concat
            .columns()
            .iter()
            .map(|c| datafusion::common::arrow::compute::take(c.as_ref(), &take_indices, None))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(RecordBatch::try_new(out_schema, cols)?)
    }
}

impl DisplayAs for ScandalWaveTopKExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalWaveTopKExec: sort_col={}, desc={}, fetch={}, files={}",
            self.sort_table_col.0,
            self.sort_options.descending,
            self.fetch,
            self.file_bounds.len()
        )
    }
}

impl ExecutionPlan for ScandalWaveTopKExec {
    fn name(&self) -> &'static str {
        "ScandalWaveTopKExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ScandalWaveTopKExec takes 0 children".to_owned(),
            ));
        }
        Ok(self)
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> DFResult<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "ScandalWaveTopKExec has 1 partition, got {partition}"
            )));
        }
        let out_schema = self.source.schema();
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let cloned = Self {
            source: Arc::clone(&self.source),
            sort_table_col: self.sort_table_col,
            sort_slot_in_scandal: self.sort_slot_in_scandal,
            sort_data_type: self.sort_data_type.clone(),
            sort_options: self.sort_options,
            fetch: self.fetch,
            file_bounds: self.file_bounds.clone(),
            cache: Arc::clone(&self.cache),
            metrics: self.metrics.clone(),
        };
        let fut = async move {
            let batch = cloned.run_wave_topk(context).await?;
            baseline.record_output(batch.num_rows());
            baseline.done();
            Ok::<RecordBatch, DataFusionError>(batch)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            out_schema,
            futures::stream::once(fut),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

pub(crate) fn subset_storage(storage: &ScandalStorage, indices: &[usize]) -> DFResult<ScandalStorage> {
    match storage {
        ScandalStorage::LocalFiles { files } => {
            let sub: Vec<_> = indices.iter().map(|&i| files[i].clone()).collect();
            Ok(ScandalStorage::LocalFiles {
                files: Arc::from(sub),
            })
        }
        ScandalStorage::ObjectStore { store, objects } => {
            let sub: Vec<ScandalObjectEntry> = indices.iter().map(|&i| objects[i].clone()).collect();
            Ok(ScandalStorage::ObjectStore {
                store: Arc::clone(store),
                objects: Arc::from(sub),
            })
        }
        ScandalStorage::Mixed { store, partitions } => {
            let sub: Vec<_> = indices.iter().map(|&i| partitions[i].clone()).collect();
            Ok(ScandalStorage::Mixed {
                store: Arc::clone(store),
                partitions: Arc::from(sub),
            })
        }
    }
}

fn extract_i64_values(col: &dyn Array) -> DFResult<Vec<Option<i64>>> {
    let n = col.len();
    let mut out = Vec::with_capacity(n);
    if let Some(a) = col.as_primitive_opt::<TimestampNanosecondType>() {
        for i in 0..n {
            out.push(a.is_valid(i).then(|| a.value(i)));
        }
        return Ok(out);
    }
    if let Some(a) = col.as_primitive_opt::<TimestampMicrosecondType>() {
        for i in 0..n {
            out.push(a.is_valid(i).then(|| a.value(i)));
        }
        return Ok(out);
    }
    if let Some(a) = col.as_primitive_opt::<TimestampMillisecondType>() {
        for i in 0..n {
            out.push(a.is_valid(i).then(|| a.value(i)));
        }
        return Ok(out);
    }
    if let Some(a) = col.as_primitive_opt::<TimestampSecondType>() {
        for i in 0..n {
            out.push(a.is_valid(i).then(|| a.value(i)));
        }
        return Ok(out);
    }
    if let Some(a) = col.as_primitive_opt::<Int64Type>() {
        for i in 0..n {
            out.push(a.is_valid(i).then(|| a.value(i)));
        }
        return Ok(out);
    }
    if let Some(a) = col.as_primitive_opt::<Int32Type>() {
        for i in 0..n {
            out.push(a.is_valid(i).then(|| i64::from(a.value(i))));
        }
        return Ok(out);
    }
    if let Some(a) = col.as_primitive_opt::<UInt32Type>() {
        for i in 0..n {
            out.push(a.is_valid(i).then(|| i64::from(a.value(i))));
        }
        return Ok(out);
    }
    if let Some(a) = col.as_primitive_opt::<UInt64Type>() {
        for i in 0..n {
            out.push(a.is_valid(i).then(|| i64::try_from(a.value(i)).unwrap_or(i64::MAX)));
        }
        return Ok(out);
    }
    Err(DataFusionError::Internal(format!(
        "unsupported sort column type in ScandalWaveTopKExec: {:?}",
        col.data_type()
    )))
}

fn i64_to_scalar(val: i64, dt: &DataType) -> Option<ScalarValue> {
    match dt {
        DataType::Int64 => Some(ScalarValue::Int64(Some(val))),
        DataType::Int32 => i32::try_from(val).ok().map(|v| ScalarValue::Int32(Some(v))),
        DataType::UInt32 => u32::try_from(val).ok().map(|v| ScalarValue::UInt32(Some(v))),
        DataType::UInt64 => u64::try_from(val).ok().map(|v| ScalarValue::UInt64(Some(v))),
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            Some(ScalarValue::TimestampNanosecond(Some(val), tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            Some(ScalarValue::TimestampMicrosecond(Some(val), tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Millisecond, tz) => {
            Some(ScalarValue::TimestampMillisecond(Some(val), tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Second, tz) => {
            Some(ScalarValue::TimestampSecond(Some(val), tz.clone()))
        }
        _ => None,
    }
}
