//! DataFusion 56 [`ExecutionPlan`] (`ScandalExec`) sharing a single `Arc<Scan>` and
//! `Arc<SharedIoPump>` across all `P` DataFusion output partitions.

use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::task::{Context, Poll};

use arrow_array::{
    Array as _, ArrayRef as ArrowArrayRef, RecordBatch, RecordBatchOptions,
    StructArray as ArrowStructArray, new_null_array,
};
use arrow_schema::{DataType, Field as ArrowField, SchemaRef};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::RecordBatchStream;
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, Partitioning};
use datafusion::physical_plan::PlanProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::BaselineMetrics;
use futures::Stream;
use futures::future::BoxFuture;
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use scandal::cache::CanonicalFingerprint;
use scandal::compile::{CompiledConjunct, DictPushdownEligibility};
use scandal::host::PartitionStream;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::kernel::RowSet;
use scandal::plan::{ColMask, DeleteSource, FieldId, FieldMaskOps, IoCx, Plan, ScanQuery};
use scandal_parquet::{
    ParquetBloomStore, ParquetPlanBuilder, ParquetSchemaMap, ParquetStatsExtractor,
};
use scandal_vortex::{
    VortexFileZoneSource, VortexLowerCx, VortexLowererRegistry, VortexPlanBuilder,
    VortexSharedState, VortexZonePruner,
};
use vortex_array::buffer::BufferHandle;
use vortex_error::VortexResult;
use vortex_file::Footer;
use vortex_layout::segments::SegmentSource;
use vortex_session::VortexSession;

use crate::provider::{CachedVortexZoneBounds, vortex_to_df_err};

// Combined `scandal` worker telemetry and `SharedIoPump` I/O wake-lag diagnostics for a [`ScandalExec`].

use super::*;

pub(super) struct ScandalDfPartitionStream {
    pub(super) inner: Option<PartitionStream>,
    pub(super) ticket: ExecStreamTicket,
    pub(super) projected_schema: SchemaRef,
    pub(super) col_perm: Arc<[usize]>,
    pub(super) is_identity_perm: bool,
    pub(super) intra_zone_sort: Option<LexOrdering>,
    pub(super) baseline: BaselineMetrics,
    pub(super) counters: Arc<GlobalScanCounters>,
    pub(super) done: bool,
}

impl Stream for ScandalDfPartitionStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.done {
            this.inner = None;
            this.ticket.release(false);
            return Poll::Ready(None);
        }
        let Some(inner) = this.inner.as_mut() else {
            this.done = true;
            this.ticket.release(false);
            return Poll::Ready(None);
        };
        match Pin::new(&mut *inner).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                this.done = true;
                this.counters
                    .sync_from(&inner.telemetry(), &inner.pump_metrics());
                this.baseline.done();
                this.inner = None;
                this.ticket.release(false);
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(err))) => {
                this.done = true;
                this.counters
                    .sync_from(&inner.telemetry(), &inner.pump_metrics());
                this.inner = None;
                this.ticket.release(true);
                Poll::Ready(Some(Err(vortex_to_df_err(err))))
            }
            Poll::Ready(Some(Ok(batch))) => {
                let mut reconciled = reconcile_batch(
                    batch,
                    &this.projected_schema,
                    &this.col_perm,
                    this.is_identity_perm,
                );
                if let (Ok(rb), Some(ordering)) = (&reconciled, this.intra_zone_sort.as_ref()) {
                    reconciled = crate::rules::sort_elim::ensure_batch_sorted(rb.clone(), ordering);
                }
                if let Ok(ref rb) = reconciled {
                    this.baseline.output_rows().add(rb.num_rows());
                }
                Poll::Ready(Some(reconciled))
            }
        }
    }
}

impl RecordBatchStream for ScandalDfPartitionStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
    }
}

impl Drop for ScandalDfPartitionStream {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            self.counters
                .sync_from(&inner.telemetry(), &inner.pump_metrics());
            drop(inner);
        }
        self.ticket.release(!self.done);
    }
}

pub(super) fn count_parquet_rg_zones(
    metadata: &parquet::file::metadata::ParquetMetaData,
    rg_indices: &[usize],
) -> u64 {
    let mut total = 0_u64;
    let pi = metadata.page_index();
    let num_cols = metadata.file_metadata().schema_descr().num_columns();
    for &rg_idx in rg_indices {
        if rg_idx >= metadata.num_row_groups() {
            continue;
        }
        let mut rg_zones = 1_u64;
        if let Some(page_idx) = pi {
            for c in 0..num_cols {
                if let Some(oi) = page_idx.offset_index(rg_idx, c) {
                    let plen = u64::try_from(oi.page_locations().len()).unwrap_or(0);
                    if plen > rg_zones {
                        rg_zones = plen;
                        break;
                    }
                }
            }
        }
        total = total.saturating_add(rg_zones);
    }
    total
}

#[expect(clippy::too_many_arguments)]
pub(super) async fn build_parquet_from_cached(
    builder: ParquetPlanBuilder,
    object_id: ObjectId,
    file_len: u64,
    metadata: Arc<parquet::file::metadata::ParquetMetaData>,
    schema_map: ParquetSchemaMap,
    static_conjuncts: &[CompiledConjunct],
    open_conjuncts: &[CompiledConjunct],
    has_open_dyn: bool,
    for_zone_agg: bool,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<(Arc<Plan>, u64)> {
    let static_rgs = if has_open_dyn {
        Some(ParquetStatsExtractor::prune_row_groups(
            &metadata,
            &schema_map,
            static_conjuncts,
            session,
        )?)
    } else {
        None
    };

    let tier1_rgs =
        ParquetStatsExtractor::prune_row_groups(&metadata, &schema_map, open_conjuncts, session)?;
    if tier1_rgs.is_empty() {
        let dyn_pruned = static_rgs
            .as_ref()
            .map_or(0, |st| count_parquet_rg_zones(&metadata, st));
        let plan = builder
            .with_file_len(file_len)
            .with_surviving_row_groups(Vec::new())
            .build_with_schema_map(metadata, schema_map)?;
        return Ok((plan, dyn_pruned));
    }
    let bloom_store = ParquetBloomStore::new(object_id, Arc::clone(&metadata));
    let surviving_rgs = bloom_store
        .prune_row_groups(&tier1_rgs, open_conjuncts, &schema_map, io)
        .await?;
    let mut dyn_pruned = if let Some(ref st_rgs) = static_rgs {
        let surv_set: FxHashSet<usize> = surviving_rgs.iter().copied().collect();
        let dropped: Vec<usize> = st_rgs
            .iter()
            .copied()
            .filter(|rg| !surv_set.contains(rg))
            .collect();
        count_parquet_rg_zones(&metadata, &dropped)
    } else {
        0
    };
    let surviving_rg_rows: u64 = surviving_rgs
        .iter()
        .map(|&rg| u64::try_from(metadata.row_group(rg).num_rows()).unwrap_or(0))
        .sum();

    let plan = if for_zone_agg && metadata.num_row_groups() > 1 {
        let rg_meta = Arc::new(
            parquet::file::metadata::ParquetMetaDataBuilder::new(metadata.file_metadata().clone())
                .set_row_groups(metadata.row_groups().to_vec())
                .build(),
        );
        let mut rg_schema_map = schema_map;
        rg_schema_map.refresh_metadata(&rg_meta)?;
        builder
            .with_file_len(file_len)
            .with_surviving_row_groups(surviving_rgs)
            .build_with_schema_map(rg_meta, rg_schema_map)?
    } else if for_zone_agg {
        builder
            .with_file_len(file_len)
            .with_surviving_row_groups(surviving_rgs)
            .build_with_schema_map(metadata, schema_map)?
    } else {
        builder
            .with_file_len(file_len)
            .with_surviving_row_groups(surviving_rgs)
            .with_conjuncts(open_conjuncts.to_vec())
            .build_pruned_with_schema_map(metadata, schema_map, io)
            .await?
    };

    if has_open_dyn && static_conjuncts.is_empty() && surviving_rg_rows > plan.row_count() {
        let page_pruned_rows = surviving_rg_rows - plan.row_count();
        let extra = (page_pruned_rows / 65_536).max(1);
        dyn_pruned = dyn_pruned.saturating_add(extra);
    }

    Ok((plan, dyn_pruned))
}

pub(super) fn split_along_natural_chunks(
    surviving_windows: &[Range<u64>],
    nat_chunks: &[Range<u64>],
) -> Vec<Range<u64>> {
    let mut out = Vec::with_capacity(nat_chunks.len());
    for surv in surviving_windows {
        if surv.start >= surv.end {
            continue;
        }
        let mut idx = nat_chunks.partition_point(|c| c.end <= surv.start);
        while let Some(chunk) = nat_chunks.get(idx) {
            if chunk.start >= surv.end {
                break;
            }
            let lo = surv.start.max(chunk.start);
            let hi = surv.end.min(chunk.end);
            if lo < hi {
                out.push(lo..hi);
            }
            idx += 1;
        }
    }
    out
}

#[derive(Debug)]
struct StaticDeleteSource(RowSet);

impl DeleteSource for StaticDeleteSource {
    fn initial_mask(&self) -> Option<&RowSet> {
        Some(&self.0)
    }

    fn fetch_deleted(
        &self,
        _surviving: &RowSet,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'static, VortexResult<RowSet>> {
        let deleted = self.0.clone();
        Box::pin(async move { Ok(deleted) })
    }

    fn cache_digest(&self) -> Option<[u8; 32]> {
        Some(CanonicalFingerprint::delete_rowset_digest(&self.0, false))
    }
}

pub(super) fn intersect_sorted_windows(
    windows: &[Range<u64>],
    allowed: &[Range<u64>],
) -> Vec<Range<u64>> {
    let mut out = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    while i < windows.len() && j < allowed.len() {
        let a = &windows[i];
        let b = &allowed[j];
        let s = a.start.max(b.start);
        let e = a.end.min(b.end);
        if s < e {
            out.push(s..e);
        }
        if a.end <= b.end {
            i += 1;
        } else {
            j += 1;
        }
    }
    out
}

pub(super) fn attach_window_deletes(
    plan: Arc<Plan>,
    win: Range<u64>,
    deleted_global: Option<&RowSet>,
) -> Arc<Plan> {
    let Some(deleted_global) = deleted_global else {
        return plan;
    };
    if deleted_global.is_empty() || win.is_empty() {
        return plan;
    }
    let intersected = deleted_global.intersect(&RowSet::from_range(win.clone()));
    if intersected.is_empty() {
        return plan;
    }
    let local = if win.start == 0 {
        intersected
    } else {
        let shifted: Vec<Range<u64>> = intersected
            .to_runs_vec()
            .into_iter()
            .map(|r| r.start.saturating_sub(win.start)..r.end.saturating_sub(win.start))
            .collect();
        RowSet::from_sorted_disjoint_runs(shifted)
    };
    Arc::new(Plan::Deleted {
        data: plan,
        deletes: Arc::new(StaticDeleteSource(local)),
    })
}

#[expect(clippy::too_many_arguments)]
pub(super) async fn build_vortex_from_cached(
    footer: &Footer,
    zone_segments: &FxHashMap<u32, BufferHandle>,
    decoded_cache: Option<&Arc<RwLock<CachedVortexZoneBounds>>>,
    decoded_zone_stats: Option<&Arc<scandal_vortex::DecodedZoneStatsCache>>,
    object_id: ObjectId,
    object_identity: ObjectIdentity,
    session: &VortexSession,
    static_conjuncts: &[CompiledConjunct],
    open_conjuncts: &[CompiledConjunct],
    has_open_dyn: bool,
    dyn_cols: &[FieldId],
    scan_query: Option<Arc<ScanQuery>>,
    target_morsel_rows: Option<u64>,
    prefer_natural_chunks: bool,
    one_zone_per_morsel: bool,
    expected_workers: usize,
    allowed_ranges: Option<&[Range<u64>]>,
    deleted_rows: Option<&RowSet>,
    row_address_file_id: Option<u32>,
    io: &mut IoCx<'_>,
) -> VortexResult<(Arc<Plan>, u64)> {
    if !dyn_cols.is_empty() {
        return wrap_vortex_dynamic_zones(
            footer,
            zone_segments,
            decoded_cache,
            decoded_zone_stats,
            object_id,
            object_identity,
            session,
            static_conjuncts,
            open_conjuncts,
            has_open_dyn,
            dyn_cols,
            scan_query,
            target_morsel_rows,
            prefer_natural_chunks,
            one_zone_per_morsel,
            allowed_ranges,
            deleted_rows,
            row_address_file_id,
            io,
        )
        .await;
    }

    let root = footer.layout();
    let full_rows = root.row_count();
    let zone_stats_cache = decoded_zone_stats
        .cloned()
        .unwrap_or_else(|| Arc::new(scandal_vortex::DecodedZoneStatsCache::new()));

    let static_surv_rows: u64 = if !has_open_dyn || static_conjuncts.is_empty() {
        full_rows
    } else {
        let (st_wins, _) = VortexZonePruner::prune_windows_cached(
            footer,
            static_conjuncts,
            zone_segments,
            Some(&zone_stats_cache),
            object_id,
            session,
            io,
        )
        .await?;
        st_wins.iter().map(|w| w.end.saturating_sub(w.start)).sum()
    };

    #[expect(clippy::single_range_in_vec_init)]
    let (mut surviving_windows, mut satisfiable_cols) = if open_conjuncts.is_empty() {
        (vec![0..full_rows], FxHashSet::default())
    } else {
        VortexZonePruner::prune_windows_with_satisfiable_cols(
            footer,
            open_conjuncts,
            zone_segments,
            Some(&zone_stats_cache),
            object_id,
            session,
            io,
        )
        .await?
    };

    if let Some(allowed) = allowed_ranges {
        surviving_windows = intersect_sorted_windows(&surviving_windows, allowed);
    }

    if has_open_dyn {
        let mut static_filter_cols = FxHashSet::default();
        for c in static_conjuncts {
            if let Some(ids) = c.filter_cols.indices() {
                static_filter_cols.extend(ids.iter().copied());
            }
        }
        satisfiable_cols.retain(|f| static_filter_cols.contains(f));
    }

    let raw_surv_rows: u64 = surviving_windows
        .iter()
        .map(|w| w.end.saturating_sub(w.start))
        .sum();
    let dyn_pruned = if has_open_dyn && static_surv_rows > raw_surv_rows {
        let diff = static_surv_rows - raw_surv_rows;
        let z = diff / 8_192;
        if z == 0 { 1 } else { z }
    } else {
        0
    };

    if surviving_windows.is_empty() {
        let empty = Arc::new(Plan::Leaf(Arc::new(EmptyVortexLeaf {
            dtype: root.dtype().clone(),
        })));
        let empty = if let Some(fid) = row_address_file_id {
            crate::rules::topk_probe::wrap_plan_at_offset(empty, fid, 0)?
        } else {
            empty
        };
        return Ok((empty, dyn_pruned));
    }

    let skip_zone_evidence =
        !one_zone_per_morsel && !static_conjuncts.is_empty() && satisfiable_cols.is_empty();
    let _zone_evidence_cols =
        (!one_zone_per_morsel && !static_conjuncts.is_empty() && !satisfiable_cols.is_empty())
            .then_some(satisfiable_cols);
    static BUILTIN_LOWERER_REGISTRY: std::sync::LazyLock<VortexLowererRegistry> =
        std::sync::LazyLock::new(VortexLowererRegistry::with_builtins);
    let registry = &*BUILTIN_LOWERER_REGISTRY;
    let shared_state = Arc::new(
        VortexSharedState::with_preloaded_segments(zone_segments.clone())
            .with_zone_stats_cache(zone_stats_cache)
            .with_skip_zone_evidence(skip_zone_evidence)
            .with_defer_canonical(true)
            .with_expected_workers(expected_workers),
    );
    let segments: Arc<dyn SegmentSource> = Arc::new(UnreachableVortexSegSource);
    let next_share_id = Arc::new(AtomicU64::new(1));
    let active_cols = scan_query.as_ref().map(|q| {
        let ids = FieldMaskOps::resolve_struct_indices(root.dtype(), &q.field_masks);
        ColMask::from_indices(ids.into_iter().map(FieldId).collect())
    });
    let base_cx = VortexLowerCx::new(
        registry,
        segments,
        Arc::clone(footer.segment_map()),
        session,
        object_id,
        next_share_id,
    )
    .with_object_identity(Some(object_identity))
    .with_target_morsel_rows(target_morsel_rows)
    .with_scan_query(scan_query)
    .with_window_and_state(None, shared_state);

    if surviving_windows.len() == 1 && surviving_windows[0] == (0..full_rows) {
        let data_plan = registry.lower(root, &base_cx)?;
        let data_plan = attach_window_deletes(data_plan, 0..full_rows, deleted_rows);
        let full_plan = if one_zone_per_morsel && static_conjuncts.is_empty() {
            if matches!(*data_plan, Plan::Indexed { .. }) {
                data_plan
            } else {
                Arc::new(Plan::Indexed {
                    data: data_plan,
                    evidence: Arc::new(VortexFileZoneSource::new(
                        full_rows,
                        footer.statistics().cloned().map(Arc::new),
                        root.dtype().clone(),
                    )),
                })
            }
        } else {
            data_plan
        };
        let full_plan = if let Some(fid) = row_address_file_id {
            crate::rules::topk_probe::wrap_plan_at_offset(full_plan, fid, 0)?
        } else {
            full_plan
        };
        return Ok((full_plan, dyn_pruned));
    }

    let nat_chunks = if prefer_natural_chunks && !one_zone_per_morsel {
        VortexPlanBuilder::natural_chunk_windows_for_cols(root, active_cols.as_ref())?
    } else {
        None
    };
    // Build morsel windows + optional intra-morsel pruned-gap deletes:
    // 1. Multiple surviving sub-ranges inside the SAME natural chunk are grouped into ONE chunk
    //    window with the excluded intra-chunk gaps masked via `StaticDeleteSource`, so the shared
    //    `FlatLayout` segment is fetched and decoded at most once.
    // 2. When `allowed_ranges` produced many contiguous/adjacent chunks (e.g. n-gram block pruning),
    //    batch consecutive chunk windows up to 262,144 rows into a single macro-morsel so
    //    `IoScheduler` submits all adjacent segments in one `ReadBatch` and coalesces them into
    //    large multi-MiB cloud GETs instead of one GET per 8K-24K chunk.
    let morsel_groups: Vec<(Range<u64>, Vec<Range<u64>>)> = if let Some(ref chunks) = nat_chunks {
        let raw_splits = split_along_natural_chunks(&surviving_windows, chunks);
        // Step 1: merge multiple sub-windows belonging to the same natural chunk.
        let mut per_chunk: Vec<(usize, Range<u64>, Vec<Range<u64>>)> =
            Vec::with_capacity(raw_splits.len());
        for w in raw_splits {
            let c_idx = chunks.partition_point(|c| c.end <= w.start);
            if let Some(last) = per_chunk.last_mut()
                && last.0 == c_idx
            {
                if w.start > last.1.end {
                    last.2.push(last.1.end..w.start);
                }
                last.1.end = w.end;
            } else {
                per_chunk.push((c_idx, w, Vec::new()));
            }
        }
        // Step 2: when scanning many surviving windows (especially on cloud storage), group
        // strictly contiguous chunk windows up to `CLOUD_MACRO_MORSEL_ROWS` so adjacent Vortex
        // flat segments are submitted together in one `ReadBatch` and coalesced into one GET.
        const MACRO_MORSEL_ROWS: u64 = 1_048_576;
        let mut grouped: Vec<(Range<u64>, Vec<Range<u64>>)> = Vec::with_capacity(per_chunk.len());
        if allowed_ranges.is_some() {
            for (_c_idx, win, mut gaps) in per_chunk {
                if let Some((last_win, last_gaps)) = grouped.last_mut()
                    && win.start >= last_win.end
                    && win.start.saturating_sub(last_win.end) <= 65_536
                    && win.end.saturating_sub(last_win.start) <= MACRO_MORSEL_ROWS
                {
                    if win.start > last_win.end {
                        last_gaps.push(last_win.end..win.start);
                    }
                    last_win.end = win.end;
                    last_gaps.append(&mut gaps);
                } else {
                    grouped.push((win, gaps));
                }
            }
        } else {
            for (_c_idx, win, gaps) in per_chunk {
                grouped.push((win, gaps));
            }
        }
        grouped
    } else {
        let mut mw = Vec::new();
        for win in surviving_windows {
            if let Some(target) = target_morsel_rows
                && target > 0
                && raw_surv_rows > 65_536
            {
                let mut pos = win.start;
                while pos < win.end {
                    let next = (pos + target).min(win.end);
                    mw.push((pos..next, Vec::new()));
                    pos = next;
                }
            } else {
                mw.push((win, Vec::new()));
            }
        }
        mw
    };

    let mut children = Vec::with_capacity(morsel_groups.len());
    let mut total_surv_rows = 0_u64;
    for (win, gap_deletes) in morsel_groups {
        total_surv_rows = total_surv_rows.saturating_add(win.end.saturating_sub(win.start));
        let child = base_cx.with_row_window(Some(win.clone())).lower(root)?;
        let child = if gap_deletes.is_empty() {
            attach_window_deletes(child, win.clone(), deleted_rows)
        } else {
            // Combine intra-chunk gap deletes with any existing table delete mask.
            let mut merged_runs = Vec::with_capacity(gap_deletes.len());
            for g in gap_deletes {
                let s = g.start.saturating_sub(win.start);
                let e = g.end.saturating_sub(win.start);
                if s < e {
                    merged_runs.push(s..e);
                }
            }
            if let Some(del) = deleted_rows {
                let win_len = win.end.saturating_sub(win.start);
                for r in del.to_runs_vec() {
                    let s = r.start.max(win.start);
                    let e = r.end.min(win.end);
                    if s < e {
                        merged_runs.push((s - win.start)..(e - win.start).min(win_len));
                    }
                }
                merged_runs.sort_by_key(|r| (r.start, r.end));
                let mut coalesced: Vec<Range<u64>> = Vec::with_capacity(merged_runs.len());
                for r in merged_runs {
                    if let Some(last) = coalesced.last_mut()
                        && r.start <= last.end
                    {
                        last.end = last.end.max(r.end);
                    } else {
                        coalesced.push(r);
                    }
                }
                merged_runs = coalesced;
            }
            Arc::new(Plan::Deleted {
                data: child,
                deletes: Arc::new(StaticDeleteSource(RowSet::from_sorted_disjoint_runs(
                    merged_runs,
                ))),
            })
        };
        let child = if let Some(fid) = row_address_file_id {
            crate::rules::topk_probe::wrap_plan_at_offset(child, fid, win.start)?
        } else {
            child
        };
        children.push(child);
    }
    if children.len() == 1
        && let Some(only) = children.pop()
    {
        return Ok((only, dyn_pruned));
    }
    let out_dtype = if row_address_file_id.is_some() {
        crate::rules::topk_probe::extend_dtype_with_row_address(root.dtype())
    } else {
        root.dtype().clone()
    };
    Ok((
        Arc::new(Plan::Concat {
            row_count: total_surv_rows,
            dtype: out_dtype,
            children,
        }),
        dyn_pruned,
    ))
}

pub(crate) fn reconcile_batch(
    batch: RecordBatch,
    projected_schema: &SchemaRef,
    col_perm: &[usize],
    is_identity_perm: bool,
) -> DFResult<RecordBatch> {
    let target_fields = projected_schema.fields();
    if target_fields.is_empty() {
        return RecordBatch::try_new_with_options(
            Arc::clone(projected_schema),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .map_err(DataFusionError::from);
    }

    if is_identity_perm {
        if batch.num_columns() != target_fields.len() {
            return Err(DataFusionError::Internal(format!(
                "ScandalExec column count mismatch: batch has {} columns, projected schema has {}",
                batch.num_columns(),
                target_fields.len()
            )));
        }
        let mut needs_rebuild = false;
        for (i, field) in target_fields.iter().enumerate() {
            if batch.column(i).data_type() != field.data_type() {
                needs_rebuild = true;
                break;
            }
        }
        if !needs_rebuild && batch.schema().as_ref() == projected_schema.as_ref() {
            return Ok(batch);
        }
    }

    let mut cols: Vec<ArrowArrayRef> = Vec::with_capacity(target_fields.len());
    for (i, field) in target_fields.iter().enumerate() {
        let &src_idx = col_perm.get(i).ok_or_else(|| {
            DataFusionError::Internal(format!("Missing column permutation entry for slot {i}"))
        })?;
        if src_idx >= batch.num_columns() {
            return Err(DataFusionError::Internal(format!(
                "Column permutation index {src_idx} out of bounds for batch with {} columns",
                batch.num_columns()
            )));
        }
        let col = batch.column(src_idx);
        cols.push(reconcile_column_array(col, field.as_ref())?);
    }
    RecordBatch::try_new(Arc::clone(projected_schema), cols).map_err(DataFusionError::from)
}

pub(crate) fn reconcile_column_array(
    col: &ArrowArrayRef,
    target_field: &ArrowField,
) -> DFResult<ArrowArrayRef> {
    if col.data_type() == target_field.data_type() {
        return Ok(Arc::clone(col));
    }
    if let (DataType::Struct(_), DataType::Struct(target_subfields)) =
        (col.data_type(), target_field.data_type())
        && let Some(src_struct) = col.as_any().downcast_ref::<ArrowStructArray>()
    {
        let row_count = src_struct.len();
        let nulls = src_struct.nulls().cloned();
        if target_subfields.is_empty() {
            return Ok(Arc::new(ArrowStructArray::new_empty_fields(
                row_count, nulls,
            )));
        }
        let mut child_cols = Vec::with_capacity(target_subfields.len());
        for tf in target_subfields {
            if let Some(sub_col) = src_struct.column_by_name(tf.name()) {
                child_cols.push(reconcile_column_array(sub_col, tf.as_ref())?);
            } else {
                child_cols.push(try_placeholder_pruned_field_array(tf.as_ref(), row_count)?);
            }
        }
        return ArrowStructArray::try_new(target_subfields.clone(), child_cols, nulls)
            .map(|s| Arc::new(s) as ArrowArrayRef)
            .map_err(DataFusionError::from);
    }
    arrow_cast::cast(col.as_ref(), target_field.data_type()).map_err(DataFusionError::from)
}

pub(crate) fn can_construct_placeholder_field(field: &ArrowField) -> bool {
    field.is_nullable() || can_construct_non_null_placeholder(field.data_type())
}

pub(crate) fn can_construct_non_null_placeholder(dt: &DataType) -> bool {
    match dt {
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_) => true,
        DataType::FixedSizeBinary(w) => *w >= 0,
        DataType::FixedSizeList(elem, size) => {
            *size > 0 && can_construct_placeholder_field(elem.as_ref())
        }
        DataType::Map(entries, _) => matches!(entries.data_type(), DataType::Struct(_)),
        DataType::Dictionary(k, v) => {
            matches!(
                k.as_ref(),
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
            ) && can_construct_non_null_placeholder(v.as_ref())
        }
        DataType::Struct(subfields) => subfields
            .iter()
            .all(|sf| can_construct_placeholder_field(sf.as_ref())),
        _ => false,
    }
}

pub(super) fn try_placeholder_pruned_field_array(
    field: &ArrowField,
    len: usize,
) -> DFResult<ArrowArrayRef> {
    if field.is_nullable() {
        return Ok(new_null_array(field.data_type(), len));
    }
    try_dummy_non_null_array(field.data_type(), len).ok_or_else(|| {
        DataFusionError::Internal(format!(
            "Cannot synthesize non-null placeholder for pruned struct field `{}` of type {:?}",
            field.name(),
            field.data_type()
        ))
    })
}

pub(super) fn try_dummy_non_null_array(dt: &DataType, len: usize) -> Option<ArrowArrayRef> {
    use arrow_schema::{IntervalUnit, TimeUnit};
    use datafusion::arrow::buffer::{BooleanBuffer, OffsetBuffer, ScalarBuffer};

    match dt {
        DataType::Null => Some(Arc::new(arrow_array::NullArray::new(len))),
        DataType::Boolean => Some(Arc::new(arrow_array::BooleanArray::new(
            BooleanBuffer::new_unset(len),
            None,
        ))),
        DataType::Int8 => Some(Arc::new(arrow_array::Int8Array::from_value(0, len))),
        DataType::Int16 => Some(Arc::new(arrow_array::Int16Array::from_value(0, len))),
        DataType::Int32 => Some(Arc::new(arrow_array::Int32Array::from_value(0, len))),
        DataType::Int64 => Some(Arc::new(arrow_array::Int64Array::from_value(0, len))),
        DataType::UInt8 => Some(Arc::new(arrow_array::UInt8Array::from_value(0, len))),
        DataType::UInt16 => Some(Arc::new(arrow_array::UInt16Array::from_value(0, len))),
        DataType::UInt32 => Some(Arc::new(arrow_array::UInt32Array::from_value(0, len))),
        DataType::UInt64 => Some(Arc::new(arrow_array::UInt64Array::from_value(0, len))),
        DataType::Float16 => Some(Arc::new(arrow_array::Float16Array::from_value(
            Default::default(),
            len,
        ))),
        DataType::Float32 => Some(Arc::new(arrow_array::Float32Array::from_value(0.0, len))),
        DataType::Float64 => Some(Arc::new(arrow_array::Float64Array::from_value(0.0, len))),
        DataType::Date32 => Some(Arc::new(arrow_array::Date32Array::from_value(0, len))),
        DataType::Date64 => Some(Arc::new(arrow_array::Date64Array::from_value(0, len))),
        DataType::Time32(TimeUnit::Second) => {
            Some(Arc::new(arrow_array::Time32SecondArray::from_value(0, len)))
        }
        DataType::Time32(TimeUnit::Millisecond) => Some(Arc::new(
            arrow_array::Time32MillisecondArray::from_value(0, len),
        )),
        DataType::Time32(_) => None,
        DataType::Time64(TimeUnit::Microsecond) => Some(Arc::new(
            arrow_array::Time64MicrosecondArray::from_value(0, len),
        )),
        DataType::Time64(TimeUnit::Nanosecond) => Some(Arc::new(
            arrow_array::Time64NanosecondArray::from_value(0, len),
        )),
        DataType::Time64(_) => None,
        DataType::Timestamp(unit, tz) => {
            let arr: ArrowArrayRef = match unit {
                TimeUnit::Second => Arc::new(
                    arrow_array::TimestampSecondArray::from_value(0, len)
                        .with_timezone_opt(tz.clone()),
                ),
                TimeUnit::Millisecond => Arc::new(
                    arrow_array::TimestampMillisecondArray::from_value(0, len)
                        .with_timezone_opt(tz.clone()),
                ),
                TimeUnit::Microsecond => Arc::new(
                    arrow_array::TimestampMicrosecondArray::from_value(0, len)
                        .with_timezone_opt(tz.clone()),
                ),
                TimeUnit::Nanosecond => Arc::new(
                    arrow_array::TimestampNanosecondArray::from_value(0, len)
                        .with_timezone_opt(tz.clone()),
                ),
            };
            Some(arr)
        }
        DataType::Duration(unit) => {
            let arr: ArrowArrayRef = match unit {
                TimeUnit::Second => Arc::new(arrow_array::DurationSecondArray::from_value(0, len)),
                TimeUnit::Millisecond => {
                    Arc::new(arrow_array::DurationMillisecondArray::from_value(0, len))
                }
                TimeUnit::Microsecond => {
                    Arc::new(arrow_array::DurationMicrosecondArray::from_value(0, len))
                }
                TimeUnit::Nanosecond => {
                    Arc::new(arrow_array::DurationNanosecondArray::from_value(0, len))
                }
            };
            Some(arr)
        }
        DataType::Interval(unit) => {
            let arr: ArrowArrayRef = match unit {
                IntervalUnit::YearMonth => {
                    Arc::new(arrow_array::IntervalYearMonthArray::from_value(0, len))
                }
                IntervalUnit::DayTime => Arc::new(arrow_array::IntervalDayTimeArray::from_value(
                    Default::default(),
                    len,
                )),
                IntervalUnit::MonthDayNano => Arc::new(
                    arrow_array::IntervalMonthDayNanoArray::from_value(Default::default(), len),
                ),
            };
            Some(arr)
        }
        DataType::Decimal32(p, s) => arrow_array::Decimal32Array::from_value(0, len)
            .with_precision_and_scale(*p, *s)
            .ok()
            .map(|a| Arc::new(a) as ArrowArrayRef),
        DataType::Decimal64(p, s) => arrow_array::Decimal64Array::from_value(0, len)
            .with_precision_and_scale(*p, *s)
            .ok()
            .map(|a| Arc::new(a) as ArrowArrayRef),
        DataType::Decimal128(p, s) => arrow_array::Decimal128Array::from_value(0, len)
            .with_precision_and_scale(*p, *s)
            .ok()
            .map(|a| Arc::new(a) as ArrowArrayRef),
        DataType::Decimal256(p, s) => {
            arrow_array::Decimal256Array::from_value(Default::default(), len)
                .with_precision_and_scale(*p, *s)
                .ok()
                .map(|a| Arc::new(a) as ArrowArrayRef)
        }
        DataType::Utf8 => Some(Arc::new(arrow_array::StringArray::from_iter_values(
            std::iter::repeat_n("", len),
        ))),
        DataType::LargeUtf8 => Some(Arc::new(arrow_array::LargeStringArray::from_iter_values(
            std::iter::repeat_n("", len),
        ))),
        DataType::Utf8View => Some(Arc::new(arrow_array::StringViewArray::from(vec![""; len]))),
        DataType::Binary => Some(Arc::new(arrow_array::BinaryArray::from_iter_values(
            std::iter::repeat_n(b"".as_slice(), len),
        ))),
        DataType::LargeBinary => Some(Arc::new(arrow_array::LargeBinaryArray::from_iter_values(
            std::iter::repeat_n(b"".as_slice(), len),
        ))),
        DataType::BinaryView => Some(Arc::new(arrow_array::BinaryViewArray::from(vec![
            b"".as_slice();
            len
        ]))),
        DataType::FixedSizeBinary(w) => {
            let width = usize::try_from(*w).ok()?;
            arrow_array::FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                std::iter::repeat_n(Some(vec![0_u8; width]), len),
                *w,
            )
            .ok()
            .map(|a| Arc::new(a) as ArrowArrayRef)
        }
        DataType::List(elem) => Some(Arc::new(arrow_array::ListArray::new(
            Arc::clone(elem),
            OffsetBuffer::new_zeroed(len),
            arrow_array::new_empty_array(elem.data_type()),
            None,
        ))),
        DataType::LargeList(elem) => Some(Arc::new(arrow_array::LargeListArray::new(
            Arc::clone(elem),
            OffsetBuffer::new_zeroed(len),
            arrow_array::new_empty_array(elem.data_type()),
            None,
        ))),
        DataType::ListView(elem) => Some(Arc::new(arrow_array::ListViewArray::new(
            Arc::clone(elem),
            ScalarBuffer::from(vec![0_i32; len]),
            ScalarBuffer::from(vec![0_i32; len]),
            arrow_array::new_empty_array(elem.data_type()),
            None,
        ))),
        DataType::LargeListView(elem) => Some(Arc::new(arrow_array::LargeListViewArray::new(
            Arc::clone(elem),
            ScalarBuffer::from(vec![0_i64; len]),
            ScalarBuffer::from(vec![0_i64; len]),
            arrow_array::new_empty_array(elem.data_type()),
            None,
        ))),
        DataType::FixedSizeList(elem, size) => {
            if *size <= 0 {
                return None;
            }
            let sz = usize::try_from(*size).ok()?;
            let elem_len = len.checked_mul(sz)?;
            let values = try_placeholder_pruned_field_array(elem.as_ref(), elem_len).ok()?;
            arrow_array::FixedSizeListArray::try_new(Arc::clone(elem), *size, values, None)
                .ok()
                .map(|a| Arc::new(a) as ArrowArrayRef)
        }
        DataType::Map(entries_field, keys_sorted) => {
            let DataType::Struct(entry_subfields) = entries_field.data_type() else {
                return None;
            };
            let empty_cols: Vec<ArrowArrayRef> = entry_subfields
                .iter()
                .map(|sf| arrow_array::new_empty_array(sf.data_type()))
                .collect();
            let entries_arr = if entry_subfields.is_empty() {
                ArrowStructArray::new_empty_fields(0, None)
            } else {
                ArrowStructArray::try_new(entry_subfields.clone(), empty_cols, None).ok()?
            };
            arrow_array::MapArray::try_new(
                Arc::clone(entries_field),
                OffsetBuffer::new_zeroed(len),
                entries_arr,
                None,
                *keys_sorted,
            )
            .ok()
            .map(|a| Arc::new(a) as ArrowArrayRef)
        }
        DataType::Dictionary(key_dt, val_dt) => {
            let values = try_dummy_non_null_array(val_dt.as_ref(), 1)?;
            let arr: ArrowArrayRef = match key_dt.as_ref() {
                DataType::Int8 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::Int8Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::Int16 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::Int16Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::Int32 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::Int32Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::Int64 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::Int64Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::UInt8 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::UInt8Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::UInt16 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::UInt16Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::UInt32 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::UInt32Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::UInt64 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::UInt64Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                _ => return None,
            };
            Some(arr)
        }
        DataType::Struct(subfields) => {
            if subfields.is_empty() {
                return Some(Arc::new(ArrowStructArray::new_empty_fields(len, None)));
            }
            let mut children = Vec::with_capacity(subfields.len());
            for sf in subfields {
                children.push(try_placeholder_pruned_field_array(sf.as_ref(), len).ok()?);
            }
            ArrowStructArray::try_new(subfields.clone(), children, None)
                .ok()
                .map(|s| Arc::new(s) as ArrowArrayRef)
        }
        _ => None,
    }
}

pub(crate) fn build_plan_properties(schema: &SchemaRef, partitions: usize) -> PlanProperties {
    build_plan_properties_with_ordering(schema, partitions, None)
}

pub(super) fn build_plan_properties_with_ordering(
    schema: &SchemaRef,
    partitions: usize,
    ordering: Option<&LexOrdering>,
) -> PlanProperties {
    let p = partitions.max(1);
    let eq = match ordering {
        Some(lex) if p == 1 => {
            EquivalenceProperties::new_with_orderings(Arc::clone(schema), [lex.clone()])
        }
        _ => EquivalenceProperties::new(Arc::clone(schema)),
    };
    PlanProperties::new(
        eq,
        Partitioning::UnknownPartitioning(p),
        EmissionType::Incremental,
        Boundedness::Bounded,
    )
}

pub(super) fn eligible_dict_pushdown_cols_with_extra(
    conjuncts: &[CompiledConjunct],
    extra_cols: &[FieldId],
) -> ColMask {
    let mut cols: Vec<FieldId> = conjuncts
        .iter()
        .filter_map(|c| match c.dict_pushdown() {
            DictPushdownEligibility::Eligible(col) => Some(col),
            DictPushdownEligibility::Ineligible(_) => None,
        })
        .collect();
    for &c in extra_cols {
        if !cols.contains(&c) {
            cols.push(c);
        }
    }
    ColMask::from_indices(cols)
}
