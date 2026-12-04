//! `ZoneSource`, file-level 0-I/O aggregate pushdown, and per-zone `ZonedLayout` pruning for Vortex.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldPath};
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::serde::SerializedArray;
use vortex_array::stats::{Precision, Stat};
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::{FileStatistics, Footer, SegmentSpec};
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED, Zoned};
use vortex_layout::segments::SegmentSource;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use scandal::compile::{CompiledConjunct, ZoneStats};
use scandal::io::{ByteRead, ObjectId, Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget};
use scandal::plan::{
    AggOp, AggSpec, FieldId, IoCx, Plan, StatExpr, Summary, ZoneBounds, ZoneMask, ZoneSource,
};

use super::registry::{VortexLayoutLowerer, VortexLowerCx};

/// `VortexLayoutLowerer` for Vortex `ZonedLayout` (`vortex.zoned`).
#[derive(Debug, Default)]
pub struct ZonedLowerer;

impl VortexLayoutLowerer for ZonedLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.zoned")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = layout.slot(0)? else {
            vortex_bail!("ZonedLayout missing data child slot 0");
        };
        let data = cx.lower(&data_layout)?;

        let zone_len = layout
            .as_opt::<Zoned>()
            .map(|z| u64::try_from(z.zone_len()).unwrap_or(8192))
            .unwrap_or(8192)
            .max(1);
        let row_count = data.row_count();
        let stats_layout = layout.slot(1)?;

        let zones = Arc::new(VortexZoneSource {
            zone_len,
            row_count,
            stats_layout,
            segments: Arc::clone(cx.segments()),
            session: cx.session().clone(),
        });

        Ok(Arc::new(Plan::Zoned { data, zones }))
    }
}

/// `VortexLayoutLowerer` for legacy Vortex stats layouts (`vortex.stats`).
#[derive(Debug, Default)]
pub struct LegacyStatsLowerer;

impl VortexLayoutLowerer for LegacyStatsLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("vortex.stats")
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = layout.slot(0)? else {
            vortex_bail!("LegacyStatsLayout missing data child slot 0");
        };
        cx.lower(&data_layout)
    }
}

/// Column-level [`ZoneSource`] backed by a Vortex `ZonedLayout` stats table.
pub struct VortexZoneSource {
    zone_len: u64,
    row_count: u64,
    stats_layout: Option<LayoutRef>,
    segments: Arc<dyn SegmentSource>,
    session: VortexSession,
}

impl fmt::Debug for VortexZoneSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexZoneSource")
            .field("zone_len", &self.zone_len)
            .field("row_count", &self.row_count)
            .field("has_stats", &self.stats_layout.is_some())
            .finish_non_exhaustive()
    }
}

impl VortexZoneSource {
    /// Returns the number of zones in this `VortexZoneSource`.
    #[must_use]
    pub fn num_zones(&self) -> usize {
        self.zone_bounds().len()
    }

    /// Returns the optional auxiliary statistics `LayoutRef`.
    #[must_use]
    pub fn stats_layout(&self) -> Option<&LayoutRef> {
        self.stats_layout.as_ref()
    }

    /// Returns the backing `SegmentSource`.
    #[must_use]
    pub fn segments(&self) -> &Arc<dyn SegmentSource> {
        &self.segments
    }

    /// Returns the `VortexSession`.
    #[must_use]
    pub fn session(&self) -> &VortexSession {
        &self.session
    }
}

impl ZoneSource for VortexZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.zone_len,
            row_count: self.row_count,
        }
    }

    fn eval_stat_expr(
        &self,
        _expr: &StatExpr,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ZoneMask>> {
        let num_zones = self.num_zones();
        Box::pin(async move {
            Ok(ZoneMask {
                live: vec![true; num_zones],
            })
        })
    }

    fn eval_aggregate(
        &self,
        agg: &AggSpec,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Summary>>> {
        let bounds = self.zone_bounds();
        let op = agg.op;
        let has_col = agg.column.is_some();
        let live = live_zones.live.clone();
        Box::pin(async move {
            let mut out = Vec::with_capacity(live.len());
            for (idx, &is_live) in live.iter().enumerate() {
                if !is_live {
                    out.push(Summary::Fallback);
                    continue;
                }
                if matches!(op, AggOp::Count) && !has_col {
                    if let Some(range) = bounds.range(idx) {
                        out.push(Summary::ExactCount(range.end - range.start));
                    } else {
                        out.push(Summary::Fallback);
                    }
                } else {
                    out.push(Summary::Fallback);
                }
            }
            Ok(out)
        })
    }
}

/// File-level [`ZoneSource`] wrapping a Vortex root `Plan` with `Footer::statistics()`.
///
/// Answers 0-I/O pushdown aggregates (`COUNT(*)`, `COUNT(col)`, `MIN(col)`, `MAX(col)`, `SUM(col)`)
/// directly from the already-deserialized Vortex `Footer` in **0 data GETs** (`R8`).
#[derive(Debug, Clone)]
pub struct VortexFileZoneSource {
    row_count: u64,
    file_stats: Option<Arc<FileStatistics>>,
    dtype: DType,
}

impl VortexFileZoneSource {
    /// Creates a new `VortexFileZoneSource` from footer row count, optional `FileStatistics`, and root `DType`.
    #[must_use]
    pub const fn new(
        row_count: u64,
        file_stats: Option<Arc<FileStatistics>>,
        dtype: DType,
    ) -> Self {
        Self {
            row_count,
            file_stats,
            dtype,
        }
    }

    fn lookup_field_stats(
        &self,
        col: FieldId,
    ) -> Option<(&vortex_layout::layouts::file_stats::AggregateStats, &DType)> {
        let fs = self.file_stats.as_ref()?;
        if let Some(sf) = self.dtype.as_struct_fields_opt() {
            let name = sf.field_name(col.0)?;
            fs.get_by_path(&FieldPath::from_name(name.clone()))
        } else if col.0 == 0 {
            fs.get_by_path(&FieldPath::root())
        } else {
            None
        }
    }

    fn exact_nan_free(
        agg_stats: &vortex_layout::layouts::file_stats::AggregateStats,
        col_dtype: &DType,
    ) -> bool {
        if !col_dtype.is_float() {
            return true;
        }
        let Some(nan_fn) = Stat::NaNCount.aggregate_fn() else {
            return false;
        };
        match agg_stats.get(&nan_fn) {
            Precision::Exact(s) => scalar_as_u64(&s) == Some(0),
            _ => false,
        }
    }
}

impl ZoneSource for VortexFileZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn eval_stat_expr(
        &self,
        _expr: &StatExpr,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ZoneMask>> {
        let n = self.zone_bounds().len();
        let non_empty = self.row_count > 0;
        Box::pin(async move {
            Ok(ZoneMask {
                live: vec![non_empty; n],
            })
        })
    }

    fn eval_aggregate(
        &self,
        agg: &AggSpec,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Summary>>> {
        let agg = *agg;
        let live = live_zones.live.clone();
        let n = self.zone_bounds().len();
        let row_count = self.row_count;
        let single_summary = match (agg.op, agg.column) {
            (AggOp::Count, None) => Summary::ExactCount(row_count),
            (AggOp::Count, Some(col)) => {
                if let Some((st, _)) = self.lookup_field_stats(col)
                    && let Some(nc_fn) = Stat::NullCount.aggregate_fn()
                    && let Precision::Exact(s) = st.get(&nc_fn)
                    && let Some(nc) = scalar_as_u64(&s)
                    && nc <= row_count
                {
                    Summary::ExactCount(row_count - nc)
                } else {
                    Summary::Fallback
                }
            }
            (AggOp::Min, Some(col)) => {
                if let Some((st, dt)) = self.lookup_field_stats(col)
                    && Self::exact_nan_free(st, dt)
                    && let Some(min_fn) = Stat::Min.aggregate_fn()
                    && let Precision::Exact(s) = st.get(&min_fn)
                    && let Some(v) = exact_scalar_to_f64(&s)
                {
                    Summary::Scalar(Scalar::from(v))
                } else {
                    Summary::Fallback
                }
            }
            (AggOp::Max, Some(col)) => {
                if let Some((st, dt)) = self.lookup_field_stats(col)
                    && Self::exact_nan_free(st, dt)
                    && let Some(max_fn) = Stat::Max.aggregate_fn()
                    && let Precision::Exact(s) = st.get(&max_fn)
                    && let Some(v) = exact_scalar_to_f64(&s)
                {
                    Summary::Scalar(Scalar::from(v))
                } else {
                    Summary::Fallback
                }
            }
            (AggOp::Sum, Some(col)) => {
                if let Some((st, dt)) = self.lookup_field_stats(col)
                    && Self::exact_nan_free(st, dt)
                    && let Some(sum_fn) = Stat::Sum.aggregate_fn()
                    && let Precision::Exact(s) = st.get(&sum_fn)
                {
                    if dt.is_int() {
                        scalar_as_i64(&s)
                            .map_or(Summary::Fallback, |v| Summary::Scalar(Scalar::from(v)))
                    } else {
                        exact_scalar_to_f64(&s)
                            .map_or(Summary::Fallback, |v| Summary::Scalar(Scalar::from(v)))
                    }
                } else {
                    Summary::Fallback
                }
            }
            _ => Summary::Fallback,
        };

        Box::pin(async move {
            let mut out = Vec::with_capacity(n);
            for idx in 0..n {
                if live.get(idx).copied().unwrap_or(false) {
                    out.push(single_summary.clone());
                } else {
                    out.push(Summary::ExactCount(0));
                }
            }
            Ok(out)
        })
    }
}

/// Sans-IO file-level and per-zone `ZonedLayout` statistics pruner for Vortex scans.
pub struct VortexZonePruner;

impl VortexZonePruner {
    /// Evaluates `conjuncts` against `Footer::statistics()` (Tier 1, 0 I/O) and per-column
    /// `ZonedLayout` zone maps (Tier 2, resolved from `preloaded` tail buffers or 1 coalesced batch),
    /// returning contiguous surviving row windows in `0..full_rows`.
    pub async fn prune_windows(
        footer: &Footer,
        conjuncts: &[CompiledConjunct],
        preloaded: &FxHashMap<u32, BufferHandle>,
        object_id: ObjectId,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Vec<Range<u64>>> {
        let root_layout = footer.layout();
        let full_rows = root_layout.row_count();
        if full_rows == 0 {
            return Ok(Vec::new());
        }
        if conjuncts.is_empty()
            || !conjuncts
                .iter()
                .any(|c| !matches!(c.falsify, scandal::compile::FalsifyExpr::Never))
        {
            return Ok(vec![0..full_rows]);
        }

        // Collect referenced filter columns ONLY from conjuncts whose `falsify != Never`.
        let num_fields = root_layout.nslots().saturating_sub(1);
        let mut filter_cols: Vec<FieldId> = Vec::new();
        for c in conjuncts {
            if matches!(c.falsify, scandal::compile::FalsifyExpr::Never) {
                continue;
            }
            match c.filter_cols.indices() {
                Some(ids) => {
                    for &id in ids {
                        if !filter_cols.contains(&id) {
                            filter_cols.push(id);
                        }
                    }
                }
                None => {
                    for i in 0..num_fields {
                        let id = FieldId(i);
                        if !filter_cols.contains(&id) {
                            filter_cols.push(id);
                        }
                    }
                }
            }
        }

        // Tier 1: File-level `Footer::statistics()` falsification (`0` extra GETs!).
        if let Some(file_stats) = footer.statistics() {
            let mut file_map: FxHashMap<FieldId, ZoneStats> = FxHashMap::default();
            if let Some(sf) = root_layout.dtype().as_struct_fields_opt() {
                for &col in &filter_cols {
                    if let Some(name) = sf.field_name(col.0)
                        && let Some((agg_st, _dt)) =
                            file_stats.get_by_path(&FieldPath::from_name(name.clone()))
                        && let Some(zs) = zone_stats_from_aggregate_stats(agg_st)
                    {
                        file_map.insert(col, zs);
                    }
                }
            }
            for c in conjuncts {
                if c.falsify.eval(&|col| file_map.get(&col)) {
                    return Ok(Vec::new());
                }
            }
        }

        // Tier 2: Per-zone `ZonedLayout` auxiliary stats table falsification (supports both
        // single top-level `ZonedLayout` and `ChunkedLayout` of per-group `ZonedLayout` children!).
        let mut col_zone_windows: FxHashMap<FieldId, Vec<(Range<u64>, ZoneStats)>> =
            FxHashMap::default();
        let mut split_points: Vec<u64> = vec![0, full_rows];

        for &col in &filter_cols {
            let Some(field_layout) = root_layout.slot(col.0 + 1)? else {
                continue;
            };
            if let Some(windows) = collect_field_zone_windows(
                &field_layout,
                0,
                footer.segment_map(),
                preloaded,
                object_id,
                session,
                io,
            )
            .await?
                && !windows.is_empty()
            {
                for (r, _) in &windows {
                    split_points.push(r.start);
                    split_points.push(r.end);
                }
                col_zone_windows.insert(col, windows);
            }
        }

        if col_zone_windows.is_empty() {
            return Ok(vec![0..full_rows]);
        }

        split_points.sort_unstable();
        split_points.dedup();

        let mut surviving: Vec<Range<u64>> = Vec::new();
        for pair in split_points.windows(2) {
            let row_start = pair[0];
            let row_end = pair[1];
            if row_start >= row_end {
                continue;
            }
            let mut local_map: FxHashMap<FieldId, ZoneStats> = FxHashMap::default();
            for (&col, z_wins) in &col_zone_windows {
                let idx = z_wins.partition_point(|(r, _)| r.end <= row_start);
                if let Some((r, zs)) = z_wins.get(idx)
                    && r.start <= row_start
                    && row_end <= r.end
                {
                    local_map.insert(col, zs.clone());
                }
            }

            let pruned = conjuncts
                .iter()
                .any(|c| c.falsify.eval(&|col| local_map.get(&col)));
            if !pruned {
                if let Some(last) = surviving.last_mut()
                    && last.end == row_start
                {
                    last.end = row_end;
                } else {
                    surviving.push(row_start..row_end);
                }
            }
        }

        Ok(surviving)
    }
}

async fn collect_field_zone_windows(
    layout: &LayoutRef,
    base_row: u64,
    segment_map: &[SegmentSpec],
    preloaded: &FxHashMap<u32, BufferHandle>,
    object_id: ObjectId,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<Option<Vec<(Range<u64>, ZoneStats)>>> {
    let row_count = layout.row_count();
    if row_count == 0 {
        return Ok(Some(Vec::new()));
    }
    if let Some(zoned) = layout.as_opt::<Zoned>() {
        let zone_len = u64::try_from(zoned.zone_len()).unwrap_or(0);
        if zone_len == 0 {
            return Ok(None);
        }
        let Some(zones_layout) = layout.slot(1)? else {
            return Ok(None);
        };
        let Some(stats_vec) = decode_zone_stats_layout(
            &zones_layout,
            layout.dtype(),
            segment_map,
            preloaded,
            object_id,
            session,
            io,
        )
        .await?
        else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(stats_vec.len());
        let mut local_off = 0_u64;
        for zs in stats_vec {
            if local_off >= row_count {
                break;
            }
            let local_end = (local_off + zone_len).min(row_count);
            out.push(((base_row + local_off)..(base_row + local_end), zs));
            local_off = local_end;
        }
        if local_off == row_count {
            return Ok(Some(out));
        }
        return Ok(None);
    }

    if let Some(chunked) = layout.as_opt::<Chunked>() {
        let mut out = Vec::new();
        let mut cur = base_row;
        for idx in 0..chunked.nchildren() {
            let c_len = chunked.child_row_count(idx);
            if c_len > 0 {
                let Some(child) = layout.slot(idx)? else {
                    return Ok(None);
                };
                if let Some(sub) = Box::pin(collect_field_zone_windows(
                    &child,
                    cur,
                    segment_map,
                    preloaded,
                    object_id,
                    session,
                    io,
                ))
                .await?
                {
                    out.extend(sub);
                }
            }
            cur = cur.saturating_add(c_len);
        }
        return Ok(Some(out));
    }

    Ok(None)
}

async fn decode_zone_stats_layout(
    zones_layout: &LayoutRef,
    col_dtype: &DType,
    segment_map: &[SegmentSpec],
    preloaded: &FxHashMap<u32, BufferHandle>,
    object_id: ObjectId,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<Option<Vec<ZoneStats>>> {
    if let Some(flat) = zones_layout.as_opt::<Flat>() {
        let seg_ids = zones_layout.segment_ids();
        let Some(&seg_id) = seg_ids.first() else {
            return Ok(None);
        };
        let raw_id = *seg_id;
        let handle = if let Some(pre) = preloaded.get(&raw_id) {
            pre.clone()
        } else {
            let idx = usize::try_from(raw_id).unwrap_or(usize::MAX);
            let Some(spec) = segment_map.get(idx) else {
                return Ok(None);
            };
            let target = ReadTarget::new(
                object_id,
                ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
            );
            fetch_zone_segment(io, target).await?
        };

        let nzones = usize::try_from(zones_layout.row_count()).unwrap_or(0);
        if nzones == 0 {
            return Ok(Some(Vec::new()));
        }
        let parts = match flat.array_tree() {
            Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
            None => SerializedArray::try_from(handle)?,
        };
        let arr = parts.decode(zones_layout.dtype(), nzones, flat.array_ctx(), session)?;
        let mut exec_ctx = session.create_execution_ctx();
        let st = arr.execute::<StructArray>(&mut exec_ctx)?;
        return extract_zone_stats_from_struct(&st, col_dtype, &mut exec_ctx).map(Some);
    }

    if let Some(chunked) = zones_layout.as_opt::<Chunked>() {
        let mut all = Vec::new();
        for idx in 0..chunked.nchildren() {
            if let Some(child) = zones_layout.slot(idx)? {
                let Some(mut sub) = Box::pin(decode_zone_stats_layout(
                    &child,
                    col_dtype,
                    segment_map,
                    preloaded,
                    object_id,
                    session,
                    io,
                ))
                .await?
                else {
                    return Ok(None);
                };
                all.append(&mut sub);
            }
        }
        return Ok(Some(all));
    }

    Ok(None)
}

async fn fetch_zone_segment(io: &mut IoCx<'_>, target: ReadTarget) -> VortexResult<BufferHandle> {
    let mut b = ReadBatchBuilder::with_capacity(1);
    b.add_fetch(target);
    let batch = io.session_mut().submit_batch(b, Priority::Pioneer);
    let scheduler = Arc::clone(io.scheduler());
    scheduler.flush(io.session_mut(), None);
    std::future::poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(Ok(mut bufs)) => {
            if let Some(h) = bufs.pop() {
                std::task::Poll::Ready(Ok(h))
            } else {
                std::task::Poll::Ready(Err(vortex_error::vortex_err!("empty zone ReadBatch")))
            }
        }
        ReadBatchStep::Ready(Err(err)) => {
            std::task::Poll::Ready(Err(vortex_error::vortex_err!("{err}")))
        }
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                cx.waker().wake_by_ref();
            }
            std::task::Poll::Pending
        }
    })
    .await
}

fn canon_opt(
    col: Option<&vortex_array::ArrayRef>,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Option<vortex_array::ArrayRef>> {
    match col {
        Some(c) => c
            .clone()
            .execute::<vortex_array::Canonical>(ctx)
            .map(|can| Some(vortex_array::IntoArray::into_array(can))),
        None => Ok(None),
    }
}

fn extract_zone_stats_from_struct(
    st: &StructArray,
    col_dtype: &DType,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Vec<ZoneStats>> {
    let n = st.len();
    let min_col = canon_opt(
        Stat::Min
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(&f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::Min.name())),
        ctx,
    )?;
    let max_col = canon_opt(
        Stat::Max
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(&f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::Max.name())),
        ctx,
    )?;
    let min_trunc_col = canon_opt(st.unmasked_field_by_name_opt(MIN_IS_TRUNCATED), ctx)?;
    let max_trunc_col = canon_opt(st.unmasked_field_by_name_opt(MAX_IS_TRUNCATED), ctx)?;
    let nc_col = canon_opt(
        Stat::NullCount
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(&f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::NullCount.name())),
        ctx,
    )?;
    let nan_col = canon_opt(
        Stat::NaNCount
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(&f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::NaNCount.name())),
        ctx,
    )?;

    let mut out = Vec::with_capacity(n);
    for z in 0..n {
        let min_trunc = match min_trunc_col.as_ref() {
            Some(c) => c
                .execute_scalar(z, ctx)?
                .as_bool_opt()
                .and_then(|b| b.value())
                .unwrap_or(true),
            None => false,
        };
        let max_trunc = match max_trunc_col.as_ref() {
            Some(c) => c
                .execute_scalar(z, ctx)?
                .as_bool_opt()
                .and_then(|b| b.value())
                .unwrap_or(true),
            None => false,
        };

        let raw_min = match min_col.as_ref() {
            Some(c) => {
                let s = c.execute_scalar(z, ctx)?;
                if s.is_null() || s.dtype().is_struct() {
                    None
                } else {
                    Some(ZoneStats::widen_min_zero(&s))
                }
            }
            None => None,
        };
        let raw_max = match max_col.as_ref() {
            Some(c) => {
                let s = c.execute_scalar(z, ctx)?;
                if s.is_null() || s.dtype().is_struct() {
                    None
                } else {
                    Some(ZoneStats::widen_max_zero(&s))
                }
            }
            None => None,
        };

        let null_count = match nc_col.as_ref() {
            Some(c) => scalar_as_u64(&c.execute_scalar(z, ctx)?),
            None => None,
        };
        let nan_count = if !col_dtype.is_float() {
            Some(0)
        } else {
            match nan_col.as_ref() {
                Some(c) => scalar_as_u64(&c.execute_scalar(z, ctx)?),
                None => None,
            }
        };

        out.push(ZoneStats {
            is_exact: !min_trunc && !max_trunc && raw_min.is_some() && raw_max.is_some(),
            min: raw_min,
            max: raw_max,
            null_count,
            nan_count,
        });
    }
    Ok(out)
}

fn zone_stats_from_aggregate_stats(
    agg_st: &vortex_layout::layouts::file_stats::AggregateStats,
) -> Option<ZoneStats> {
    let min_fn = Stat::Min.aggregate_fn()?;
    let max_fn = Stat::Max.aggregate_fn()?;
    let (min, min_exact) = match agg_st.get(&min_fn) {
        Precision::Exact(s) if !s.is_null() => (Some(ZoneStats::widen_min_zero(&s)), true),
        Precision::Inexact(s) if !s.is_null() => (Some(ZoneStats::widen_min_zero(&s)), false),
        _ => (None, false),
    };
    let (max, max_exact) = match agg_st.get(&max_fn) {
        Precision::Exact(s) if !s.is_null() => (Some(ZoneStats::widen_max_zero(&s)), true),
        Precision::Inexact(s) if !s.is_null() => (Some(ZoneStats::widen_max_zero(&s)), false),
        _ => (None, false),
    };
    let null_count = Stat::NullCount
        .aggregate_fn()
        .and_then(|f| match agg_st.get(&f) {
            Precision::Exact(s) => scalar_as_u64(&s),
            _ => None,
        });
    let nan_count = Stat::NaNCount
        .aggregate_fn()
        .and_then(|f| match agg_st.get(&f) {
            Precision::Exact(s) => scalar_as_u64(&s),
            _ => None,
        });
    Some(ZoneStats {
        min,
        max,
        null_count,
        nan_count,
        is_exact: min_exact && max_exact,
    })
}

fn scalar_as_u64(s: &Scalar) -> Option<u64> {
    let p = s.as_primitive_opt()?;
    match p.pvalue()? {
        PValue::U8(v) => Some(u64::from(v)),
        PValue::U16(v) => Some(u64::from(v)),
        PValue::U32(v) => Some(u64::from(v)),
        PValue::U64(v) => Some(v),
        PValue::I8(v) => u64::try_from(v).ok(),
        PValue::I16(v) => u64::try_from(v).ok(),
        PValue::I32(v) => u64::try_from(v).ok(),
        PValue::I64(v) => u64::try_from(v).ok(),
        _ => None,
    }
}

fn scalar_as_i64(s: &Scalar) -> Option<i64> {
    let p = s.as_primitive_opt()?;
    match p.pvalue()? {
        PValue::I8(v) => Some(i64::from(v)),
        PValue::I16(v) => Some(i64::from(v)),
        PValue::I32(v) => Some(i64::from(v)),
        PValue::I64(v) => Some(v),
        PValue::U8(v) => Some(i64::from(v)),
        PValue::U16(v) => Some(i64::from(v)),
        PValue::U32(v) => Some(i64::from(v)),
        PValue::U64(v) => i64::try_from(v).ok(),
        _ => None,
    }
}

fn exact_scalar_to_f64(s: &Scalar) -> Option<f64> {
    let p = s.as_primitive_opt()?;
    match p.pvalue()? {
        PValue::F16(v) => {
            let f = f64::from(v.to_f32());
            (!f.is_nan()).then_some(f)
        }
        PValue::F32(v) => {
            let f = f64::from(v);
            (!f.is_nan()).then_some(f)
        }
        PValue::F64(v) => (!v.is_nan()).then_some(v),
        PValue::I8(v) => Some(f64::from(v)),
        PValue::I16(v) => Some(f64::from(v)),
        PValue::I32(v) => Some(f64::from(v)),
        PValue::U8(v) => Some(f64::from(v)),
        PValue::U16(v) => Some(f64::from(v)),
        PValue::U32(v) => Some(f64::from(v)),
        PValue::I64(v) if v.unsigned_abs() <= (1_u64 << 53) => Some(v as f64),
        PValue::U64(v) if v <= (1_u64 << 53) => Some(v as f64),
        _ => None,
    }
}
