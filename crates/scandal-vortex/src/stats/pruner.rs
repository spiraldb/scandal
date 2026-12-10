//! Sans-IO file-level and per-zone `ZonedLayout` statistics pruner (`VortexZonePruner`).

use std::iter;
use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::{ArrayRef, VortexSessionExecute};
use vortex_error::VortexResult;
use vortex_file::{Footer, SegmentSpec};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::file_stats::{
    FileStats, extract_field_or_variant_path,
};
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::Zoned;
use vortex_session::VortexSession;

use scandal::compile::{CompiledConjunct, EvidenceEvaluator, ZoneStats};
use scandal::io::ObjectId;
use scandal::plan::{EvidenceSource, FieldId, FieldMaskOps, IoCx, ZoneBounds};

use crate::registry::{DecodedZoneStatsCache, PrebuiltZoneStatColumns};

use super::extract::{
    align_stat_dtype, build_prebuilt_from_struct, build_prebuilt_stat_columns,
    extract_zone_stats_from_struct, lookup_prebuilt_stat, resolve_zone_stat_column,
};
use super::source::{VortexFileZoneSource, bind_single_zone_stat_from_aggregates};
use super::{
    decode_flat_stats_handle, finest_readable_zone_map, resolve_layout_field_stats_sans_io,
    resolve_preloaded_or_fetch_segment, unwrap_file_stats_layout,
};

type UniformPrebuiltEntry = (
    StructArray,
    Arc<[AggregateFnRef]>,
    Arc<PrebuiltZoneStatColumns>,
);
type UniformPrebuiltResult = Option<(u64, usize, FxHashMap<FieldId, UniformPrebuiltEntry>)>;

#[derive(Debug)]
struct VortexUniformZoneEvidence {
    bounds: ZoneBounds,
    root_dtype: DType,
    cols: FxHashMap<FieldId, UniformPrebuiltEntry>,
}

impl EvidenceSource for VortexUniformZoneEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        if FieldMaskOps::pure_field_path(input).is_none_or(|fp| fp.parts().len() > 1) {
            return Box::pin(async { Ok(None) });
        }
        let Some(col_id) = FieldMaskOps::top_field_id(input) else {
            return Box::pin(async { Ok(None) });
        };
        let Some((st, agg_fns, prebuilt)) = self.cols.get(&col_id) else {
            return Box::pin(async { Ok(None) });
        };
        if let Ok(Some(arr)) = lookup_prebuilt_stat(prebuilt, agg, stat_dtype, None) {
            return Box::pin(async move { Ok(Some(arr)) });
        }
        if let Ok(Some((col_arr, _))) = resolve_zone_stat_column(st, agg_fns, agg) {
            let aligned = align_stat_dtype(col_arr, stat_dtype).map(Some);
            return Box::pin(async move { aligned });
        }
        let Some(col_dt) = self
            .root_dtype
            .as_struct_fields_opt()
            .and_then(|sf| sf.field_by_index(col_id.0))
        else {
            return Box::pin(async { Ok(None) });
        };
        let st_clone = st.clone();
        let agg_fns_clone = Arc::clone(agg_fns);
        let bounds = self.bounds.clone();
        let agg_clone = agg.clone();
        let stat_dt = stat_dtype.clone();
        Box::pin(async move {
            let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
            let extracted =
                extract_zone_stats_from_struct(&st_clone, &col_dt, &agg_fns_clone, &mut ctx)?;
            let opt_zones: Vec<Option<ZoneStats>> = extracted.into_iter().map(Some).collect();
            ZoneStats::bind_stat_array(&opt_zones, &bounds, &col_dt, &agg_clone, &stat_dt)
        })
    }
}

#[derive(Debug)]
struct VortexElementaryZoneEvidence {
    bounds: ZoneBounds,
    root_dtype: DType,
    col_zones: FxHashMap<FieldId, Vec<Option<ZoneStats>>>,
}

impl EvidenceSource for VortexElementaryZoneEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        if FieldMaskOps::pure_field_path(input).is_none_or(|fp| fp.parts().len() > 1) {
            return Box::pin(async { Ok(None) });
        }
        let Some(col_id) = FieldMaskOps::top_field_id(input) else {
            return Box::pin(async { Ok(None) });
        };
        let Some(zones) = self.col_zones.get(&col_id) else {
            return Box::pin(async { Ok(None) });
        };
        let col_dtype = match &self.root_dtype {
            DType::Struct(sf, _) => sf
                .field_by_index(col_id.0)
                .unwrap_or_else(|| input.dtype().clone()),
            other => other.clone(),
        };
        let res = ZoneStats::bind_stat_array(zones, &self.bounds, &col_dtype, agg, stat_dtype);
        Box::pin(async move { res })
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
        let (surviving, _) =
            Self::prune_windows_cached(footer, conjuncts, preloaded, None, object_id, session, io)
                .await?;
        Ok(surviving)
    }

    /// Evaluates `conjuncts` using an optional [`DecodedZoneStatsCache`] (populating it on miss),
    /// returning `(surviving_windows, any_zone_satisfiable)`.
    ///
    /// When `any_zone_satisfiable` is `false` and no dynamic filters are active, all surviving
    /// zones require row-level filter evaluation and zero zones can achieve `ConjunctSatisfaction::All`,
    /// allowing `ZonedLowerer` to skip redundant per-morsel `VortexZoneSource` wrappers.
    pub async fn prune_windows_cached(
        footer: &Footer,
        conjuncts: &[CompiledConjunct],
        preloaded: &FxHashMap<u32, BufferHandle>,
        zone_cache: Option<&DecodedZoneStatsCache>,
        object_id: ObjectId,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Vec<Range<u64>>, bool)> {
        let (surviving, sat_cols) = Self::prune_windows_with_satisfiable_cols(
            footer, conjuncts, preloaded, zone_cache, object_id, session, io,
        )
        .await?;
        Ok((surviving, !sat_cols.is_empty()))
    }

    /// Evaluates `conjuncts` using an optional [`DecodedZoneStatsCache`] (populating it on miss),
    /// returning `(surviving_windows, satisfiable_cols)`.
    pub async fn prune_windows_with_satisfiable_cols(
        footer: &Footer,
        conjuncts: &[CompiledConjunct],
        preloaded: &FxHashMap<u32, BufferHandle>,
        zone_cache: Option<&DecodedZoneStatsCache>,
        object_id: ObjectId,
        session: &VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Vec<Range<u64>>, FxHashSet<FieldId>)> {
        let raw_root_layout = footer.layout();
        let full_rows = raw_root_layout.row_count();
        if full_rows == 0 {
            return Ok((Vec::new(), FxHashSet::default()));
        }
        if conjuncts.is_empty()
            || !conjuncts
                .iter()
                .any(|c| c.falsify_proof.is_some() || c.satisfy_proof.is_some())
        {
            return Ok((iter::once(0..full_rows).collect(), FxHashSet::default()));
        }

        let root_layout = unwrap_file_stats_layout(raw_root_layout)?;

        // Collect referenced filter columns from conjuncts with a falsify or satisfy proof.
        let num_fields = root_layout.nslots().saturating_sub(1);
        let mut filter_cols: Vec<FieldId> = Vec::new();
        for c in conjuncts {
            if c.falsify_proof.is_none() && c.satisfy_proof.is_none() {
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

        let mut exec_ctx = session.create_execution_ctx();

        // Tier 1: File-level `Footer::statistics()` falsification (`0` extra GETs!).
        if let Some(file_stats) = footer.statistics() {
            let file_source = VortexFileZoneSource::new(
                full_rows,
                Some(Arc::new(file_stats.clone())),
                root_layout.dtype().clone(),
            );
            let file_bounds = file_source.zone_bounds();
            for c in conjuncts {
                if let Some(proof) = &c.falsify_proof
                    && let Some(Ok(mask)) = EvidenceEvaluator::eval_proof_now(
                        proof,
                        &file_source,
                        &file_bounds,
                        io,
                        &mut exec_ctx,
                    )
                    && !mask.is_empty()
                    && mask.value(0)
                {
                    return Ok((Vec::new(), FxHashSet::default()));
                }
            }
        }

        // Tier 1b: Segment-backed `FileStatsLayout` (`vortex.file_stats`) falsification, covering
        // both root `FileStatsLayout` and shredded `VariantGet` stats nested inside complete
        // `VariantLayout`s!
        if raw_root_layout.is::<FileStats>()
            || layout_has_shredded_file_stats(&root_layout, &filter_cols)?
        {
            let temp_state = Arc::new(
                crate::registry::VortexSharedState::with_preloaded_segments(preloaded.clone()),
            );
            let layout_stats_ev = PrunerLayoutFileStatsEvidence {
                layout: Arc::clone(raw_root_layout),
                row_count: full_rows,
                segment_map: Arc::clone(footer.segment_map()),
                shared_state: temp_state,
                object_id,
                session: session.clone(),
            };
            let file_bounds = layout_stats_ev.zone_bounds();
            for c in conjuncts {
                if let Some(proof) = &c.falsify_proof
                    && let Ok(mask) = EvidenceEvaluator::eval_proof(
                        proof,
                        &layout_stats_ev,
                        &file_bounds,
                        io,
                        &mut exec_ctx,
                    )
                    .await
                    && !mask.is_empty()
                    && mask.value(0)
                {
                    return Ok((Vec::new(), FxHashSet::default()));
                }
            }
        }

        // Fast uniform-zone path: when every referenced column is a top-level `Zoned` layout sharing
        // the same `(zone_len, nzones)`, evaluate proofs directly over cached `PrebuiltZoneStatColumns`
        // in O(1) (`0` Vec clones, `0` boundary sorts, `0` binary searches, `0` scalar builder loops)!
        if let Some((zone_len, nzones, uniform_cols)) = try_collect_uniform_prebuilt_cols(
            &root_layout,
            &filter_cols,
            footer.segment_map(),
            preloaded,
            zone_cache,
            object_id,
            session,
            io,
        )
        .await?
        {
            if uniform_cols.is_empty() || nzones == 0 {
                return Ok((iter::once(0..full_rows).collect(), FxHashSet::default()));
            }
            let uniform_ev = VortexUniformZoneEvidence {
                bounds: ZoneBounds::Fixed {
                    zone_len,
                    row_count: full_rows,
                },
                root_dtype: root_layout.dtype().clone(),
                cols: uniform_cols,
            };
            let (falsified, satisfiable_cols) = evaluate_evidence_conjuncts(
                conjuncts,
                &uniform_ev,
                &uniform_ev.bounds,
                nzones,
                num_fields,
                io,
                &mut exec_ctx,
            );
            let mut surviving: Vec<Range<u64>> = Vec::new();
            for (z, &is_false) in falsified.iter().enumerate() {
                if is_false {
                    continue;
                }
                let start = (z as u64).saturating_mul(zone_len);
                if start >= full_rows {
                    break;
                }
                let end = start.saturating_add(zone_len).min(full_rows);
                push_coalesced_range(&mut surviving, start..end);
            }
            return Ok((surviving, satisfiable_cols));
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
                zone_cache,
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
            return Ok((iter::once(0..full_rows).collect(), FxHashSet::default()));
        }

        split_points.sort_unstable();
        split_points.dedup();

        let spans: Vec<Range<u64>> = split_points
            .windows(2)
            .filter_map(|pair| (pair[0] < pair[1]).then_some(pair[0]..pair[1]))
            .collect();
        if spans.is_empty() {
            return Ok((Vec::new(), FxHashSet::default()));
        }
        let nzones = spans.len();
        let mut col_zones: FxHashMap<FieldId, Vec<Option<ZoneStats>>> = FxHashMap::default();
        for (&col, z_wins) in &col_zone_windows {
            let mut per_span = Vec::with_capacity(nzones);
            for span in &spans {
                let idx = z_wins.partition_point(|(r, _)| r.end <= span.start);
                let found = z_wins
                    .get(idx)
                    .filter(|(r, _)| r.start <= span.start && span.end <= r.end)
                    .map(|(r, zs)| {
                        zs.project_to_subrange(
                            span.end.saturating_sub(span.start),
                            r.end.saturating_sub(r.start),
                        )
                    });
                per_span.push(found);
            }
            col_zones.insert(col, per_span);
        }

        let elem_evidence = VortexElementaryZoneEvidence {
            bounds: ZoneBounds::Ragged(Arc::from(spans.clone())),
            root_dtype: root_layout.dtype().clone(),
            col_zones,
        };
        let (falsified, satisfiable_cols) = evaluate_evidence_conjuncts(
            conjuncts,
            &elem_evidence,
            &elem_evidence.bounds,
            nzones,
            num_fields,
            io,
            &mut exec_ctx,
        );
        let mut surviving: Vec<Range<u64>> = Vec::new();
        for (z, span) in spans.into_iter().enumerate() {
            if !falsified[z] {
                push_coalesced_range(&mut surviving, span);
            }
        }

        Ok((surviving, satisfiable_cols))
    }
}

fn evaluate_evidence_conjuncts(
    conjuncts: &[CompiledConjunct],
    evidence: &dyn EvidenceSource,
    bounds: &ZoneBounds,
    nzones: usize,
    num_fields: usize,
    io: &mut IoCx<'_>,
    exec_ctx: &mut vortex_array::ExecutionCtx,
) -> (Vec<bool>, FxHashSet<FieldId>) {
    let mut falsified = vec![false; nzones];
    for c in conjuncts {
        if let Some(proof) = &c.falsify_proof
            && let Some(Ok(mask)) =
                EvidenceEvaluator::eval_proof_now(proof, evidence, bounds, io, exec_ctx)
        {
            for (z, f_slot) in falsified
                .iter_mut()
                .enumerate()
                .take(nzones.min(mask.len()))
            {
                if mask.value(z) {
                    *f_slot = true;
                }
            }
        }
    }
    let mut satisfiable_cols: FxHashSet<FieldId> = FxHashSet::default();
    if falsified.iter().any(|&f| !f) {
        for c in conjuncts {
            if let Some(proof) = &c.satisfy_proof
                && let Some(Ok(mask)) =
                    EvidenceEvaluator::eval_proof_now(proof, evidence, bounds, io, exec_ctx)
                && (0..nzones.min(mask.len())).any(|z| !falsified[z] && mask.value(z))
            {
                match c.filter_cols.indices() {
                    Some(ids) => satisfiable_cols.extend(ids.iter().copied()),
                    None => satisfiable_cols.extend((0..num_fields).map(FieldId)),
                }
            }
        }
    }
    (falsified, satisfiable_cols)
}

fn push_coalesced_range(surviving: &mut Vec<Range<u64>>, range: Range<u64>) {
    if let Some(last) = surviving.last_mut()
        && last.end == range.start
    {
        last.end = range.end;
    } else {
        surviving.push(range);
    }
}

#[expect(clippy::too_many_arguments)]
async fn collect_field_zone_windows(
    layout: &LayoutRef,
    base_row: u64,
    segment_map: &[SegmentSpec],
    preloaded: &FxHashMap<u32, BufferHandle>,
    zone_cache: Option<&DecodedZoneStatsCache>,
    object_id: ObjectId,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<Option<Vec<(Range<u64>, ZoneStats)>>> {
    let row_count = layout.row_count();
    if row_count == 0 {
        return Ok(Some(Vec::new()));
    }
    if layout.is::<FileStats>() {
        if let Some(child) = layout.slot(0)? {
            return Box::pin(collect_field_zone_windows(
                &child,
                base_row,
                segment_map,
                preloaded,
                zone_cache,
                object_id,
                session,
                io,
            ))
            .await;
        }
        return Ok(None);
    }
    if let Some(zoned) = layout.as_opt::<Zoned>() {
        let Some((slot_idx, zone_len, zone_map_spec)) = finest_readable_zone_map(zoned) else {
            return Ok(None);
        };
        let Some(zones_layout) = layout.slot(slot_idx)? else {
            return Ok(None);
        };
        let Some(stats_vec) = decode_zone_stats_layout(
            &zones_layout,
            layout.dtype(),
            zone_map_spec.aggregate_fns(),
            zone_len,
            row_count,
            segment_map,
            preloaded,
            zone_cache,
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
                    zone_cache,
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

#[expect(clippy::too_many_arguments)]
async fn decode_zone_stats_layout(
    zones_layout: &LayoutRef,
    col_dtype: &DType,
    aggregate_fns: &[AggregateFnRef],
    zone_len: u64,
    row_count: u64,
    segment_map: &[SegmentSpec],
    preloaded: &FxHashMap<u32, BufferHandle>,
    zone_cache: Option<&DecodedZoneStatsCache>,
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
        if let Some(cache) = zone_cache
            && let Some((cached_st, cached_stats)) = cache.get_for_object(object_id, raw_id)
        {
            if !cached_stats.is_empty() {
                return Ok(Some(cached_stats.as_ref().to_vec()));
            }
            let mut exec_ctx = session.create_execution_ctx();
            return extract_zone_stats_from_struct(
                &cached_st,
                col_dtype,
                aggregate_fns,
                &mut exec_ctx,
            )
            .map(Some);
        }
        let Some(handle) =
            resolve_preloaded_or_fetch_segment(raw_id, preloaded, segment_map, object_id, io)
                .await?
        else {
            return Ok(None);
        };

        let nzones = usize::try_from(zones_layout.row_count()).unwrap_or(0);
        if nzones == 0 {
            return Ok(Some(Vec::new()));
        }
        let st = decode_flat_stats_handle(zones_layout, flat, handle, session)?;
        let mut exec_ctx = session.create_execution_ctx();
        let extracted =
            extract_zone_stats_from_struct(&st, col_dtype, aggregate_fns, &mut exec_ctx)?;
        if let Some(cache) = zone_cache {
            let arc_stats: Arc<[ZoneStats]> = Arc::from(extracted.as_slice());
            let prebuilt = Arc::new(build_prebuilt_stat_columns(
                &arc_stats, col_dtype, zone_len, row_count,
            ));
            cache.insert_with_prebuilt_for_object(object_id, raw_id, st, arc_stats, prebuilt);
        }
        return Ok(Some(extracted));
    }

    if let Some(chunked) = zones_layout.as_opt::<Chunked>() {
        let mut all = Vec::new();
        for idx in 0..chunked.nchildren() {
            if let Some(child) = zones_layout.slot(idx)? {
                let Some(mut sub) = Box::pin(decode_zone_stats_layout(
                    &child,
                    col_dtype,
                    aggregate_fns,
                    zone_len,
                    row_count,
                    segment_map,
                    preloaded,
                    zone_cache,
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

#[expect(clippy::too_many_arguments)]
async fn try_collect_uniform_prebuilt_cols(
    root_layout: &LayoutRef,
    filter_cols: &[FieldId],
    segment_map: &[SegmentSpec],
    preloaded: &FxHashMap<u32, BufferHandle>,
    zone_cache: Option<&DecodedZoneStatsCache>,
    object_id: ObjectId,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<UniformPrebuiltResult> {
    let full_rows = root_layout.row_count();
    if full_rows == 0 || !root_layout.dtype().is_struct() {
        return Ok(None);
    }
    let mut common_zl: Option<u64> = None;
    let mut common_nzones: Option<usize> = None;
    let mut cols: FxHashMap<FieldId, UniformPrebuiltEntry> = FxHashMap::default();

    for &col in filter_cols {
        let Some(raw_field_layout) = root_layout.slot(col.0 + 1)? else {
            continue;
        };
        let field_layout = unwrap_file_stats_layout(&raw_field_layout)?;
        let Some(zoned) = field_layout.as_opt::<Zoned>() else {
            return Ok(None);
        };
        let Some((slot_idx, zl, zone_map_spec)) = finest_readable_zone_map(zoned) else {
            return Ok(None);
        };
        let agg_fns = Arc::clone(zone_map_spec.aggregate_fns());
        let Some(zones_layout) = field_layout.slot(slot_idx)? else {
            return Ok(None);
        };
        let Some(flat) = zones_layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        let seg_ids = zones_layout.segment_ids();
        let Some(&seg_id) = seg_ids.first() else {
            return Ok(None);
        };
        let raw_id = *seg_id;
        let expected_nzones = usize::try_from(full_rows.div_ceil(zl)).unwrap_or(0);
        let layout_nzones = usize::try_from(zones_layout.row_count()).unwrap_or(0);
        if layout_nzones == 0 || layout_nzones != expected_nzones {
            return Ok(None);
        }

        let entry = if let Some(cache) = zone_cache
            && let Some((st, _, prebuilt)) = cache.get_full_for_object(object_id, raw_id)
            && prebuilt.col_dtype.as_ref() == Some(field_layout.dtype())
        {
            (st, agg_fns, prebuilt)
        } else {
            let Some(handle) =
                resolve_preloaded_or_fetch_segment(raw_id, preloaded, segment_map, object_id, io)
                    .await?
            else {
                return Ok(None);
            };
            let st = decode_flat_stats_handle(&zones_layout, flat, handle, session)?;
            let mut exec_ctx = session.create_execution_ctx();
            let (z_arc, prebuilt) = if !field_layout.dtype().is_float() {
                let prebuilt = Arc::new(build_prebuilt_from_struct(
                    &st,
                    field_layout.dtype(),
                    &agg_fns,
                    zl,
                    full_rows,
                    &mut exec_ctx,
                )?);
                (Arc::from([]), prebuilt)
            } else {
                let extracted = extract_zone_stats_from_struct(
                    &st,
                    field_layout.dtype(),
                    &agg_fns,
                    &mut exec_ctx,
                )?;
                let z_arc: Arc<[ZoneStats]> = Arc::from(extracted.as_slice());
                let prebuilt = Arc::new(build_prebuilt_stat_columns(
                    &z_arc,
                    field_layout.dtype(),
                    zl,
                    full_rows,
                ));
                (z_arc, prebuilt)
            };
            if let Some(cache) = zone_cache {
                cache.insert_with_prebuilt_for_object(
                    object_id,
                    raw_id,
                    st.clone(),
                    z_arc,
                    Arc::clone(&prebuilt),
                );
            }
            (st, agg_fns, prebuilt)
        };

        if let Some(prev_zl) = common_zl
            && prev_zl != zl
        {
            return Ok(None);
        }
        common_zl = Some(zl);
        common_nzones = Some(layout_nzones);
        cols.insert(col, entry);
    }

    match (common_zl, common_nzones) {
        (Some(zl), Some(nz)) => Ok(Some((zl, nz, cols))),
        _ => Ok(None),
    }
}

#[derive(Debug)]
struct PrunerLayoutFileStatsEvidence {
    layout: LayoutRef,
    row_count: u64,
    segment_map: Arc<[SegmentSpec]>,
    shared_state: Arc<crate::registry::VortexSharedState>,
    object_id: ObjectId,
    session: VortexSession,
}

impl EvidenceSource for PrunerLayoutFileStatsEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        if self.row_count == 0 {
            return Box::pin(async { Ok(None) });
        }
        let Some((path, via_variant_get)) = extract_field_or_variant_path(input) else {
            return Box::pin(async { Ok(None) });
        };
        let input_dtype = input.dtype().clone();
        let agg = agg.clone();
        let stat_dtype = stat_dtype.clone();
        let bounds = self.zone_bounds();
        let scheduler = Arc::clone(io.scheduler());
        Box::pin(async move {
            let scope = scheduler.scope();
            let mut owned_sess = scheduler.session(&scope);
            let mut sub_io = IoCx::new(&scheduler, &mut owned_sess, Some(&scope));
            let Some((agg_stats, field_dtype)) = resolve_layout_field_stats_sans_io(
                &self.layout,
                &path,
                &self.segment_map,
                None,
                Some(&self.shared_state),
                self.object_id,
                &self.session,
                &mut sub_io,
            )
            .await?
            else {
                return Ok(None);
            };
            if via_variant_get
                && input_dtype.with_nullability(Nullability::Nullable)
                    != field_dtype.with_nullability(Nullability::Nullable)
            {
                return Ok(None);
            }
            bind_single_zone_stat_from_aggregates(
                &agg_stats,
                &field_dtype,
                &bounds,
                &agg,
                &stat_dtype,
                None,
            )
        })
    }
}

fn layout_has_shredded_file_stats(
    root_layout: &LayoutRef,
    filter_cols: &[FieldId],
) -> VortexResult<bool> {
    if !root_layout.dtype().is_struct() {
        return Ok(false);
    }
    for &col in filter_cols {
        if let Some(field_layout) = root_layout.slot(col.0 + 1)?
            && field_contains_file_stats(&field_layout, 0)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn field_contains_file_stats(layout: &LayoutRef, depth: usize) -> VortexResult<bool> {
    if depth > 4 {
        return Ok(false);
    }
    let id = layout.encoding_id();
    if id == crate::layout_ids::file_stats() {
        return Ok(true);
    }
    if id == crate::layout_ids::variant() {
        if let Some(shredded) = layout.slot(2)? {
            return field_contains_file_stats(&shredded, depth + 1);
        }
        return Ok(false);
    }
    if let Some(chunked) = layout.as_opt::<Chunked>() {
        for idx in 0..chunked.nchildren().min(4) {
            if let Some(child) = layout.slot(idx)?
                && field_contains_file_stats(&child, depth + 1)?
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}
