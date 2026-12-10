//! Sans-IO Vortex `ZonedLayout` zone-span extractor and [`SortedProbe`] opener (`#[cfg(feature = "probe")]`).

use std::ops::Range;
use std::sync::Arc;

use vortex_array::VortexSessionExecute;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::buffer::BufferHandle;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::serde::SerializedArray;
use vortex_array::stats::Stat;
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::{Footer, SegmentSpec};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED, Zoned};
use vortex_session::VortexSession;

use scandal::io::{
    ByteRead, IoScheduler, IoScope, IoSession, ObjectId, Priority, ReadBatch, ReadTarget,
};
use scandal::kernel::{CompositeKeySpec, ProbeKey, RowKey, SortOrder, ZoneKeySpan};
use scandal::plan::{ColMask, FieldId, Plan};
use scandal::probe::sorted::{SortedProbe, SortedProbeOrderMode};

/// Per-zone `(row_range, ZoneKeySpan<K>)` list returned by [`VortexZoneMeta::decode_spans`].
pub type ZoneKeySpanList<K> = Vec<(Range<u64>, ZoneKeySpan<K>)>;

/// Resolved Vortex `ZonedLayout` statistics segment descriptor (`slot(1)`) without an active `ReadBatch`,
/// scoped to `[base_row .. base_row + row_count)`.
#[derive(Clone, Debug)]
pub struct VortexZoneMetaSpec {
    pub target: ReadTarget,
    pub base_row: u64,
    pub zone_len: u64,
    pub row_count: u64,
    pub stats_layout: LayoutRef,
    pub session: VortexSession,
}

/// Pending sans-IO fetch of a Vortex column's `ZonedLayout` auxiliary stats segment (`slot(1)`).
#[derive(Debug)]
pub struct VortexZoneMetaFetch {
    pub batch: ReadBatch,
    pub zone_len: u64,
    pub row_count: u64,
    pub stats_layout: LayoutRef,
    pub session: VortexSession,
}

/// Sans-IO helper extracting `Vec<(Range<u64>, ZoneKeySpan<K>)>` for `key_col` from a Vortex `Footer`.
pub struct VortexSemiJoinZones;

impl VortexSemiJoinZones {
    /// Resolves all `ZonedLayout` stats segment descriptors covering `key_col` (`0..row_count`),
    /// supporting both a single top-level `ZonedLayout` and a `ChunkedLayout` of per-group
    /// `ZonedLayout` children (`Ok(None)` if `key_col` is not fully covered by `ZonedLayout`s).
    pub fn resolve_specs(
        footer: &Footer,
        key_col: FieldId,
        object_id: ObjectId,
        session: &VortexSession,
    ) -> VortexResult<Option<Vec<VortexZoneMetaSpec>>> {
        let unwrapped_root = crate::stats::unwrap_file_stats_layout(footer.layout())?;
        let root = &unwrapped_root;
        let row_count = root.row_count();
        if row_count == 0 {
            return Ok(None);
        }
        let field_layout = if root.dtype().is_struct() {
            let Some(fl) = root.slot(key_col.0 + 1)? else {
                return Ok(None);
            };
            fl
        } else if key_col.0 == 0 {
            Arc::clone(root)
        } else {
            return Ok(None);
        };

        let mut out = Vec::new();
        if !collect_zoned_specs_recursive(
            &field_layout,
            0,
            footer.segment_map(),
            object_id,
            session,
            &mut out,
        )? || out.is_empty()
        {
            return Ok(None);
        }
        let covered: u64 = out.iter().map(|s| s.row_count).sum();
        if covered != row_count {
            return Ok(None);
        }
        Ok(Some(out))
    }

    /// Resolves the `ReadTarget` and decode metadata for `key_col`'s single top-level `ZonedLayout`
    /// stats segment without submitting I/O (`Ok(None)` if `key_col` is unzoned or multi-group).
    pub fn resolve_spec(
        footer: &Footer,
        key_col: FieldId,
        object_id: ObjectId,
        session: &VortexSession,
    ) -> VortexResult<Option<VortexZoneMetaSpec>> {
        let Some(mut specs) = Self::resolve_specs(footer, key_col, object_id, session)? else {
            return Ok(None);
        };
        if specs.len() == 1 {
            Ok(specs.pop())
        } else {
            Ok(None)
        }
    }

    /// Initiates a 0-syscall `Priority::Pioneer` fetch of `key_col`'s `ZonedLayout` stats segment
    /// (or returns `Ok(None)` if the column is not wrapped in `ZonedLayout`).
    #[allow(clippy::too_many_arguments)]
    pub fn start_load(
        footer: &Footer,
        key_col: FieldId,
        object_id: ObjectId,
        session: &VortexSession,
        scheduler: &IoScheduler,
        io_session: &mut IoSession,
        io_scope: &IoScope,
    ) -> VortexResult<Option<VortexZoneMetaFetch>> {
        let Some(spec) = Self::resolve_spec(footer, key_col, object_id, session)? else {
            return Ok(None);
        };
        let mut builder = scandal::io::ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(spec.target);
        let batch = io_session.submit_batch(builder, Priority::Pioneer);
        scheduler.flush(io_session, Some(io_scope));

        Ok(Some(VortexZoneMetaFetch {
            batch,
            zone_len: spec.zone_len,
            row_count: spec.row_count,
            stats_layout: spec.stats_layout,
            session: spec.session,
        }))
    }

    /// Decodes a completed `VortexZoneMetaFetch` buffer into per-zone `(Range<u64>, ZoneKeySpan<K>)`s
    /// normalized into `order` (`span.min <= span.max` in `order`).
    pub fn decode_spans<K: ProbeKey>(
        meta: &VortexZoneMetaFetch,
        handle: BufferHandle,
        order: SortOrder,
    ) -> VortexResult<Option<ZoneKeySpanList<K>>> {
        Self::decode_spans_from_spec::<K>(
            0,
            meta.zone_len,
            meta.row_count,
            &meta.stats_layout,
            &meta.session,
            handle,
            order,
        )
    }

    /// Decodes a completed [`VortexZoneMetaSpec`] buffer into per-zone `(Range<u64>, ZoneKeySpan<K>)`s.
    pub fn decode_spec<K: ProbeKey>(
        spec: &VortexZoneMetaSpec,
        handle: BufferHandle,
        order: SortOrder,
    ) -> VortexResult<Option<ZoneKeySpanList<K>>> {
        Self::decode_spans_from_spec::<K>(
            spec.base_row,
            spec.zone_len,
            spec.row_count,
            &spec.stats_layout,
            &spec.session,
            handle,
            order,
        )
    }

    /// Decodes raw leading-column `(Range<u64>, ZoneKeySpan<Scalar>)` bounds from `spec` without
    /// converting to a typed `ProbeKey`, then encodes conservative `vortex-row` leading-prefix
    /// [`ZoneKeySpan<RowKey>`] bounds for `key_spec`!
    ///
    /// Note on `ZonedLayout` truncated string/binary bounds (`BoundedMin` / `BoundedMax`):
    /// - `BoundedMin` stores `min <= actual_min` and `BoundedMax` stores `max >= actual_max`
    ///   (widening the interval conservatively!).
    /// - Under `Ascending`, `encode(min) <= encode(actual_min)` and `encode(max) >= encode(actual_max)`.
    /// - Under `Descending`, `vortex-row` bit-inverts the varlen payload bytes, so `encode(max) <= encode(actual_max)`
    ///   and `encode(min) >= encode(actual_min)` — again widening `[encode(max), encode(min)]`
    ///   conservatively (`encode_leading_zone_spans` normalizes `min_rk <= max_rk`)!
    /// - Therefore `BoundedMin`/`BoundedMax` NEVER cause an unsafe `PassthroughZone` or false
    ///   `ZoneGallop` skip!
    pub fn decode_composite_leading_spec(
        spec: &VortexZoneMetaSpec,
        handle: BufferHandle,
        key_spec: &CompositeKeySpec,
    ) -> VortexResult<Option<ZoneKeySpanList<RowKey>>> {
        let Some(raw_scalars) = Self::decode_raw_scalar_spans(
            spec.base_row,
            spec.zone_len,
            spec.row_count,
            &spec.stats_layout,
            &spec.session,
            handle,
        )?
        else {
            return Ok(None);
        };
        let mut ctx = spec.session.create_execution_ctx();
        let encoded = key_spec.encode_leading_zone_spans(&raw_scalars, &mut ctx)?;
        Ok(Some(encoded))
    }

    fn decode_raw_scalar_spans(
        base_row: u64,
        zone_len: u64,
        row_count: u64,
        stats_layout: &LayoutRef,
        session: &VortexSession,
        handle: BufferHandle,
    ) -> VortexResult<Option<ZoneKeySpanList<Scalar>>> {
        let Some(flat) = stats_layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        let nzones = usize::try_from(stats_layout.row_count()).unwrap_or(0);
        if nzones == 0 {
            return Ok(Some(Vec::new()));
        }
        let parts = match flat.array_tree() {
            Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
            None => SerializedArray::try_from(handle)?,
        };
        let arr = parts.decode(stats_layout.dtype(), nzones, flat.array_ctx(), session)?;
        let mut ctx = session.create_execution_ctx();
        let st = arr.execute::<StructArray>(&mut ctx)?;

        let min_col = canon_stat_col(&st, Stat::Min, &mut ctx)?;
        let max_col = canon_stat_col(&st, Stat::Max, &mut ctx)?;
        let nc_col = canon_stat_col(&st, Stat::NullCount, &mut ctx)?;
        let min_trunc_col = canon_named_col(&st, MIN_IS_TRUNCATED, &mut ctx)?;
        let max_trunc_col = canon_named_col(&st, MAX_IS_TRUNCATED, &mut ctx)?;

        let (Some(min_c), Some(max_c)) = (min_col, max_col) else {
            return Ok(None);
        };

        let mut out = Vec::with_capacity(nzones);
        for z in 0..nzones {
            let z_u64 = u64::try_from(z).unwrap_or(0);
            let start = z_u64.saturating_mul(zone_len);
            if start >= row_count {
                break;
            }
            let end = start.saturating_add(zone_len).min(row_count);
            let zone_rows = end - start;

            let null_count = match nc_col.as_ref() {
                Some(c) => scalar_u64(&c.execute_scalar(z, &mut ctx)?).unwrap_or(0),
                None => 0,
            };
            let global_range = (base_row + start)..(base_row + end);
            if null_count >= zone_rows {
                out.push((global_range, ZoneKeySpan::NullOnly));
                continue;
            }

            let min_trunc = match min_trunc_col.as_ref() {
                Some(c) => c
                    .execute_scalar(z, &mut ctx)?
                    .as_bool_opt()
                    .and_then(|b| b.value())
                    .unwrap_or(false),
                None => false,
            };
            let max_trunc = match max_trunc_col.as_ref() {
                Some(c) => c
                    .execute_scalar(z, &mut ctx)?
                    .as_bool_opt()
                    .and_then(|b| b.value())
                    .unwrap_or(false),
                None => false,
            };

            let Some((min_s, min_is_bounded)) =
                unwrap_bounded_stat_scalar(min_c.execute_scalar(z, &mut ctx)?)
            else {
                return Ok(None);
            };
            let Some((max_s, max_is_bounded)) =
                unwrap_bounded_stat_scalar(max_c.execute_scalar(z, &mut ctx)?)
            else {
                return Ok(None);
            };
            if (!min_is_bounded && min_trunc) || (!max_is_bounded && max_trunc) {
                return Ok(None);
            }

            out.push((
                global_range,
                ZoneKeySpan::Bounded {
                    min: min_s,
                    max: max_s,
                    has_nulls: null_count > 0,
                },
            ));
        }
        Ok(Some(out))
    }

    fn decode_spans_from_spec<K: ProbeKey>(
        base_row: u64,
        zone_len: u64,
        row_count: u64,
        stats_layout: &LayoutRef,
        session: &VortexSession,
        handle: BufferHandle,
        order: SortOrder,
    ) -> VortexResult<Option<ZoneKeySpanList<K>>> {
        let Some(flat) = stats_layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        let nzones = usize::try_from(stats_layout.row_count()).unwrap_or(0);
        if nzones == 0 {
            return Ok(Some(Vec::new()));
        }
        let parts = match flat.array_tree() {
            Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
            None => SerializedArray::try_from(handle)?,
        };
        let arr = parts.decode(stats_layout.dtype(), nzones, flat.array_ctx(), session)?;
        let mut ctx = session.create_execution_ctx();
        let st = arr.execute::<StructArray>(&mut ctx)?;

        let min_col = canon_stat_col(&st, Stat::Min, &mut ctx)?;
        let max_col = canon_stat_col(&st, Stat::Max, &mut ctx)?;
        let nc_col = canon_stat_col(&st, Stat::NullCount, &mut ctx)?;
        let min_trunc_col = canon_named_col(&st, MIN_IS_TRUNCATED, &mut ctx)?;
        let max_trunc_col = canon_named_col(&st, MAX_IS_TRUNCATED, &mut ctx)?;

        let (Some(min_c), Some(max_c)) = (min_col, max_col) else {
            return Ok(None);
        };

        let mut out = Vec::with_capacity(nzones);
        for z in 0..nzones {
            let z_u64 = u64::try_from(z).unwrap_or(0);
            let start = z_u64.saturating_mul(zone_len);
            if start >= row_count {
                break;
            }
            let end = start.saturating_add(zone_len).min(row_count);
            let zone_rows = end - start;

            let null_count = match nc_col.as_ref() {
                Some(c) => scalar_u64(&c.execute_scalar(z, &mut ctx)?).unwrap_or(0),
                None => 0,
            };
            let global_range = (base_row + start)..(base_row + end);
            if null_count >= zone_rows {
                out.push((global_range, ZoneKeySpan::NullOnly));
                continue;
            }

            let min_trunc = match min_trunc_col.as_ref() {
                Some(c) => c
                    .execute_scalar(z, &mut ctx)?
                    .as_bool_opt()
                    .and_then(|b| b.value())
                    .unwrap_or(false),
                None => false,
            };
            let max_trunc = match max_trunc_col.as_ref() {
                Some(c) => c
                    .execute_scalar(z, &mut ctx)?
                    .as_bool_opt()
                    .and_then(|b| b.value())
                    .unwrap_or(false),
                None => false,
            };

            let Some((min_s, min_is_bounded)) =
                unwrap_bounded_stat_scalar(min_c.execute_scalar(z, &mut ctx)?)
            else {
                return Ok(None);
            };
            let Some((max_s, max_is_bounded)) =
                unwrap_bounded_stat_scalar(max_c.execute_scalar(z, &mut ctx)?)
            else {
                return Ok(None);
            };
            if (!min_is_bounded && min_trunc) || (!max_is_bounded && max_trunc) {
                return Ok(None);
            }

            let (Some(mut min_k), Some(mut max_k)) =
                (K::from_scalar(&min_s), K::from_scalar(&max_s))
            else {
                vortex_bail!(
                    "SortedProbe ProbeKey type incompatible with Vortex zone stat scalars ({min_s:?}..={max_s:?})"
                );
            };
            if min_k.cmp_order(&max_k, order).is_gt() {
                std::mem::swap(&mut min_k, &mut max_k);
            }
            out.push((
                global_range,
                ZoneKeySpan::Bounded {
                    min: min_k,
                    max: max_k,
                    has_nulls: null_count > 0,
                },
            ));
        }
        Ok(Some(out))
    }
}

fn collect_zoned_specs_recursive(
    layout: &LayoutRef,
    base_row: u64,
    segment_map: &[SegmentSpec],
    object_id: ObjectId,
    session: &VortexSession,
    out: &mut Vec<VortexZoneMetaSpec>,
) -> VortexResult<bool> {
    let row_count = layout.row_count();
    if row_count == 0 {
        return Ok(true);
    }
    let unwrapped = crate::stats::unwrap_file_stats_layout(layout)?;
    let layout = &unwrapped;
    if let Some(zoned) = layout.as_opt::<Zoned>() {
        let Some((slot_idx, zone_len, _)) = crate::stats::finest_readable_zone_map(zoned) else {
            return Ok(false);
        };
        let Some(stats_layout) = layout.slot(slot_idx)? else {
            return Ok(false);
        };
        if stats_layout.as_opt::<Flat>().is_none() {
            return Ok(false);
        }
        let seg_ids = stats_layout.segment_ids();
        let Some(&seg_id) = seg_ids.first() else {
            return Ok(false);
        };
        let seg_idx = usize::try_from(*seg_id).unwrap_or(usize::MAX);
        let Some(spec) = segment_map.get(seg_idx) else {
            return Ok(false);
        };
        let target = ReadTarget::new(
            object_id,
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        );
        out.push(VortexZoneMetaSpec {
            target,
            base_row,
            zone_len,
            row_count,
            stats_layout,
            session: session.clone(),
        });
        return Ok(true);
    }
    if let Some(chunked) = layout.as_opt::<Chunked>() {
        let mut cur = base_row;
        for idx in 0..chunked.nchildren() {
            let c_len = chunked.child_row_count(idx);
            if c_len > 0 {
                let Some(child) = layout.slot(idx)? else {
                    return Ok(false);
                };
                if !collect_zoned_specs_recursive(
                    &child,
                    cur,
                    segment_map,
                    object_id,
                    session,
                    out,
                )? {
                    return Ok(false);
                }
            }
            cur = cur.saturating_add(c_len);
        }
        return Ok(true);
    }
    Ok(false)
}

/// Extension trait opening a [`SortedProbe<K>`] (`SemiJoin<K>`) over a sorted Vortex file (`Footer` + lowered `Plan`).
pub trait VortexSortedProbeExt<K: ProbeKey>: Sized {
    /// Opens a `SortedProbe` over a sorted Vortex file, queuing its `ZonedLayout` auxiliary stats
    /// segment onto `scheduler` (`Priority::Pioneer`) before probing begins.
    #[allow(clippy::too_many_arguments)]
    fn open_vortex(
        footer: &Footer,
        plan: Arc<Plan>,
        object_id: ObjectId,
        session: &VortexSession,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self>;

    /// Alias for [`Self::open_vortex`].
    #[allow(clippy::too_many_arguments)]
    fn open_vortex_file(
        footer: &Footer,
        plan: Arc<Plan>,
        object_id: ObjectId,
        session: &VortexSession,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        Self::open_vortex(
            footer, plan, object_id, session, key_col, proj_cols, order, order_mode, scheduler,
        )
    }
}

impl<K: ProbeKey + 'static> VortexSortedProbeExt<K> for SortedProbe<K> {
    fn open_vortex(
        footer: &Footer,
        plan: Arc<Plan>,
        object_id: ObjectId,
        session: &VortexSession,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        let probe = SortedProbe::open(plan, key_col, proj_cols, order, order_mode, scheduler);
        let Some(spec) = VortexSemiJoinZones::resolve_spec(footer, key_col, object_id, session)?
        else {
            return Ok(probe);
        };
        let target = spec.target;
        Ok(probe.with_pending_zone_fetch(
            target,
            Box::new(move |handle, ord| VortexSemiJoinZones::decode_spec::<K>(&spec, handle, ord)),
        ))
    }
}

/// Extension trait opening a [`SortedProbe<RowKey>`] over a sorted Vortex file ordered by a
/// multi-column (or complex-type) [`CompositeKeySpec`] powered by `vortex-row`!
pub trait VortexCompositeSortedProbeExt: Sized {
    /// Opens a `SortedProbe<RowKey>` over a sorted Vortex file ordered by `key_spec`, queuing
    /// leading-column `ZonedLayout` statistics onto `scheduler` (`Priority::Pioneer`) for $O(\log Z)$
    /// `ZoneGallop` zone skipping.
    #[allow(clippy::too_many_arguments)]
    fn open_vortex_composite(
        footer: &Footer,
        plan: Arc<Plan>,
        object_id: ObjectId,
        session: &VortexSession,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self>;
}

impl VortexCompositeSortedProbeExt for SortedProbe<RowKey> {
    fn open_vortex_composite(
        footer: &Footer,
        plan: Arc<Plan>,
        object_id: ObjectId,
        session: &VortexSession,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        let leading_col = key_spec.leading().field;
        let probe =
            SortedProbe::open_composite(plan, key_spec.clone(), proj_cols, order_mode, scheduler);
        let Some(spec) =
            VortexSemiJoinZones::resolve_spec(footer, leading_col, object_id, session)?
        else {
            return Ok(probe);
        };
        let target = spec.target;
        Ok(probe.with_pending_zone_fetch(
            target,
            Box::new(move |handle, _ord| {
                VortexSemiJoinZones::decode_composite_leading_spec(&spec, handle, &key_spec)
            }),
        ))
    }
}

fn canon_stat_col(
    st: &StructArray,
    stat: Stat,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let (prefix_a, prefix_b) = match stat {
        Stat::Min => ("vortex.min", "vortex.bounded_min"),
        Stat::Max => ("vortex.max", "vortex.bounded_max"),
        Stat::NullCount => ("vortex.null_count", "vortex.null_count"),
        _ => ("", ""),
    };
    let col = stat
        .aggregate_fn()
        .and_then(|f| st.unmasked_field_by_name_opt(f.to_string()))
        .or_else(|| st.unmasked_field_by_name_opt(stat.name()))
        .or_else(|| {
            if prefix_a.is_empty() {
                return None;
            }
            let sf = st.struct_fields();
            for idx in 0..sf.nfields() {
                if sf.field_name(idx).is_some_and(|n| {
                    let s = n.as_ref();
                    s.starts_with(prefix_a) || s.starts_with(prefix_b)
                }) {
                    return Some(st.unmasked_field(idx));
                }
            }
            None
        });
    match col {
        Some(c) => c
            .clone()
            .execute::<Canonical>(ctx)
            .map(|can| Some(can.into_array())),
        None => Ok(None),
    }
}

fn canon_named_col(
    st: &StructArray,
    name: &str,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    match st.unmasked_field_by_name_opt(name) {
        Some(c) => c
            .clone()
            .execute::<Canonical>(ctx)
            .map(|can| Some(can.into_array())),
        None => Ok(None),
    }
}

fn unwrap_bounded_stat_scalar(
    s: vortex_array::scalar::Scalar,
) -> Option<(vortex_array::scalar::Scalar, bool)> {
    if s.is_null() {
        return None;
    }
    if let Some(st) = s.as_struct_opt() {
        if let Some(unknown_f) = st.field_by_idx(1)
            && unknown_f.as_bool_opt().and_then(|b| b.value()) == Some(true)
        {
            return None;
        }
        let bound_f = st.field_by_idx(0)?;
        return (!bound_f.is_null()).then_some((bound_f, true));
    }
    Some((s, false))
}

fn scalar_u64(s: &vortex_array::scalar::Scalar) -> Option<u64> {
    match s.as_primitive_opt()?.pvalue()? {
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
