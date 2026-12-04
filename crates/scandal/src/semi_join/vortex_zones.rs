//! Sans-IO Vortex `ZonedLayout` zone-span extractor for `SemiJoin` (`#[cfg(feature = "vortex")]`).

use std::ops::Range;

use vortex_array::VortexSessionExecute;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::buffer::BufferHandle;
use vortex_array::scalar::PValue;
use vortex_array::serde::SerializedArray;
use vortex_array::stats::Stat;
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::{Footer, SegmentSpec};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED, Zoned};
use vortex_session::VortexSession;

use crate::io::{
    ByteRead, IoScheduler, IoScope, IoSession, ObjectId, Priority, ReadBatch, ReadBatchBuilder,
    ReadTarget,
};
use crate::kernel::{SortOrder, ZoneKeySpan};
use crate::plan::FieldId;

use super::key_stream::ProbeKey;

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
        let root = footer.layout();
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
            root.clone()
        } else {
            return Ok(None);
        };

        let Some(zone_len) = field_layout
            .as_opt::<Zoned>()
            .map(|z| u64::try_from(z.zone_len()).unwrap_or(0))
            .filter(|&zl| zl > 0)
        else {
            return Ok(None);
        };
        let Some(stats_layout) = field_layout.slot(1)? else {
            return Ok(None);
        };
        if stats_layout.as_opt::<Flat>().is_none() {
            return Ok(None);
        }
        let seg_ids = stats_layout.segment_ids();
        let Some(&seg_id) = seg_ids.first() else {
            return Ok(None);
        };
        let seg_idx = usize::try_from(*seg_id).unwrap_or(usize::MAX);
        let Some(spec): Option<&SegmentSpec> = footer.segment_map().get(seg_idx) else {
            return Ok(None);
        };

        let target = ReadTarget::new(
            object_id,
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        );
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(target);
        let batch = io_session.submit_batch(builder, Priority::Pioneer);
        scheduler.flush(io_session, Some(io_scope));

        Ok(Some(VortexZoneMetaFetch {
            batch,
            zone_len,
            row_count,
            stats_layout,
            session: session.clone(),
        }))
    }

    /// Decodes a completed `VortexZoneMetaFetch` buffer into per-zone `(Range<u64>, ZoneKeySpan<K>)`s
    /// normalized into `order` (`span.min <= span.max` in `order`).
    pub fn decode_spans<K: ProbeKey>(
        meta: &VortexZoneMetaFetch,
        handle: BufferHandle,
        order: SortOrder,
    ) -> VortexResult<Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>> {
        let Some(flat) = meta.stats_layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        let nzones = usize::try_from(meta.stats_layout.row_count()).unwrap_or(0);
        if nzones == 0 {
            return Ok(Some(Vec::new()));
        }
        let parts = match flat.array_tree() {
            Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
            None => SerializedArray::try_from(handle)?,
        };
        let arr = parts.decode(
            meta.stats_layout.dtype(),
            nzones,
            flat.array_ctx(),
            &meta.session,
        )?;
        let mut ctx = meta.session.create_execution_ctx();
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
            let start = z_u64.saturating_mul(meta.zone_len);
            if start >= meta.row_count {
                break;
            }
            let end = start.saturating_add(meta.zone_len).min(meta.row_count);
            let zone_rows = end - start;

            let null_count = match nc_col.as_ref() {
                Some(c) => scalar_u64(&c.execute_scalar(z, &mut ctx)?).unwrap_or(0),
                None => 0,
            };
            if null_count >= zone_rows {
                out.push((start..end, ZoneKeySpan::NullOnly));
                continue;
            }

            // If string bounds were truncated without an exact upper bound, fall back safely
            // rather than risking a false-negative zone skip (`R10`).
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
                    "SemiJoin ProbeKey type incompatible with Vortex zone stat scalars ({min_s:?}..={max_s:?})"
                );
            };
            // Vortex `Stat::Min`/`Stat::Max` are natural ascending bounds; normalize so `min <= max`
            // in `order` (`Direction::Descending` swaps `(min_k, max_k)`!).
            if min_k.cmp_order(&max_k, order).is_gt() {
                std::mem::swap(&mut min_k, &mut max_k);
            }
            out.push((
                start..end,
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
        .and_then(|f| st.unmasked_field_by_name_opt(&f.to_string()))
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
        // `BoundedMax` / `BoundedMin` state struct `{ bound: T, unknown: bool }`.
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
