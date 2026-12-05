//! Intra-file Vortex `ZonedLayout` wrapper enabling mid-scan [`scandal::host::DynamicFilter`] zone pruning.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use bytes::Bytes;
use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::buffer::BufferHandle;
use vortex_array::scalar::Scalar;
use vortex_array::serde::SerializedArray;
use vortex_array::stats::Stat;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_file::Footer;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED, Zoned};
use vortex_layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex_session::VortexSession;

use scandal::compile::ZoneStats;
use scandal::host::DynamicValue;
use scandal::io::ObjectId;
use scandal::plan::{
    AggRequest, EvidenceSource, FieldId, FieldMaskOps, IoCx, Plan, ZoneBounds, ZoneMask,
};
use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::expr::BoundExpression;

use crate::{VortexLowerCx, VortexLowererRegistry, VortexSharedState};

#[derive(Debug)]
struct UnreachableSegSource;

impl SegmentSource for UnreachableSegSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        Box::pin(async move {
            vortex_error::vortex_bail!("Unreachable SegmentSource request for {id:?}")
        })
    }
}

#[derive(Clone, Debug)]
struct SingleVortexZoneStats {
    rows: u64,
    cols: Arc<FxHashMap<FieldId, (Option<Scalar>, Option<Scalar>)>>,
}

impl EvidenceSource for SingleVortexZoneStats {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.rows.max(1),
            row_count: self.rows,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        if self.rows == 0
            || !FieldMaskOps::pure_field_path(input).is_some_and(|fp| fp.parts().len() <= 1)
        {
            return Box::pin(async { Ok(None) });
        }
        let Some(col_id) = FieldMaskOps::top_field_id(input) else {
            return Box::pin(async { Ok(None) });
        };
        let Some((lo, hi)) = self.cols.get(&col_id) else {
            return Box::pin(async { Ok(None) });
        };
        let zs = ZoneStats {
            min: lo.as_ref().map(ZoneStats::widen_min_zero),
            max: hi.as_ref().map(ZoneStats::widen_max_zero),
            null_count: None,
            nan_count: (!input.dtype().is_float()).then_some(0),
            is_exact: lo.is_some() && hi.is_some(),
        };
        let bounds = self.zone_bounds();
        let res = ZoneStats::bind_stat_array(&[Some(zs)], &bounds, input.dtype(), agg, stat_dtype);
        Box::pin(async move { res })
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let is_live = live_zones.live.first().copied().unwrap_or(false);
        let rows = self.rows;
        let partial = if !is_live {
            None
        } else if req.is_row_count() {
            Some(Scalar::primitive(rows, Nullability::NonNullable))
        } else if req.func.is::<Min>() {
            req.top_field_id()
                .and_then(|col| self.cols.get(&col))
                .and_then(|(lo, _)| lo.clone())
                .map(Scalar::into_nullable)
        } else if req.func.is::<Max>() {
            req.top_field_id()
                .and_then(|col| self.cols.get(&col))
                .and_then(|(_, hi)| hi.clone())
                .map(Scalar::into_nullable)
        } else {
            None
        };
        Box::pin(async move { Ok(vec![partial]) })
    }
}

/// Lowers a Vortex file (`Footer` + raw file `Bytes` or tail-cached segments) into a `Plan::Concat`
/// of per-zone `Plan::Indexed` children so mid-scan [`scandal::host::DynamicFilter`] pushdown prunes
/// remaining intra-file Vortex zones in 0 leaf I/O.
pub struct VortexDynamicZones;

impl VortexDynamicZones {
    /// Builds a zone-partitioned Vortex `Plan` whose `Plan::Indexed` children expose exact per-zone
    /// `(Min, Max)` summaries for `indexed_cols` directly from the `ZonedLayout` stats segments.
    pub fn build_zoned_plan(
        footer: &Footer,
        file_bytes: &Bytes,
        object_id: ObjectId,
        session: &VortexSession,
        indexed_cols: &[FieldId],
    ) -> VortexResult<Arc<Plan>> {
        let root = footer.layout();
        let total_rows = root.row_count();
        let registry = VortexLowererRegistry::with_builtins();
        let shared_state = Arc::new(VortexSharedState::new());
        let segments: Arc<dyn SegmentSource> = Arc::new(UnreachableSegSource);
        let next_share_id = Arc::new(AtomicU64::new(1));
        let base_cx = VortexLowerCx::new(
            &registry,
            segments,
            Arc::clone(footer.segment_map()),
            session,
            object_id,
            next_share_id,
        )
        .with_target_morsel_rows(None)
        .with_window_and_state(None, shared_state);

        if total_rows == 0 {
            return registry.lower(root, &base_cx);
        }

        // Decode `ZonedLayout` statistics tables for requested `indexed_cols`.
        let mut finest_zone_len: Option<u64> = None;
        let mut decoded_cols: Vec<(FieldId, u64, Vec<(Option<Scalar>, Option<Scalar>)>)> =
            Vec::new();

        for &col in indexed_cols {
            let field_layout = if root.dtype().is_struct() {
                let Some(fl) = root.slot(col.0 + 1)? else {
                    continue;
                };
                fl
            } else if col.0 == 0 {
                Arc::clone(root)
            } else {
                continue;
            };
            let Some(zl) = field_layout
                .as_opt::<Zoned>()
                .map(|z| u64::try_from(z.zone_len()).unwrap_or(0))
                .filter(|&zl| zl > 0)
            else {
                continue;
            };
            let Some(stats_layout) = field_layout.slot(1)? else {
                continue;
            };
            let Some(flat) = stats_layout.as_opt::<Flat>() else {
                continue;
            };
            let seg_ids = stats_layout.segment_ids();
            let Some(&seg_id) = seg_ids.first() else {
                continue;
            };
            let seg_idx = usize::try_from(*seg_id).unwrap_or(usize::MAX);
            let Some(spec) = footer.segment_map().get(seg_idx) else {
                continue;
            };
            let start = usize::try_from(spec.offset).unwrap_or(usize::MAX);
            let end = start.saturating_add(usize::try_from(spec.length).unwrap_or(0));
            if end > file_bytes.len() {
                continue;
            };
            let handle = BufferHandle::new_host(ByteBuffer::from(file_bytes.slice(start..end)));
            let nzones = usize::try_from(stats_layout.row_count()).unwrap_or(0);
            if nzones == 0 {
                continue;
            }
            let parts = match flat.array_tree() {
                Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
                None => SerializedArray::try_from(handle)?,
            };
            let arr = parts.decode(stats_layout.dtype(), nzones, flat.array_ctx(), session)?;
            let mut ctx = session.create_execution_ctx();
            let st = arr.execute::<StructArray>(&mut ctx)?;

            let min_c = canon_stat_col(&st, Stat::Min, &mut ctx)?;
            let max_c = canon_stat_col(&st, Stat::Max, &mut ctx)?;
            let min_trunc_c = canon_named_col(&st, MIN_IS_TRUNCATED, &mut ctx)?;
            let max_trunc_c = canon_named_col(&st, MAX_IS_TRUNCATED, &mut ctx)?;

            let mut bounds_vec = Vec::with_capacity(nzones);
            for z in 0..nzones {
                let min_trunc = min_trunc_c
                    .as_ref()
                    .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                    .and_then(|s| s.as_bool_opt()?.value())
                    .unwrap_or(false);
                let max_trunc = max_trunc_c
                    .as_ref()
                    .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                    .and_then(|s| s.as_bool_opt()?.value())
                    .unwrap_or(false);
                let lo = if min_trunc {
                    None
                } else {
                    min_c
                        .as_ref()
                        .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                        .filter(|s| !s.is_null())
                };
                let hi = if max_trunc {
                    None
                } else {
                    max_c
                        .as_ref()
                        .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                        .filter(|s| !s.is_null())
                };
                bounds_vec.push((lo, hi));
            }
            finest_zone_len = Some(finest_zone_len.map_or(zl, |cur| cur.min(zl)));
            decoded_cols.push((col, zl, bounds_vec));
        }

        let Some(zone_len) = finest_zone_len else {
            return registry.lower(root, &base_cx);
        };

        let mut children = Vec::new();
        let mut pos = 0_u64;
        while pos < total_rows {
            let end = (pos + zone_len).min(total_rows);
            let win: Range<u64> = pos..end;
            let mut col_map = FxHashMap::default();
            for &(col, col_zl, ref bounds_vec) in &decoded_cols {
                let start_z = usize::try_from(pos / col_zl).unwrap_or(usize::MAX);
                let end_z = usize::try_from((end - 1) / col_zl).unwrap_or(usize::MAX);
                if let Some(pair) = union_zone_bounds(bounds_vec, start_z, end_z) {
                    col_map.insert(col, pair);
                }
            }
            let child_data = base_cx.with_row_window(Some(win)).lower(root)?;
            let zoned_child = Arc::new(Plan::Indexed {
                data: child_data,
                evidence: Arc::new(SingleVortexZoneStats {
                    rows: end - pos,
                    cols: Arc::new(col_map),
                }),
            });
            children.push(zoned_child);
            pos = end;
        }

        if children.len() == 1
            && let Some(only) = children.pop()
        {
            return Ok(only);
        }
        Ok(Arc::new(Plan::Concat {
            row_count: total_rows,
            dtype: root.dtype().clone(),
            children,
        }))
    }
}

fn union_zone_bounds(
    bounds_vec: &[(Option<Scalar>, Option<Scalar>)],
    start_z: usize,
    end_z: usize,
) -> Option<(Option<Scalar>, Option<Scalar>)> {
    if start_z > end_z || end_z >= bounds_vec.len() {
        return None;
    }
    if start_z == end_z {
        return bounds_vec.get(start_z).cloned();
    }
    let mut acc_lo: Option<(Scalar, DynamicValue)> = None;
    let mut acc_hi: Option<(Scalar, DynamicValue)> = None;
    let mut all_have_lo = true;
    let mut all_have_hi = true;

    for (lo_opt, hi_opt) in &bounds_vec[start_z..=end_z] {
        match lo_opt
            .as_ref()
            .and_then(|s| DynamicValue::from_scalar(s).map(|dv| (s, dv)))
        {
            Some((sc, dv)) => {
                acc_lo = Some(match acc_lo {
                    None => (sc.clone(), dv),
                    Some((cur_sc, cur_dv)) => {
                        if dv.partial_cmp_value(&cur_dv) == Some(std::cmp::Ordering::Less) {
                            (sc.clone(), dv)
                        } else {
                            (cur_sc, cur_dv)
                        }
                    }
                });
            }
            None => all_have_lo = false,
        }
        match hi_opt
            .as_ref()
            .and_then(|s| DynamicValue::from_scalar(s).map(|dv| (s, dv)))
        {
            Some((sc, dv)) => {
                acc_hi = Some(match acc_hi {
                    None => (sc.clone(), dv),
                    Some((cur_sc, cur_dv)) => {
                        if dv.partial_cmp_value(&cur_dv) == Some(std::cmp::Ordering::Greater) {
                            (sc.clone(), dv)
                        } else {
                            (cur_sc, cur_dv)
                        }
                    }
                });
            }
            None => all_have_hi = false,
        }
    }

    Some((
        if all_have_lo {
            acc_lo.map(|(s, _)| s)
        } else {
            None
        },
        if all_have_hi {
            acc_hi.map(|(s, _)| s)
        } else {
            None
        },
    ))
}

fn canon_stat_col(
    st: &StructArray,
    stat: Stat,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Option<vortex_array::ArrayRef>> {
    let field = stat
        .aggregate_fn()
        .and_then(|f| st.unmasked_field_by_name_opt(&f.to_string()))
        .or_else(|| st.unmasked_field_by_name_opt(stat.name()));
    match field {
        Some(c) => c
            .clone()
            .execute::<vortex_array::Canonical>(ctx)
            .map(|can| Some(vortex_array::IntoArray::into_array(can))),
        None => Ok(None),
    }
}

fn canon_named_col(
    st: &StructArray,
    name: &str,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Option<vortex_array::ArrayRef>> {
    match st.unmasked_field_by_name_opt(name) {
        Some(c) => c
            .clone()
            .execute::<vortex_array::Canonical>(ctx)
            .map(|can| Some(vortex_array::IntoArray::into_array(can))),
        None => Ok(None),
    }
}
