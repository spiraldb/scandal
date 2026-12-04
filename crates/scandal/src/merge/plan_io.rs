//! Sans-IO `Plan` read collection, leaf-chunk column decoding, and Vortex `ZonedLayout` metadata preparation.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::{BoolArray, ChunkedArray, DictArray};
#[cfg(feature = "vortex")]
use vortex_array::dtype::FieldPath;
use vortex_array::dtype::{DType, Nullability};
#[cfg(feature = "vortex")]
use vortex_array::scalar::PValue;
#[cfg(feature = "vortex")]
use vortex_array::stats::{Precision, Stat};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BitBuffer;
use vortex_error::{VortexResult, vortex_bail};
#[cfg(feature = "vortex")]
use vortex_layout::layouts::flat::Flat;
#[cfg(feature = "vortex")]
use vortex_layout::layouts::zoned::Zoned;

#[cfg(feature = "vortex")]
use crate::io::{
    ByteRead, IoScheduler, IoScope, IoSession, ObjectId, Priority, ReadBatchBuilder, ReadTarget,
};
use crate::kernel::ZoneKeySpan;
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::{ColMask, EvalCx, FieldId, IoRequest, Plan, ReadBuffers, RowSet};
#[cfg(feature = "vortex")]
use crate::semi_join::vortex_zones::VortexZoneMetaFetch;

/// `Plan` inspection, `IoRequest` collection, and direct leaf-chunk decoding for `Merge`.
pub(crate) struct MergePlanIo;

impl MergePlanIo {
    pub(crate) fn plan_dtype(plan: &Plan) -> Option<&DType> {
        match plan {
            Plan::Leaf(leaf) => Some(leaf.dtype()),
            Plan::Struct { fields, .. } => Some(fields.dtype()),
            Plan::Concat { dtype, .. } => Some(dtype),
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => Self::plan_dtype(data),
            Plan::Dict { values, .. } => Self::plan_dtype(values),
            _ => None,
        }
    }

    pub(crate) fn shift_row_set_left(rows: &RowSet, offset: u64) -> RowSet {
        if offset == 0 {
            return rows.clone();
        }
        match rows {
            RowSet::Empty => RowSet::Empty,
            RowSet::Range(r) => RowSet::from_range((r.start - offset)..(r.end - offset)),
            RowSet::Bitmap { base, mask } => RowSet::from_mask(base - offset, mask.clone()),
            _ => {
                let runs: Vec<Range<u64>> = rows
                    .to_runs_vec()
                    .into_iter()
                    .map(|r| (r.start - offset)..(r.end - offset))
                    .collect();
                RowSet::from_sorted_disjoint_runs(runs)
            }
        }
    }

    pub(crate) fn build_run_zones<K: Clone>(
        plan: &Arc<Plan>,
        explicit_spans: Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>,
    ) -> Vec<(Range<u64>, Option<ZoneKeySpan<K>>)> {
        let total_rows = plan.row_count();
        if total_rows == 0 {
            return Vec::new();
        }
        if let Some(spans) = explicit_spans
            && !spans.is_empty()
        {
            return spans
                .into_iter()
                .filter(|(r, _)| r.start < r.end)
                .map(|(r, sp)| (r, Some(sp)))
                .collect();
        }

        let mut ranges = Vec::new();
        Self::collect_natural_ranges(plan, 0, &mut ranges);
        if ranges.is_empty() {
            vec![(0..total_rows, None)]
        } else {
            ranges.into_iter().map(|r| (r, None)).collect()
        }
    }

    fn collect_natural_ranges(plan: &Plan, base: u64, out: &mut Vec<Range<u64>>) {
        match plan {
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => {
                Self::collect_natural_ranges(data, base, out);
            }
            Plan::Concat { children, .. } => {
                let mut cur = base;
                for c in children {
                    let len = c.row_count();
                    if len > 0 {
                        out.push(cur..cur + len);
                        cur += len;
                    }
                }
            }
            _ => {
                let len = plan.row_count();
                if len > 0 {
                    out.push(base..base + len);
                }
            }
        }
    }

    pub(crate) fn collect_plan_reads(
        plan: &Plan,
        rows: &RowSet,
        cols: &ColMask,
        include_struct_validity: bool,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        let Some(bounds) = rows.bounds() else {
            return Ok(());
        };
        match plan {
            Plan::Leaf(leaf) => leaf.reads(rows, out),
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => {
                Self::collect_plan_reads(data, rows, cols, include_struct_validity, out)?;
            }
            Plan::Struct { fields, .. } => {
                let all = ColMask::all();
                if include_struct_validity && let Some(val_plan) = fields.validity()? {
                    Self::collect_plan_reads(&val_plan, rows, &all, true, out)?;
                }
                for (_, child) in fields.fields(cols)? {
                    Self::collect_plan_reads(&child, rows, &all, true, out)?;
                }
            }
            Plan::Dict { codes, values, .. } => {
                Self::collect_plan_reads(codes, rows, cols, include_struct_validity, out)?;
                let val_rows = RowSet::from_range(0..values.row_count());
                Self::collect_plan_reads(values, &val_rows, cols, include_struct_validity, out)?;
            }
            Plan::Concat { children, .. } => {
                let mut offset = 0u64;
                for child in children {
                    if offset >= bounds.end {
                        break;
                    }
                    let c_len = child.row_count();
                    let end = offset.saturating_add(c_len);
                    if end > bounds.start {
                        let local = rows.intersect(&RowSet::from_range(offset..end));
                        if !local.is_empty() {
                            let shifted = Self::shift_row_set_left(&local, offset);
                            Self::collect_plan_reads(
                                child,
                                &shifted,
                                cols,
                                include_struct_validity,
                                out,
                            )?;
                        }
                    }
                    offset = end;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Decodes leaf chunks for a list of projected columns `proj_fids` directly into `out_cols`
    /// (`out_cols[i]` = chunks for `proj_fids[i]`), completely skipping intermediate `StructArray`
    /// and `ChunkedArray` construction and `swizzle_struct` transpositions!
    pub(crate) fn decode_projected_col_chunks(
        plan: &Plan,
        rows: &RowSet,
        proj_fids: &[FieldId],
        col_mask: &ColMask,
        bufs: &ReadBuffers,
        canonical_slots: &CanonicalSlots,
        col_cache: &mut ColumnCache,
        out_cols: &mut [Vec<ArrayRef>],
    ) -> VortexResult<()> {
        let Some(bounds) = rows.bounds() else {
            return Ok(());
        };
        match plan {
            Plan::Leaf(leaf) => {
                let mut cx = EvalCx::new(canonical_slots, col_cache);
                let arr = leaf.decode(rows, bufs, &mut cx)?;
                if let Some(slot) = out_cols.first_mut() {
                    slot.push(arr);
                }
                Ok(())
            }
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => {
                Self::decode_projected_col_chunks(
                    data,
                    rows,
                    proj_fids,
                    col_mask,
                    bufs,
                    canonical_slots,
                    col_cache,
                    out_cols,
                )
            }
            Plan::Struct { fields, .. } => {
                let projected = fields.fields(col_mask)?;
                for (id, child) in projected {
                    if let Some(pos) = proj_fids.iter().position(|&f| f == id) {
                        Self::decode_scalar_col_chunks(
                            &child,
                            rows,
                            bufs,
                            canonical_slots,
                            col_cache,
                            &mut out_cols[pos],
                        )?;
                    }
                }
                Ok(())
            }
            Plan::Dict { codes, values, .. } => {
                let mut code_chunks = Vec::new();
                Self::decode_scalar_col_chunks(
                    codes,
                    rows,
                    bufs,
                    canonical_slots,
                    col_cache,
                    &mut code_chunks,
                )?;
                let val_rows = RowSet::from_range(0..values.row_count());
                let mut val_chunks = Vec::new();
                Self::decode_scalar_col_chunks(
                    values,
                    &val_rows,
                    bufs,
                    canonical_slots,
                    col_cache,
                    &mut val_chunks,
                )?;
                if !code_chunks.is_empty() && !val_chunks.is_empty() {
                    let c_arr = if code_chunks.len() == 1 {
                        code_chunks.remove(0)
                    } else {
                        let dt = code_chunks[0].dtype().clone();
                        ChunkedArray::try_new(code_chunks, dt)?.into_array()
                    };
                    let v_arr = if val_chunks.len() == 1 {
                        val_chunks.remove(0)
                    } else {
                        let dt = val_chunks[0].dtype().clone();
                        ChunkedArray::try_new(val_chunks, dt)?.into_array()
                    };
                    if let Some(slot) = out_cols.first_mut() {
                        slot.push(DictArray::try_new(c_arr, v_arr)?.into_array());
                    }
                }
                Ok(())
            }
            Plan::Concat { children, .. } => {
                let mut offset = 0u64;
                for child in children {
                    if offset >= bounds.end {
                        break;
                    }
                    let c_len = child.row_count();
                    let end = offset.saturating_add(c_len);
                    if end > bounds.start {
                        let local = rows.intersect(&RowSet::from_range(offset..end));
                        if !local.is_empty() {
                            let shifted = Self::shift_row_set_left(&local, offset);
                            Self::decode_projected_col_chunks(
                                child,
                                &shifted,
                                proj_fids,
                                col_mask,
                                bufs,
                                canonical_slots,
                                col_cache,
                                out_cols,
                            )?;
                        }
                    }
                    offset = end;
                }
                Ok(())
            }
            _ => {
                vortex_bail!("Unsupported Plan variant in MergePlanIo::decode_projected_col_chunks")
            }
        }
    }

    pub(crate) fn decode_scalar_col_chunks(
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
        canonical_slots: &CanonicalSlots,
        col_cache: &mut ColumnCache,
        out_chunks: &mut Vec<ArrayRef>,
    ) -> VortexResult<()> {
        let Some(bounds) = rows.bounds() else {
            return Ok(());
        };
        match plan {
            Plan::Leaf(leaf) => {
                let mut cx = EvalCx::new(canonical_slots, col_cache);
                out_chunks.push(leaf.decode(rows, bufs, &mut cx)?);
                Ok(())
            }
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => {
                Self::decode_scalar_col_chunks(
                    data,
                    rows,
                    bufs,
                    canonical_slots,
                    col_cache,
                    out_chunks,
                )
            }
            Plan::Dict { codes, values, .. } => {
                let mut code_chunks = Vec::new();
                Self::decode_scalar_col_chunks(
                    codes,
                    rows,
                    bufs,
                    canonical_slots,
                    col_cache,
                    &mut code_chunks,
                )?;
                let val_rows = RowSet::from_range(0..values.row_count());
                let mut val_chunks = Vec::new();
                Self::decode_scalar_col_chunks(
                    values,
                    &val_rows,
                    bufs,
                    canonical_slots,
                    col_cache,
                    &mut val_chunks,
                )?;
                if !code_chunks.is_empty() && !val_chunks.is_empty() {
                    let c_arr = if code_chunks.len() == 1 {
                        code_chunks.remove(0)
                    } else {
                        let dt = code_chunks[0].dtype().clone();
                        ChunkedArray::try_new(code_chunks, dt)?.into_array()
                    };
                    let v_arr = if val_chunks.len() == 1 {
                        val_chunks.remove(0)
                    } else {
                        let dt = val_chunks[0].dtype().clone();
                        ChunkedArray::try_new(val_chunks, dt)?.into_array()
                    };
                    out_chunks.push(DictArray::try_new(c_arr, v_arr)?.into_array());
                }
                Ok(())
            }
            Plan::Concat { children, .. } => {
                let mut offset = 0u64;
                for child in children {
                    if offset >= bounds.end {
                        break;
                    }
                    let c_len = child.row_count();
                    let end = offset.saturating_add(c_len);
                    if end > bounds.start {
                        let local = rows.intersect(&RowSet::from_range(offset..end));
                        if !local.is_empty() {
                            let shifted = Self::shift_row_set_left(&local, offset);
                            Self::decode_scalar_col_chunks(
                                child,
                                &shifted,
                                bufs,
                                canonical_slots,
                                col_cache,
                                out_chunks,
                            )?;
                        }
                    }
                    offset = end;
                }
                Ok(())
            }
            _ => vortex_bail!("Unsupported Plan variant in MergePlanIo::decode_scalar_col_chunks"),
        }
    }

    pub(crate) fn decode_struct_validity(
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
        canonical_slots: &CanonicalSlots,
        col_cache: &mut ColumnCache,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<BoolArray>> {
        let Some(bounds) = rows.bounds() else {
            return Ok(None);
        };
        match plan {
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => {
                Self::decode_struct_validity(data, rows, bufs, canonical_slots, col_cache, exec_ctx)
            }
            Plan::Struct { fields, .. } => {
                let Some(val_plan) = fields.validity()? else {
                    return Ok(None);
                };
                let mut chunks = Vec::new();
                Self::decode_scalar_col_chunks(
                    &val_plan,
                    rows,
                    bufs,
                    canonical_slots,
                    col_cache,
                    &mut chunks,
                )?;
                if chunks.is_empty() {
                    return Ok(None);
                }
                let arr = if chunks.len() == 1 {
                    chunks.remove(0)
                } else {
                    let dt = chunks[0].dtype().clone();
                    ChunkedArray::try_new(chunks, dt)?.into_array()
                };
                Ok(Some(arr.execute::<BoolArray>(exec_ctx)?))
            }
            Plan::Concat { children, .. } => {
                let mut parts = Vec::new();
                let mut offset = 0u64;
                let mut saw_validity = false;
                for child in children {
                    if offset >= bounds.end {
                        break;
                    }
                    let c_len = child.row_count();
                    let end = offset.saturating_add(c_len);
                    if end > bounds.start {
                        let local = rows.intersect(&RowSet::from_range(offset..end));
                        if !local.is_empty() {
                            let shifted = Self::shift_row_set_left(&local, offset);
                            if let Some(b) = Self::decode_struct_validity(
                                child,
                                &shifted,
                                bufs,
                                canonical_slots,
                                col_cache,
                                exec_ctx,
                            )? {
                                saw_validity = true;
                                parts.push(b.into_array());
                            } else {
                                let n = usize::try_from(shifted.len()).unwrap_or(0);
                                parts.push(
                                    BoolArray::new(BitBuffer::new_set(n), Validity::NonNullable)
                                        .into_array(),
                                );
                            }
                        }
                    }
                    offset = end;
                }
                if !saw_validity || parts.is_empty() {
                    return Ok(None);
                }
                let combined = if parts.len() == 1 {
                    parts.remove(0)
                } else {
                    ChunkedArray::try_new(parts, DType::Bool(Nullability::NonNullable))?
                        .into_array()
                };
                Ok(Some(combined.execute::<BoolArray>(exec_ctx)?))
            }
            _ => Ok(None),
        }
    }

    /// Prepares a `VortexZoneMetaFetch` + `ReadTarget` for a sorted Vortex file's sort-key `ZonedLayout`,
    /// enforcing soundness (`R10`) on nullable sort keys when per-zone `null_count` is omitted.
    #[cfg(feature = "vortex")]
    pub(crate) fn prepare_vortex_zone_target(
        footer: &vortex_file::Footer,
        key_col: FieldId,
        object_id: ObjectId,
        session: &vortex_session::VortexSession,
        scheduler: &IoScheduler,
        io_session: &mut IoSession,
        io_scope: &IoScope,
    ) -> VortexResult<Option<(VortexZoneMetaFetch, ReadTarget, bool)>> {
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
        let Some(spec) = footer.segment_map().get(seg_idx) else {
            return Ok(None);
        };

        let has_zone_nc_col = stats_layout
            .dtype()
            .as_struct_fields_opt()
            .is_some_and(|sf| {
                (0..sf.nfields()).any(|i| {
                    sf.field_name(i).is_some_and(|n| {
                        let s = n.as_ref();
                        s == Stat::NullCount.name() || s.contains("null_count")
                    })
                })
            });
        let file_proven_zero_nulls = if !field_layout.dtype().is_nullable() {
            true
        } else if let Some(fs) = footer.statistics() {
            let fpath = if let Some(sf) = root.dtype().as_struct_fields_opt()
                && let Some(fname) = sf.field_name(key_col.0)
            {
                Some(FieldPath::from_name(fname.clone()))
            } else if key_col.0 == 0 {
                Some(FieldPath::root())
            } else {
                None
            };
            fpath
                .and_then(|p| fs.get_by_path(&p))
                .zip(Stat::NullCount.aggregate_fn())
                .is_some_and(|((agg_st, _), nc_fn)| match agg_st.get(&nc_fn) {
                    Precision::Exact(sc) => sc
                        .as_primitive_opt()
                        .and_then(|ps| ps.pvalue())
                        .is_some_and(|pv| {
                            matches!(
                                pv,
                                PValue::U64(0) | PValue::U32(0) | PValue::I64(0) | PValue::I32(0)
                            )
                        }),
                    _ => false,
                })
        } else {
            false
        };
        let force_has_nulls =
            field_layout.dtype().is_nullable() && !has_zone_nc_col && !file_proven_zero_nulls;

        let target = ReadTarget::new(
            object_id,
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        );
        let dummy_batch =
            io_session.submit_batch(ReadBatchBuilder::with_capacity(0), Priority::Pioneer);
        let _ = (scheduler, io_scope);
        Ok(Some((
            VortexZoneMetaFetch {
                batch: dummy_batch,
                zone_len,
                row_count,
                stats_layout,
                session: session.clone(),
            },
            target,
            force_has_nulls,
        )))
    }
}
