//! Sans-IO `Plan` read collection and leaf-chunk column decoding for `Merge`.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::{BoolArray, ChunkedArray, DictArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBuffer;
use vortex_error::{VortexResult, vortex_bail};

use crate::kernel::ZoneKeySpan;
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::{
    ColMask, EvalCx, FieldId, FieldMask, IoRequest, Plan, PreloadedDeletes, ReadBuffers, RowSet,
};

/// `Plan` inspection, `IoRequest` collection, and direct leaf-chunk decoding for `Merge`.
pub(crate) struct MergePlanIo;

impl MergePlanIo {
    pub(crate) fn plan_dtype(plan: &Plan) -> Option<&DType> {
        match plan {
            Plan::Leaf(leaf) => Some(leaf.dtype()),
            Plan::Struct { fields, .. } => Some(fields.dtype()),
            Plan::Concat(children) => Some(children.dtype()),
            Plan::Dict { dtype, .. } => Some(dtype),
            Plan::Sequence(seq) => Some(seq.dtype()),
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => Self::plan_dtype(data),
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

    pub(crate) fn extract_preloaded_deletes(plan: &Plan) -> VortexResult<RowSet> {
        let total = plan.row_count();
        if total == 0 {
            return Ok(RowSet::empty());
        }
        let full = RowSet::from_range(0..total);
        let surv = Self::surviving_preloaded_rows(plan, 0..total)?;
        Ok(full.difference(&surv))
    }

    fn surviving_preloaded_rows(plan: &Plan, domain: Range<u64>) -> VortexResult<RowSet> {
        Ok(match plan {
            Plan::Indexed { data, .. } => Self::surviving_preloaded_rows(data, domain)?,
            Plan::Deleted { data, deletes } => {
                let inner = Self::surviving_preloaded_rows(data, domain)?;
                match deletes.preloaded() {
                    PreloadedDeletes::Excluded(mask) => inner.difference(mask),
                    PreloadedDeletes::Included(keep) => inner.intersect(keep),
                    PreloadedDeletes::Lazy => {
                        vortex_bail!("Merge requires preloaded deletes before resolving winners")
                    }
                }
            }
            Plan::Sequence(seq) => {
                let mut out = Vec::new();
                for i in 0..seq.region_count() {
                    let cr = seq.child_row_range(i);
                    let len = cr.end.saturating_sub(cr.start);
                    if len == 0 {
                        continue;
                    }
                    let child = seq.materialize(i, None)?;
                    if child.is_proven_empty() {
                        continue;
                    }
                    if child.row_domain().exact_count() != Some(len) {
                        vortex_bail!("Merge child {i} does not cover its declared row span");
                    }
                    let c_surv = Self::surviving_preloaded_rows(&child, 0..len)?;
                    for r in c_surv.to_runs_vec() {
                        out.push((r.start + cr.start)..(r.end + cr.start));
                    }
                }
                RowSet::from_ranges(out)
            }
            Plan::Concat(children) => {
                let mut out = Vec::new();
                let mut off = 0u64;
                for child in children {
                    let len = child.row_count();
                    if len > 0 {
                        let c_surv = Self::surviving_preloaded_rows(child, 0..len)?;
                        for r in c_surv.to_runs_vec() {
                            out.push((r.start + off)..(r.end + off));
                        }
                        off = off.saturating_add(len);
                    }
                }
                RowSet::from_ranges(out)
            }
            _ => RowSet::from_range(domain),
        })
    }

    pub(crate) fn build_run_zones<K: Clone>(
        plan: &Arc<Plan>,
        explicit_spans: Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>,
    ) -> Vec<(Range<u64>, Option<ZoneKeySpan<K>>)> {
        let total_rows = plan.row_count();
        if total_rows == 0 {
            return Vec::new();
        }
        // Metadata is optional. Only a complete partition can replace the run's
        // natural ranges without dropping rows or emitting them twice.
        if let Some(spans) = explicit_spans
            && spans.iter().try_fold(0, |next, (r, _)| {
                (r.start == next && r.start < r.end).then_some(r.end)
            }) == Some(total_rows)
        {
            return spans.into_iter().map(|(r, sp)| (r, Some(sp))).collect();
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
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::collect_natural_ranges(data, base, out);
            }
            Plan::Sequence(seq) => {
                for i in 0..seq.region_count() {
                    let cr = seq.child_row_range(i);
                    if cr.end > cr.start {
                        out.push(base.saturating_add(cr.start)..base.saturating_add(cr.end));
                    }
                }
            }
            Plan::Concat(children) => {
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
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::collect_plan_reads(data, rows, cols, include_struct_validity, out)?;
            }
            Plan::Struct { fields, .. } => {
                let all = ColMask::all();
                if include_struct_validity && let Some(val_plan) = fields.validity()? {
                    Self::collect_plan_reads(&val_plan, rows, &all, true, out)?;
                }
                let masks = cols.to_field_masks(fields.dtype());
                for (_, child) in fields.fields(&masks)? {
                    Self::collect_plan_reads(&child, rows, &all, true, out)?;
                }
            }
            Plan::Dict { codes, values, .. } => {
                Self::collect_plan_reads(codes, rows, cols, include_struct_validity, out)?;
                let val_rows = RowSet::from_range(0..values.row_count());
                Self::collect_plan_reads(values, &val_rows, cols, include_struct_validity, out)?;
            }
            Plan::List {
                offsets,
                elements,
                validity,
                ..
            } => {
                let all = ColMask::all();
                let off_rows = if let Some(b) = rows.bounds() {
                    RowSet::from_range(b.start..b.end.saturating_add(1).min(offsets.row_count()))
                } else {
                    RowSet::empty()
                };
                Self::collect_plan_reads(offsets, &off_rows, &all, true, out)?;
                if let Some(val_plan) = validity {
                    Self::collect_plan_reads(val_plan, rows, &all, true, out)?;
                }
                let elem_rows = RowSet::from_range(0..elements.row_count());
                Self::collect_plan_reads(elements, &elem_rows, &all, true, out)?;
            }
            Plan::Sequence(seq) => {
                let start_idx = seq
                    .child_index_at_row(bounds.start)
                    .unwrap_or(seq.region_count());
                for i in start_idx..seq.region_count() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let local = rows.intersect(&RowSet::from_range(cr.clone()));
                    if !local.is_empty() {
                        let shifted = Self::shift_row_set_left(&local, cr.start);
                        let child = seq.materialize(i, None)?;
                        Self::collect_plan_reads(
                            &child,
                            &shifted,
                            cols,
                            include_struct_validity,
                            out,
                        )?;
                    }
                }
            }
            Plan::Concat(children) => {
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
    #[expect(clippy::too_many_arguments)]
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
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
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
                let masks = col_mask.to_field_masks(fields.dtype());
                let projected = fields.fields(&masks)?;
                for (idx, child) in projected {
                    if let Some(pos) = proj_fids.iter().position(|f| f.0 == idx) {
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
            Plan::Sequence(seq) => {
                let start_idx = seq
                    .child_index_at_row(bounds.start)
                    .unwrap_or(seq.region_count());
                for i in start_idx..seq.region_count() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let local = rows.intersect(&RowSet::from_range(cr.clone()));
                    if !local.is_empty() {
                        let shifted = Self::shift_row_set_left(&local, cr.start);
                        let child = seq.materialize(i, None)?;
                        Self::decode_projected_col_chunks(
                            &child,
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
                Ok(())
            }
            Plan::Concat(children) => {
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
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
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
            Plan::Struct { fields, .. } => {
                let Some(sf) = fields.dtype().as_struct_fields_opt() else {
                    vortex_bail!("Nested Plan::Struct missing StructFields");
                };
                let all_masks = [FieldMask::All];
                let field_plans = fields.fields(&all_masks)?;
                let mut col_arrays = Vec::with_capacity(field_plans.len());
                let mut names = Vec::with_capacity(field_plans.len());
                for (f_idx, f_plan) in field_plans {
                    let mut sub_chunks = Vec::new();
                    Self::decode_scalar_col_chunks(
                        &f_plan,
                        rows,
                        bufs,
                        canonical_slots,
                        col_cache,
                        &mut sub_chunks,
                    )?;
                    let f_dt = sf
                        .field_by_index(f_idx)
                        .unwrap_or_else(|| f_plan.dtype().clone());
                    let arr = if sub_chunks.is_empty() {
                        Canonical::try_empty(&f_dt)?.into_array()
                    } else if sub_chunks.len() == 1 {
                        sub_chunks.remove(0)
                    } else {
                        ChunkedArray::try_new(sub_chunks, f_dt)?.into_array()
                    };
                    names.push(
                        sf.field_name(f_idx)
                            .cloned()
                            .unwrap_or_else(|| format!("c_{f_idx}").into()),
                    );
                    col_arrays.push(arr);
                }
                let out_len = usize::try_from(rows.len()).unwrap_or(0);
                let validity = if fields.dtype().is_nullable() {
                    let mut exec_ctx =
                        ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
                    match Self::decode_struct_validity(
                        plan,
                        rows,
                        bufs,
                        canonical_slots,
                        col_cache,
                        &mut exec_ctx,
                    )? {
                        Some(b) => Validity::Array(b.into_array()),
                        None => Validity::AllValid,
                    }
                } else {
                    Validity::NonNullable
                };
                let fnames: FieldNames = names.into_iter().collect();
                out_chunks.push(
                    StructArray::try_new(fnames, col_arrays, out_len, validity)?.into_array(),
                );
                Ok(())
            }
            Plan::List {
                row_count,
                offsets,
                elements,
                validity,
                ..
            } => {
                let full_rows = RowSet::from_range(0..*row_count);
                let full_off_rows = RowSet::from_range(0..offsets.row_count());
                let full_elem_rows = RowSet::from_range(0..elements.row_count());
                let mut off_chunks = Vec::new();
                Self::decode_scalar_col_chunks(
                    offsets,
                    &full_off_rows,
                    bufs,
                    canonical_slots,
                    col_cache,
                    &mut off_chunks,
                )?;
                let mut elem_chunks = Vec::new();
                Self::decode_scalar_col_chunks(
                    elements,
                    &full_elem_rows,
                    bufs,
                    canonical_slots,
                    col_cache,
                    &mut elem_chunks,
                )?;
                let off_arr = if off_chunks.len() == 1 {
                    off_chunks.remove(0)
                } else {
                    ChunkedArray::try_new(off_chunks, offsets.dtype().clone())?.into_array()
                };
                let elem_arr = if elem_chunks.is_empty() {
                    Canonical::try_empty(elements.dtype())?.into_array()
                } else if elem_chunks.len() == 1 {
                    elem_chunks.remove(0)
                } else {
                    ChunkedArray::try_new(elem_chunks, elements.dtype().clone())?.into_array()
                };
                let val = match validity {
                    Some(vp) => {
                        let mut v_chunks = Vec::new();
                        Self::decode_scalar_col_chunks(
                            vp,
                            &full_rows,
                            bufs,
                            canonical_slots,
                            col_cache,
                            &mut v_chunks,
                        )?;
                        let va = if v_chunks.len() == 1 {
                            v_chunks.remove(0)
                        } else {
                            ChunkedArray::try_new(v_chunks, vp.dtype().clone())?.into_array()
                        };
                        Validity::Array(va)
                    }
                    None if plan.dtype().is_nullable() => Validity::AllValid,
                    None => Validity::NonNullable,
                };
                let mut exec_ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
                let full_list = vortex_array::arrays::ListArray::try_new(
                    elem_arr,
                    off_arr,
                    val,
                    &mut exec_ctx,
                )?
                .into_array();
                if let Some(mask) = rows.slice_to_mask(0..*row_count) {
                    if mask.all_true() {
                        out_chunks.push(full_list);
                    } else if !mask.all_false() {
                        out_chunks.push(full_list.filter(mask)?);
                    }
                }
                Ok(())
            }
            Plan::Sequence(seq) => {
                let start_idx = seq
                    .child_index_at_row(bounds.start)
                    .unwrap_or(seq.region_count());
                for i in start_idx..seq.region_count() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let local = rows.intersect(&RowSet::from_range(cr.clone()));
                    if !local.is_empty() {
                        let shifted = Self::shift_row_set_left(&local, cr.start);
                        let child = seq.materialize(i, None)?;
                        Self::decode_scalar_col_chunks(
                            &child,
                            &shifted,
                            bufs,
                            canonical_slots,
                            col_cache,
                            out_chunks,
                        )?;
                    }
                }
                Ok(())
            }
            Plan::Concat(children) => {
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
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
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
            Plan::Sequence(seq) => {
                let mut parts = Vec::new();
                let mut saw_validity = false;
                let start_idx = seq
                    .child_index_at_row(bounds.start)
                    .unwrap_or(seq.region_count());
                for i in start_idx..seq.region_count() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let local = rows.intersect(&RowSet::from_range(cr.clone()));
                    if !local.is_empty() {
                        let shifted = Self::shift_row_set_left(&local, cr.start);
                        let child = seq.materialize(i, None)?;
                        if let Some(b) = Self::decode_struct_validity(
                            &child,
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
                                BoolArray::from_iter(std::iter::repeat_n(true, n)).into_array(),
                            );
                        }
                    }
                }
                if !saw_validity || parts.is_empty() {
                    return Ok(None);
                }
                let arr = if parts.len() == 1 {
                    parts.remove(0)
                } else {
                    let dt = parts[0].dtype().clone();
                    ChunkedArray::try_new(parts, dt)?.into_array()
                };
                Ok(Some(arr.execute::<BoolArray>(exec_ctx)?))
            }
            Plan::Concat(children) => {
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
}
