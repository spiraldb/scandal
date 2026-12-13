//! Sans-IO `Plan` read collection and leaf-chunk column decoding for `Merge`.

use std::borrow::Cow;
use std::ops::Range;

use vortex_array::arrays::{BoolArray, ChunkedArray, DictArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::kernel::{ProbeKey, SortOrder, ZoneKeySpan};
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::{
    ColMask, FieldId, FieldMask, IoRequest, LeafDecodeContext, Plan, PreloadedDeletes, ReadBuffers,
    RowSet,
};

/// `Plan` inspection, `IoRequest` collection, and direct leaf-chunk decoding for `Merge`.
pub(crate) struct MergePlanIo;

type RunZones<K> = Vec<(Range<u64>, Option<ZoneKeySpan<K>>)>;

impl MergePlanIo {
    fn physical_count(plan: &Plan) -> VortexResult<u64> {
        plan.row_domain()
            .exact_rows()
            .ok_or_else(|| vortex_err!("Merge requires exact physical row counts"))
    }

    /// Validate wrappers without discovering children. Each admitted
    /// window checks its own visibility before any values can win.
    pub(crate) fn check_root(mut plan: &Plan) -> VortexResult<()> {
        loop {
            match plan {
                Plan::WithFileMetadata { data, .. }
                | Plan::Zoned { data, .. }
                | Plan::Indexed { data, .. } => plan = data,
                Plan::Selected { data, restriction } => {
                    restriction.validate(data)?;
                    plan = data;
                }
                Plan::Deleted { data, deletes } => {
                    if matches!(deletes.preloaded(), PreloadedDeletes::Lazy) {
                        vortex_bail!("Merge requires preloaded deletes before resolving winners");
                    }
                    plan = data;
                }
                Plan::Lazy(_) => vortex_bail!("Merge requires an expanded root"),
                _ => return Ok(()),
            }
        }
    }

    pub(crate) fn build_run_zones<K: ProbeKey>(
        plan: &Plan,
        explicit_spans: Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>,
        order: SortOrder,
    ) -> VortexResult<RunZones<K>> {
        let total_rows = Self::physical_count(plan)?;
        if total_rows == 0 {
            return Ok(Vec::new());
        }
        // Metadata is optional. Only a complete partition can replace the run's
        // natural ranges without dropping rows or emitting them twice.
        if let Some(spans) = explicit_spans
            && ZoneKeySpan::covers(&spans, total_rows, order)
        {
            return Ok(spans.into_iter().map(|(r, sp)| (r, Some(sp))).collect());
        }

        // Positional partitions describe access granularity. They don't
        // partition key order. Bind their descriptors only on admission.
        Ok(vec![(0..total_rows, None)])
    }

    pub(crate) fn collect_plan_reads(
        plan: &Plan,
        rows: &RowSet,
        cols: &ColMask,
        include_struct_validity: bool,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        match plan {
            Plan::Leaf(leaf) => leaf.collect_fetches(rows, out),
            Plan::WithFileMetadata { data, .. }
            | Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Selected { data, .. }
            | Plan::Deleted { data, .. } => {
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
                let val_rows = values.dictionary_value_rows()?;
                Self::collect_plan_reads(values, &val_rows, cols, include_struct_validity, out)?;
            }
            Plan::List {
                row_count,
                mapping,
                elements,
                validity,
                ..
            } => {
                // decode_scalar_col_chunks constructs the full list before
                // filtering winners. Its buffers must cover that same domain.
                let all = ColMask::all();
                for column in mapping.columns() {
                    let rows = RowSet::from_range(0..Self::physical_count(column)?);
                    Self::collect_plan_reads(column, &rows, &all, true, out)?;
                }
                if let Some(val_plan) = validity {
                    let full_rows = RowSet::from_range(0..*row_count);
                    Self::collect_plan_reads(val_plan, &full_rows, &all, true, out)?;
                }
                let elem_rows = RowSet::from_range(0..Self::physical_count(elements)?);
                Self::collect_plan_reads(elements, &elem_rows, &all, true, out)?;
            }
            Plan::RowSequence(seq) => {
                for part in seq.selected(rows) {
                    let part = part?;
                    let child = part.materialize(None)?;
                    Self::collect_plan_reads(
                        &child,
                        &part.local_rows,
                        cols,
                        include_struct_validity,
                        out,
                    )?;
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
        if rows.is_empty() {
            return Ok(());
        }
        match plan {
            Plan::Leaf(_) | Plan::Dict { .. } => {
                if let Some(slot) = out_cols.first_mut() {
                    Self::decode_scalar_col_chunks(
                        plan,
                        rows,
                        bufs,
                        canonical_slots,
                        col_cache,
                        slot,
                    )?;
                }
                Ok(())
            }
            Plan::WithFileMetadata { data, .. }
            | Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Selected { data, .. }
            | Plan::Deleted { data, .. } => Self::decode_projected_col_chunks(
                data,
                rows,
                proj_fids,
                col_mask,
                bufs,
                canonical_slots,
                col_cache,
                out_cols,
            ),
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
            Plan::RowSequence(seq) => {
                for part in seq.selected(rows) {
                    let part = part?;
                    // A format cache key is local to its physical partition.
                    col_cache.clear();
                    let child = part.materialize(None)?;
                    Self::decode_projected_col_chunks(
                        &child,
                        &part.local_rows,
                        proj_fids,
                        col_mask,
                        bufs,
                        canonical_slots,
                        col_cache,
                        out_cols,
                    )?;
                }
                Ok(())
            }
            _ => {
                vortex_bail!("Unsupported Plan variant in MergePlanIo::decode_projected_col_chunks")
            }
        }
    }

    /// Vortex field access intersects each child's validity with its parent.
    /// Child chunk boundaries can differ from one field to the next.
    pub(crate) fn comparison_keys<'a>(
        columns: &'a [Vec<ArrayRef>],
        validity: Option<&BoolArray>,
    ) -> VortexResult<Cow<'a, [Vec<ArrayRef>]>> {
        let Some(validity) = validity else {
            return Ok(Cow::Borrowed(columns));
        };
        let mut masked = Vec::with_capacity(columns.len());
        for chunks in columns {
            let mut offset = 0;
            let mut keys = Vec::with_capacity(chunks.len());
            for chunk in chunks {
                let end = offset + chunk.len();
                if end > validity.len() {
                    vortex_bail!("Merge key longer than parent validity");
                }
                keys.push(chunk.clone().mask(validity.slice(offset..end)?)?);
                offset = end;
            }
            if offset != validity.len() {
                vortex_bail!("Merge key shorter than parent validity");
            }
            masked.push(keys);
        }
        Ok(Cow::Owned(masked))
    }

    pub(crate) fn decode_scalar_col_chunks(
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
        canonical_slots: &CanonicalSlots,
        col_cache: &mut ColumnCache,
        out_chunks: &mut Vec<ArrayRef>,
    ) -> VortexResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        match plan {
            Plan::Leaf(leaf) => {
                let mut cx = LeafDecodeContext::new(canonical_slots, col_cache);
                out_chunks.push(leaf.decode(rows, bufs, &mut cx)?);
                Ok(())
            }
            Plan::Selected { .. } | Plan::Deleted { .. } => {
                vortex_bail!("Merge cannot align row restrictions nested inside a column")
            }
            Plan::WithFileMetadata { data, .. }
            | Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. } => Self::decode_scalar_col_chunks(
                data,
                rows,
                bufs,
                canonical_slots,
                col_cache,
                out_chunks,
            ),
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
                let val_rows = values.dictionary_value_rows()?;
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
                mapping,
                elements,
                validity,
                ..
            } => {
                let full_rows = RowSet::from_range(0..*row_count);
                let full_elem_rows = RowSet::from_range(0..Self::physical_count(elements)?);
                let decoded = mapping.try_map(|column| {
                    let mut chunks = Vec::new();
                    Self::decode_scalar_col_chunks(
                        column,
                        &RowSet::from_range(0..Self::physical_count(column)?),
                        bufs,
                        canonical_slots,
                        col_cache,
                        &mut chunks,
                    )?;
                    match chunks.len() {
                        0 => Canonical::try_empty(column.dtype()).map(IntoArray::into_array),
                        1 => Ok(chunks.remove(0)),
                        _ => ChunkedArray::try_new(chunks, column.dtype().clone())
                            .map(IntoArray::into_array),
                    }
                })?;
                let mut elem_chunks = Vec::new();
                Self::decode_scalar_col_chunks(
                    elements,
                    &full_elem_rows,
                    bufs,
                    canonical_slots,
                    col_cache,
                    &mut elem_chunks,
                )?;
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
                let full_list = decoded.assemble(elem_arr, val, &mut exec_ctx)?;
                if let Some(mask) = rows.slice_to_mask(0..*row_count) {
                    if mask.all_true() {
                        out_chunks.push(full_list);
                    } else if !mask.all_false() {
                        out_chunks.push(full_list.filter(mask)?);
                    }
                }
                Ok(())
            }
            Plan::RowSequence(seq) => {
                for part in seq.selected(rows) {
                    let part = part?;
                    // A format cache key is local to its physical partition.
                    col_cache.clear();
                    let child = part.materialize(None)?;
                    Self::decode_scalar_col_chunks(
                        &child,
                        &part.local_rows,
                        bufs,
                        canonical_slots,
                        col_cache,
                        out_chunks,
                    )?;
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
        if rows.is_empty() {
            return Ok(None);
        }
        match plan {
            Plan::WithFileMetadata { data, .. }
            | Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Selected { data, .. }
            | Plan::Deleted { data, .. } => {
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
            Plan::RowSequence(seq) => {
                let mut parts = Vec::new();
                let mut saw_validity = false;
                for part in seq.selected(rows) {
                    let part = part?;
                    // A format cache key is local to its physical partition.
                    col_cache.clear();
                    let child = part.materialize(None)?;
                    if let Some(b) = Self::decode_struct_validity(
                        &child,
                        &part.local_rows,
                        bufs,
                        canonical_slots,
                        col_cache,
                        exec_ctx,
                    )? {
                        saw_validity = true;
                        parts.push(b.into_array());
                    } else {
                        let n = usize::try_from(part.local_rows.len())
                            .map_err(|_| vortex_err!("merge validity exceeds addressable rows"))?;
                        parts.push(
                            BoolArray::new(BitBuffer::new_set(n), Validity::NonNullable)
                                .into_array(),
                        );
                    }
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

#[cfg(test)]
mod tests;
