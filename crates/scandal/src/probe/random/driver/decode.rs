//! Tiered `IoRequest` collection, and projected/selected column decoding for [`Probe`].

use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, DictArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_error::{VortexResult, vortex_bail};

use crate::budget::{CacheTier, PinnedKind};
use crate::io::{IoIntent, IoRequest, IoRequestId, Priority};
use crate::plan::{
    ColMask, EvalCx, FieldId, FieldMaskOps, FieldTable, IoCx, Plan, ReadBuffers, RowSet,
};

use super::{CachedProjStruct, Probe};

impl Probe {
    pub(super) fn ensure_chunk_proj_cached(&mut self, fi: usize, ci: usize) -> VortexResult<()> {
        if self.files[fi].chunks[ci].cached_proj_struct.is_some() {
            return Ok(());
        }
        let chunk = &self.files[fi].chunks[ci];
        if let Some(fields) = unwrap_top_struct(&chunk.plan) {
            let masks = self.proj_cols.to_field_masks(fields.dtype());
            let projected = fields.fields(&masks)?;
            let mut names = Vec::with_capacity(projected.len());
            let mut field_plans = Vec::with_capacity(projected.len());
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in projected {
                let name = sf_opt
                    .and_then(|sf| sf.field_name(idx).cloned())
                    .unwrap_or_else(|| format!("c_{idx}").into());
                names.push(name);
                field_plans.push(child);
            }
            let validity_plan = fields.validity()?;
            let is_nullable = fields.dtype().is_nullable();
            let field_names: FieldNames = names.into_iter().collect();

            let chunk_rows = chunk
                .local_range
                .end
                .saturating_sub(chunk.local_range.start);
            // Sampling a composite plan would open unrelated partitions.
            let cached_reads = if chunk_rows > 1
                && validity_plan
                    .iter()
                    .chain(&field_plans)
                    .all(|p| matches!(p.as_ref(), Plan::Leaf(_)))
            {
                let mut r_full = Vec::new();
                let mut r_one = Vec::new();
                let full_set = RowSet::from_range(0..chunk_rows);
                let one_set = RowSet::from_range(0..1);
                let last_set = RowSet::from_range((chunk_rows - 1)..chunk_rows);
                let mut r_last = Vec::new();
                let all = ColMask::all();
                if let Some(vp) = &validity_plan {
                    collect_tiered_reads(vp, &full_set, &all, true, &mut r_full)?;
                    collect_tiered_reads(vp, &one_set, &all, true, &mut r_one)?;
                    collect_tiered_reads(vp, &last_set, &all, true, &mut r_last)?;
                }
                for fp in &field_plans {
                    collect_tiered_reads(fp, &full_set, &all, true, &mut r_full)?;
                    collect_tiered_reads(fp, &one_set, &all, true, &mut r_one)?;
                    collect_tiered_reads(fp, &last_set, &all, true, &mut r_last)?;
                }
                let same_one = r_full.len() == r_one.len()
                    && r_full
                        .iter()
                        .zip(&r_one)
                        .all(|((a, ta), (b, tb))| a.target == b.target && ta == tb);
                let same_last = r_full.len() == r_last.len()
                    && r_full
                        .iter()
                        .zip(&r_last)
                        .all(|((a, ta), (b, tb))| a.target == b.target && ta == tb);
                if same_one && same_last {
                    Some(
                        r_full
                            .into_iter()
                            .filter(|(req, _)| !matches!(req.intent, IoIntent::Prefetch))
                            .map(|(req, tier)| (req.target, tier))
                            .collect(),
                    )
                } else {
                    None
                }
            } else {
                None
            };

            let chunk_mut = &mut self.files[fi].chunks[ci];
            chunk_mut.cached_proj_struct = Some(CachedProjStruct {
                field_names,
                field_plans,
                validity_plan,
                is_nullable,
            });
            chunk_mut.cached_chunk_reads = cached_reads;
        }
        Ok(())
    }

    pub(super) fn collect_chunk_projected_reads(
        &mut self,
        fi: usize,
        ci: usize,
        rows: &RowSet,
        out: &mut Vec<(IoRequest, CacheTier)>,
    ) -> VortexResult<()> {
        self.ensure_chunk_proj_cached(fi, ci)?;
        let chunk = &self.files[fi].chunks[ci];
        if let Some(targets) = &chunk.cached_chunk_reads {
            for &(target, tier) in targets {
                out.push((
                    IoRequest::new(IoRequestId(0), target, IoIntent::Fetch(Priority::Demand)),
                    tier,
                ));
            }
            return Ok(());
        }
        if let Some(cps) = &chunk.cached_proj_struct {
            let all = ColMask::all();
            if let Some(vp) = &cps.validity_plan {
                collect_tiered_reads(vp, rows, &all, true, out)?;
            }
            for fp in &cps.field_plans {
                collect_tiered_reads(fp, rows, &all, true, out)?;
            }
            return Ok(());
        }
        collect_tiered_reads(&chunk.plan, rows, &self.proj_cols, true, out)
    }

    pub(super) fn decode_chunk_projected(
        &mut self,
        fi: usize,
        ci: usize,
        rows: &RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        self.ensure_chunk_proj_cached(fi, ci)?;
        if let Some(cps) = self.files[fi].chunks[ci].cached_proj_struct.clone() {
            let mut cols = Vec::with_capacity(cps.field_plans.len());
            for child in &cps.field_plans {
                cols.push(self.decode_projected_plan(child, rows, bufs)?);
            }
            let len = cols
                .first()
                .map_or_else(|| usize::try_from(rows.len()).unwrap_or(0), ArrayRef::len);
            let validity = if let Some(val_plan) = &cps.validity_plan {
                let val_arr = self.decode_projected_plan(val_plan, rows, bufs)?;
                let bool_arr = val_arr.execute::<BoolArray>(&mut self.exec_ctx)?;
                Validity::from(bool_arr.to_bit_buffer())
            } else if cps.is_nullable {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            return Ok(StructArray::try_new(cps.field_names, cols, len, validity)?.into_array());
        }
        let plan = Arc::clone(&self.files[fi].chunks[ci].plan);
        self.decode_projected_plan(&plan, rows, bufs)
    }

    fn decode_projected_plan(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        match plan {
            Plan::Leaf(leaf) => {
                let mut cx = EvalCx::new(&self.canonical_slots, &mut self.col_cache);
                leaf.decode(rows, bufs, &mut cx)
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                self.decode_projected_plan(data, rows, bufs)
            }
            Plan::Struct { fields, .. } => {
                let masks = self.proj_cols.to_field_masks(fields.dtype());
                let projected = fields.fields(&masks)?;
                let mut names = Vec::with_capacity(projected.len());
                let mut cols = Vec::with_capacity(projected.len());
                let sf_opt = fields.dtype().as_struct_fields_opt();
                for (idx, child) in projected {
                    let name = sf_opt
                        .and_then(|sf| sf.field_name(idx).cloned())
                        .unwrap_or_else(|| format!("c_{idx}").into());
                    names.push(name);
                    let arr = self.decode_projected_plan(&child, rows, bufs)?;
                    cols.push(arr);
                }
                let len = cols
                    .first()
                    .map_or_else(|| usize::try_from(rows.len()).unwrap_or(0), ArrayRef::len);
                let validity = if let Some(val_plan) = fields.validity()? {
                    let val_arr = self.decode_projected_plan(&val_plan, rows, bufs)?;
                    let bool_arr = val_arr.execute::<BoolArray>(&mut self.exec_ctx)?;
                    Validity::from(bool_arr.to_bit_buffer())
                } else if fields.dtype().is_nullable() {
                    Validity::AllValid
                } else {
                    Validity::NonNullable
                };
                let field_names: FieldNames = names.into_iter().collect();
                Ok(StructArray::try_new(field_names, cols, len, validity)?.into_array())
            }
            Plan::Dict { codes, values, .. } => {
                let codes_arr = self.decode_projected_plan(codes, rows, bufs)?;
                let val_rows = values.dictionary_value_rows()?;
                let vals_arr = self.decode_projected_plan(values, &val_rows, bufs)?;
                Ok(DictArray::try_new(codes_arr, vals_arr)?.into_array())
            }
            Plan::List { .. } => {
                vortex_bail!("Plan::List is not yet supported in random-access Probe decode")
            }
            Plan::Nested(nested) => {
                let mut io_cx = IoCx::new(&self.io_scope, &mut self.io_session);
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);
                let masks = self.proj_cols.to_field_masks(nested.dtype());
                let mut fut = nested.execute(rows, &masks, &mut io_cx);
                match fut.as_mut().poll(&mut cx) {
                    Poll::Ready(res) => res,
                    Poll::Pending => {
                        vortex_bail!("NestedNode::execute yielded Pending inside Probe decode")
                    }
                }
            }
            Plan::RowSequence(seq) => {
                let mut chunks = Vec::new();
                for part in seq.selected(rows) {
                    let part = part?;
                    let child = part.materialize(None)?;
                    self.col_cache.clear();
                    chunks.push(self.decode_projected_plan(&child, &part.rows, bufs)?);
                    self.col_cache.clear();
                }
                if chunks.len() == 1 {
                    return Ok(chunks.remove(0));
                }
                let out_dt = chunks.first().map_or_else(
                    || project_dtype(seq.dtype(), &self.proj_cols),
                    |c| c.dtype().clone(),
                );
                Ok(ChunkedArray::try_new(chunks, out_dt)?.into_array())
            }
            _ => vortex_bail!("unsupported Plan variant in Probe::decode_projected_plan"),
        }
    }

    pub(super) fn decode_selected_columns(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        ordered_cols: &[FieldId],
        bufs: &ReadBuffers,
    ) -> VortexResult<Vec<ArrayRef>> {
        match plan {
            Plan::Leaf(leaf) => {
                let mut cx = EvalCx::new(&self.canonical_slots, &mut self.col_cache);
                Ok(vec![leaf.decode(rows, bufs, &mut cx)?])
            }
            Plan::Dict { codes, values, .. } => {
                let codes_arr = self.decode_projected_plan(codes, rows, bufs)?;
                let val_rows = values.dictionary_value_rows()?;
                let vals_arr = self.decode_projected_plan(values, &val_rows, bufs)?;
                Ok(vec![DictArray::try_new(codes_arr, vals_arr)?.into_array()])
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                self.decode_selected_columns(data, rows, ordered_cols, bufs)
            }
            Plan::Struct { fields, .. } => {
                let indices: Vec<usize> = ordered_cols.iter().map(|id| id.0).collect();
                let masks = FieldMaskOps::from_field_indices(fields.dtype(), &indices);
                let fetched = fields.fields(&masks)?;
                let mut out = Vec::with_capacity(ordered_cols.len());
                for &wanted_id in ordered_cols {
                    let Some((_, child_plan)) = fetched.iter().find(|(idx, _)| *idx == wanted_id.0)
                    else {
                        vortex_bail!("Key column FieldId({}) not found in Struct", wanted_id.0);
                    };
                    let mut sub =
                        self.decode_selected_columns(child_plan, rows, &[FieldId(0)], bufs)?;
                    if let Some(arr) = sub.pop() {
                        out.push(arr);
                    }
                }
                Ok(out)
            }
            Plan::RowSequence(seq) => {
                let mut per_col: Vec<Vec<ArrayRef>> = vec![Vec::new(); ordered_cols.len()];
                for part in seq.selected(rows) {
                    let part = part?;
                    let child = part.materialize(None)?;
                    self.col_cache.clear();
                    let cols =
                        self.decode_selected_columns(&child, &part.rows, ordered_cols, bufs)?;
                    self.col_cache.clear();
                    for (slot, arr) in per_col.iter_mut().zip(cols) {
                        slot.push(arr);
                    }
                }
                let mut out = Vec::with_capacity(per_col.len());
                for mut chunks in per_col {
                    if chunks.len() == 1 {
                        out.push(chunks.remove(0));
                    } else if let Some(first) = chunks.first() {
                        let dt = first.dtype().clone();
                        out.push(ChunkedArray::try_new(chunks, dt)?.into_array());
                    }
                }
                Ok(out)
            }
            _ => vortex_bail!("unsupported Plan variant in Probe::decode_selected_columns"),
        }
    }

    pub(super) fn build_empty_output(&self) -> VortexResult<ArrayRef> {
        let base_dt = self.files.first().map_or(&DType::Null, |f| f.root.dtype());
        let out_dt = project_dtype(base_dt, &self.proj_cols);
        Ok(Canonical::empty(&out_dt).into_array())
    }
}

pub(super) fn unwrap_top_struct(plan: &Plan) -> Option<&Arc<dyn FieldTable>> {
    match plan {
        Plan::Struct { fields, .. } => Some(fields),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => unwrap_top_struct(data),
        _ => None,
    }
}

pub(super) fn collect_tiered_reads(
    plan: &Plan,
    rows: &RowSet,
    cols: &ColMask,
    include_struct_validity: bool,
    out: &mut Vec<(IoRequest, CacheTier)>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let mut tmp = Vec::new();
            leaf.reads(rows, &mut tmp);
            for r in tmp {
                out.push((r, CacheTier::Data));
            }
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_tiered_reads(data, rows, cols, include_struct_validity, out)?;
        }
        Plan::Struct { fields, .. } => {
            let all = ColMask::all();
            if include_struct_validity && let Some(val_plan) = fields.validity()? {
                collect_tiered_reads(&val_plan, rows, &all, true, out)?;
            }
            let masks = cols.to_field_masks(fields.dtype());
            for (_, child) in fields.fields(&masks)? {
                collect_tiered_reads(&child, rows, &all, true, out)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            collect_tiered_reads(codes, rows, cols, include_struct_validity, out)?;
            let val_rows = values.dictionary_value_rows()?;
            let mut val_reqs = Vec::new();
            collect_tiered_reads(
                values,
                &val_rows,
                cols,
                include_struct_validity,
                &mut val_reqs,
            )?;
            for (r, _) in val_reqs {
                out.push((r, CacheTier::Pinned(PinnedKind::DictValues)));
            }
        }
        Plan::RowSequence(seq) => {
            for part in seq.selected(rows) {
                let part = part?;
                let child = part.materialize(None)?;
                collect_tiered_reads(&child, &part.rows, cols, include_struct_validity, out)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn project_dtype(dtype: &DType, proj_cols: &ColMask) -> DType {
    match (dtype, proj_cols.indices()) {
        (DType::Struct(sf, nullability), Some(indices)) => {
            let mut names = Vec::with_capacity(indices.len());
            let mut types = Vec::with_capacity(indices.len());
            for id in indices {
                if let (Some(name), Some(ft)) = (sf.field_name(id.0), sf.field_by_index(id.0)) {
                    names.push(name.clone());
                    types.push(ft);
                }
            }
            let field_names: FieldNames = names.into_iter().collect();
            DType::Struct(StructFields::new(field_names, types), *nullability)
        }
        (DType::Null, _) => DType::Struct(
            StructFields::new(FieldNames::default(), Vec::new()),
            Nullability::NonNullable,
        ),
        _ => match proj_cols.field_masks() {
            Some(masks) => FieldMaskOps::project_dtype(dtype, masks),
            None => dtype.clone(),
        },
    }
}
