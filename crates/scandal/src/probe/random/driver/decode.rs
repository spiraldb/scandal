//! `Plan` chunk flattening, tiered `IoRequest` collection, and projected/selected column decoding for [`Probe`].

use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use rustc_hash::FxHashMap;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, DictArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use crate::morsel::{CanonicalSlots, ColumnCache};
use vortex_error::{VortexResult, vortex_bail};

use crate::budget::{CacheTier, PinnedKind};
use crate::io::{IoIntent, IoRequest, IoRequestId, Priority};
use crate::plan::{
    ColMask, DeleteSource, EvalCx, EvidenceSource, FieldId, FieldMaskOps, FieldTable, IoCx, Plan,
    ReadBuffers, RowSet,
};

use super::key_match::shift_row_set_left;
use super::{CachedProjStruct, ChunkDesc, Probe};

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
            let cached_reads = if chunk_rows > 1 {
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
                collect_tiered_reads_opts(vp, rows, &all, true, self.sync_io_driver.is_some(), out)?;
            }
            for fp in &cps.field_plans {
                collect_tiered_reads_opts(fp, rows, &all, true, self.sync_io_driver.is_some(), out)?;
            }
            return Ok(());
        }
        collect_tiered_reads_opts(&chunk.plan, rows, &self.proj_cols, true, self.sync_io_driver.is_some(), out)
    }


    /// Thread-safe synchronous decode of a single chunk using pre-fetched `bufs` and caller-owned
    /// `col_cache` / `exec_ctx`. Returns `Ok(None)` if a `Plan::Nested` node requires async I/O.
    #[expect(clippy::too_many_arguments)]
    pub(super) fn decode_chunk_projected_sync(
        files: &[super::FileEntry],
        proj_cols: &ColMask,
        canonical_slots: &CanonicalSlots,
        fi: usize,
        ci: usize,
        rows: &RowSet,
        bufs: &ReadBuffers,
        col_cache: &mut ColumnCache,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if let Some(cps) = &files[fi].chunks[ci].cached_proj_struct {
            let mut cols = Vec::with_capacity(cps.field_plans.len());
            for child in &cps.field_plans {
                let Some(arr) = decode_projected_plan_sync(
                    child,
                    rows,
                    bufs,
                    proj_cols,
                    canonical_slots,
                    col_cache,
                    exec_ctx,
                )?
                else {
                    return Ok(None);
                };
                cols.push(arr);
            }
            let len = cols
                .first()
                .map_or_else(|| usize::try_from(rows.len()).unwrap_or(0), ArrayRef::len);
            let validity = if let Some(val_plan) = &cps.validity_plan {
                let Some(val_arr) = decode_projected_plan_sync(
                    val_plan,
                    rows,
                    bufs,
                    proj_cols,
                    canonical_slots,
                    col_cache,
                    exec_ctx,
                )?
                else {
                    return Ok(None);
                };
                let bool_arr = val_arr.execute::<BoolArray>(exec_ctx)?;
                Validity::from(bool_arr.to_bit_buffer())
            } else if cps.is_nullable {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            return Ok(Some(
                StructArray::try_new(cps.field_names.clone(), cols, len, validity)?.into_array(),
            ));
        }
        decode_projected_plan_sync(
            &files[fi].chunks[ci].plan,
            rows,
            bufs,
            proj_cols,
            canonical_slots,
            col_cache,
            exec_ctx,
        )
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
                let val_rows = RowSet::from_range(0..values.row_count());
                let vals_arr = self.decode_projected_plan(values, &val_rows, bufs)?;
                Ok(DictArray::try_new(codes_arr, vals_arr)?.into_array())
            }
            Plan::List { .. } => {
                vortex_bail!("Plan::List is not yet supported in random-access Probe decode")
            }
            Plan::Nested(nested) => {
                let masks = self.proj_cols.to_field_masks(nested.dtype());
                let use_sparse =
                    self.sync_io_driver.is_some() && nested.prefer_sparse_execute(rows);
                if !use_sparse
                    && let Some(arr) = nested.decode_preloaded(rows, &masks, bufs)?
                {
                    return Ok(arr);
                }
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);
                let mut fut = nested.execute(rows, &masks, &mut io_cx);
                let mut zero_spins = 0usize;
                loop {
                    match fut.as_mut().poll(&mut cx) {
                        Poll::Ready(res) => return res,
                        Poll::Pending => {
                            if let Some(ref drv) = self.sync_io_driver {
                                let completed = drv.drive_sync(&self.scheduler, 4096);
                                if completed > 0 {
                                    zero_spins = 0;
                                    continue;
                                }
                                zero_spins += 1;
                                if zero_spins <= 10_000 {
                                    std::thread::yield_now();
                                    continue;
                                }
                            }
                            vortex_bail!(
                                "NestedNode::execute yielded Pending inside Probe decode"
                            );
                        }
                    }
                }
            }
            Plan::Sequence(seq) => {
                let mut chunks = Vec::new();
                if let Some(bounds) = rows.bounds() {
                    let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                    for i in start_idx..seq.len() {
                        let cr = seq.child_row_range(i);
                        if cr.start >= bounds.end {
                            break;
                        }
                        let local = rows.intersect(&RowSet::from_range(cr.clone()));
                        if !local.is_empty() {
                            let shifted = shift_row_set_left(&local, cr.start);
                            let child = seq.materialize(i, None)?;
                            self.col_cache.clear();
                            chunks.push(self.decode_projected_plan(&child, &shifted, bufs)?);
                            self.col_cache.clear();
                        }
                    }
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
            Plan::Concat {
                children, dtype, ..
            } => {
                let mut chunks = Vec::new();
                let mut offset = 0_u64;
                for child in children {
                    let c_len = child.row_count();
                    let end = offset.saturating_add(c_len);
                    let local = rows.intersect(&RowSet::from_range(offset..end));
                    if !local.is_empty() {
                        let shifted = shift_row_set_left(&local, offset);
                        self.col_cache.clear();
                        chunks.push(self.decode_projected_plan(child, &shifted, bufs)?);
                        self.col_cache.clear();
                    }
                    offset = end;
                }
                if chunks.len() == 1 {
                    return Ok(chunks.remove(0));
                }
                let out_dt = chunks.first().map_or_else(
                    || project_dtype(dtype, &self.proj_cols),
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
                let val_rows = RowSet::from_range(0..values.row_count());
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
            Plan::Sequence(seq) => {
                let mut per_col: Vec<Vec<ArrayRef>> = vec![Vec::new(); ordered_cols.len()];
                if let Some(bounds) = rows.bounds() {
                    let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                    for i in start_idx..seq.len() {
                        let cr = seq.child_row_range(i);
                        if cr.start >= bounds.end {
                            break;
                        }
                        let local = rows.intersect(&RowSet::from_range(cr.clone()));
                        if !local.is_empty() {
                            let shifted = shift_row_set_left(&local, cr.start);
                            let child = seq.materialize(i, None)?;
                            self.col_cache.clear();
                            let cols =
                                self.decode_selected_columns(&child, &shifted, ordered_cols, bufs)?;
                            self.col_cache.clear();
                            for (slot, arr) in per_col.iter_mut().zip(cols) {
                                slot.push(arr);
                            }
                        }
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
            Plan::Concat { children, .. } => {
                let mut per_col: Vec<Vec<ArrayRef>> = vec![Vec::new(); ordered_cols.len()];
                let mut offset = 0u64;
                for child in children {
                    let c_len = child.row_count();
                    let end = offset.saturating_add(c_len);
                    let local = rows.intersect(&RowSet::from_range(offset..end));
                    if !local.is_empty() {
                        let shifted = shift_row_set_left(&local, offset);
                        self.col_cache.clear();
                        let cols =
                            self.decode_selected_columns(child, &shifted, ordered_cols, bufs)?;
                        self.col_cache.clear();
                        for (slot, arr) in per_col.iter_mut().zip(cols) {
                            slot.push(arr);
                        }
                    }
                    offset = end;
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
        let base_dt = self
            .files
            .iter()
            .find_map(|f| f.dtype.as_ref())
            .cloned()
            .unwrap_or(DType::Null);
        let out_dt = project_dtype(&base_dt, &self.proj_cols);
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

pub(super) fn extract_plan_dtype(plan: &Plan) -> Option<&DType> {
    match plan {
        Plan::Leaf(leaf) => Some(leaf.dtype()),
        Plan::Struct { fields, .. } => Some(fields.dtype()),
        Plan::Concat { dtype, .. } | Plan::Dict { dtype, .. } | Plan::List { dtype, .. } => {
            Some(dtype)
        }
        Plan::Sequence(seq) => Some(seq.dtype()),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => extract_plan_dtype(data),
        Plan::Nested(n) => Some(n.dtype()),
        Plan::Lazy(l) => Some(l.dtype()),
    }
}

pub(super) fn flatten_plan_chunks(
    plan: &Arc<Plan>,
    base_offset: u64,
    inherited_zones: &mut Vec<(Arc<dyn EvidenceSource>, u64)>,
    inherited_deletes: &mut Vec<(Arc<dyn DeleteSource>, u64)>,
    out: &mut Vec<ChunkDesc>,
) {
    match plan.as_ref() {
        Plan::Indexed { data, evidence } => {
            inherited_zones.push((Arc::clone(evidence), base_offset));
            flatten_plan_chunks(data, base_offset, inherited_zones, inherited_deletes, out);
            inherited_zones.pop();
        }
        Plan::Deleted { data, deletes } => {
            inherited_deletes.push((Arc::clone(deletes), base_offset));
            flatten_plan_chunks(data, base_offset, inherited_zones, inherited_deletes, out);
            inherited_deletes.pop();
        }
        Plan::Sequence(seq) => {
            for i in 0..seq.len() {
                if let Ok(child) = seq.materialize(i, None) {
                    let cr = seq.child_row_range(i);
                    flatten_plan_chunks(
                        &child,
                        base_offset.saturating_add(cr.start),
                        inherited_zones,
                        inherited_deletes,
                        out,
                    );
                }
            }
        }
        Plan::Concat { children, .. } => {
            let mut cur = base_offset;
            for child in children {
                let len = child.row_count();
                flatten_plan_chunks(child, cur, inherited_zones, inherited_deletes, out);
                cur = cur.saturating_add(len);
            }
        }
        _ => {
            let rows = plan.row_count();
            let zones = inherited_zones
                .iter()
                .map(|(z, src_base)| (Arc::clone(z), base_offset.saturating_sub(*src_base)))
                .collect();
            let deletes = inherited_deletes
                .iter()
                .map(|(d, src_base)| (Arc::clone(d), base_offset.saturating_sub(*src_base)))
                .collect();
            out.push(ChunkDesc {
                local_range: base_offset..base_offset.saturating_add(rows),
                plan: Arc::clone(plan),
                zones,
                deletes,
                cached_col_bounds: FxHashMap::default(),
                resolved_deleted: None,
                cached_proj_struct: None,
                cached_chunk_reads: None,
            });
        }
    }
}

pub(super) fn collect_tiered_reads(
    plan: &Plan,
    rows: &RowSet,
    cols: &ColMask,
    include_struct_validity: bool,
    out: &mut Vec<(IoRequest, CacheTier)>,
) -> VortexResult<()> {
    collect_tiered_reads_opts(plan, rows, cols, include_struct_validity, false, out)
}

fn collect_tiered_reads_opts(
    plan: &Plan,
    rows: &RowSet,
    cols: &ColMask,
    include_struct_validity: bool,
    skip_sparse_nested: bool,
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
            collect_tiered_reads_opts(data, rows, cols, include_struct_validity, skip_sparse_nested, out)?;
        }
        Plan::Struct { fields, .. } => {
            let all = ColMask::all();
            if include_struct_validity && let Some(val_plan) = fields.validity()? {
                collect_tiered_reads_opts(&val_plan, rows, &all, true, skip_sparse_nested, out)?;
            }
            let masks = cols.to_field_masks(fields.dtype());
            for (_, child) in fields.fields(&masks)? {
                collect_tiered_reads_opts(&child, rows, &all, true, skip_sparse_nested, out)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            collect_tiered_reads_opts(codes, rows, cols, include_struct_validity, skip_sparse_nested, out)?;
            let val_rows = RowSet::from_range(0..values.row_count());
            let mut val_reqs = Vec::new();
            collect_tiered_reads_opts(
                values,
                &val_rows,
                cols,
                include_struct_validity,
                skip_sparse_nested,
                &mut val_reqs,
            )?;
            for (r, _) in val_reqs {
                out.push((r, CacheTier::Pinned(PinnedKind::DictValues)));
            }
        }
        Plan::Sequence(seq) => {
            if let Some(bounds) = rows.bounds() {
                let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let local = rows.intersect(&RowSet::from_range(cr.clone()));
                    if !local.is_empty() {
                        let shifted = shift_row_set_left(&local, cr.start);
                        let child = seq.materialize(i, None)?;
                        collect_tiered_reads_opts(&child, &shifted, cols, include_struct_validity, skip_sparse_nested, out)?;
                    }
                }
            }
        }
        Plan::Concat { children, .. } => {
            let mut offset = 0_u64;
            for child in children {
                let c_len = child.row_count();
                let end = offset.saturating_add(c_len);
                let local = rows.intersect(&RowSet::from_range(offset..end));
                if !local.is_empty() {
                    let shifted = shift_row_set_left(&local, offset);
                    collect_tiered_reads_opts(child, &shifted, cols, include_struct_validity, skip_sparse_nested, out)?;
                }
                offset = end;
            }
        }
        Plan::Nested(nested) => {
            if skip_sparse_nested && nested.prefer_sparse_execute(rows) {
                return Ok(());
            }
            let masks = cols.to_field_masks(nested.dtype());
            let mut tmp = Vec::new();
            if nested.collect_reads(rows, &masks, &mut tmp)? {
                for r in tmp {
                    out.push((r, CacheTier::Data));
                }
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
        _ => dtype.clone(),
    }
}

fn decode_projected_plan_sync(
    plan: &Plan,
    rows: &RowSet,
    bufs: &ReadBuffers,
    proj_cols: &ColMask,
    canonical_slots: &CanonicalSlots,
    col_cache: &mut ColumnCache,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    match plan {
        Plan::Leaf(leaf) => {
            let mut cx = EvalCx::new(canonical_slots, col_cache);
            Ok(Some(leaf.decode(rows, bufs, &mut cx)?))
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            decode_projected_plan_sync(data, rows, bufs, proj_cols, canonical_slots, col_cache, exec_ctx)
        }
        Plan::Struct { fields, .. } => {
            let masks = proj_cols.to_field_masks(fields.dtype());
            let projected = fields.fields(&masks)?;
            let mut names = Vec::with_capacity(projected.len());
            let mut cols = Vec::with_capacity(projected.len());
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in projected {
                let name = sf_opt
                    .and_then(|sf| sf.field_name(idx).cloned())
                    .unwrap_or_else(|| format!("c_{idx}").into());
                names.push(name);
                let Some(arr) = decode_projected_plan_sync(
                    &child,
                    rows,
                    bufs,
                    proj_cols,
                    canonical_slots,
                    col_cache,
                    exec_ctx,
                )?
                else {
                    return Ok(None);
                };
                cols.push(arr);
            }
            let len = cols
                .first()
                .map_or_else(|| usize::try_from(rows.len()).unwrap_or(0), ArrayRef::len);
            let validity = if let Some(val_plan) = fields.validity()? {
                let Some(val_arr) = decode_projected_plan_sync(
                    &val_plan,
                    rows,
                    bufs,
                    proj_cols,
                    canonical_slots,
                    col_cache,
                    exec_ctx,
                )?
                else {
                    return Ok(None);
                };
                let bool_arr = val_arr.execute::<BoolArray>(exec_ctx)?;
                Validity::from(bool_arr.to_bit_buffer())
            } else if fields.dtype().is_nullable() {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            let field_names: FieldNames = names.into_iter().collect();
            Ok(Some(
                StructArray::try_new(field_names, cols, len, validity)?.into_array(),
            ))
        }
        Plan::Dict { codes, values, .. } => {
            let Some(codes_arr) = decode_projected_plan_sync(
                codes,
                rows,
                bufs,
                proj_cols,
                canonical_slots,
                col_cache,
                exec_ctx,
            )?
            else {
                return Ok(None);
            };
            let val_rows = RowSet::from_range(0..values.row_count());
            let Some(vals_arr) = decode_projected_plan_sync(
                values,
                &val_rows,
                bufs,
                proj_cols,
                canonical_slots,
                col_cache,
                exec_ctx,
            )?
            else {
                return Ok(None);
            };
            Ok(Some(DictArray::try_new(codes_arr, vals_arr)?.into_array()))
        }
        Plan::Nested(nested) => {
            let masks = proj_cols.to_field_masks(nested.dtype());
            nested.decode_preloaded(rows, &masks, bufs)
        }
        Plan::Sequence(seq) => {
            let mut chunks = Vec::new();
            if let Some(bounds) = rows.bounds() {
                let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let local = rows.intersect(&RowSet::from_range(cr.clone()));
                    if !local.is_empty() {
                        let shifted = shift_row_set_left(&local, cr.start);
                        let child = seq.materialize(i, None)?;
                        col_cache.clear();
                        let Some(arr) = decode_projected_plan_sync(
                            &child,
                            &shifted,
                            bufs,
                            proj_cols,
                            canonical_slots,
                            col_cache,
                            exec_ctx,
                        )?
                        else {
                            return Ok(None);
                        };
                        chunks.push(arr);
                        col_cache.clear();
                    }
                }
            }
            if chunks.len() == 1 {
                return Ok(Some(chunks.remove(0)));
            }
            let out_dt = chunks.first().map_or_else(
                || project_dtype(seq.dtype(), proj_cols),
                |c| c.dtype().clone(),
            );
            Ok(Some(ChunkedArray::try_new(chunks, out_dt)?.into_array()))
        }
        Plan::Concat {
            children, dtype, ..
        } => {
            let mut chunks = Vec::new();
            let mut offset = 0_u64;
            for child in children {
                let c_len = child.row_count();
                let end = offset.saturating_add(c_len);
                let local = rows.intersect(&RowSet::from_range(offset..end));
                if !local.is_empty() {
                    let shifted = shift_row_set_left(&local, offset);
                    col_cache.clear();
                    let Some(arr) = decode_projected_plan_sync(
                        child,
                        &shifted,
                        bufs,
                        proj_cols,
                        canonical_slots,
                        col_cache,
                        exec_ctx,
                    )?
                    else {
                        return Ok(None);
                    };
                    chunks.push(arr);
                    col_cache.clear();
                }
                offset = end;
            }
            if chunks.len() == 1 {
                return Ok(Some(chunks.remove(0)));
            }
            let out_dt = chunks.first().map_or_else(
                || project_dtype(dtype, proj_cols),
                |c| c.dtype().clone(),
            );
            Ok(Some(ChunkedArray::try_new(chunks, out_dt)?.into_array()))
        }
        _ => Ok(None),
    }
}
