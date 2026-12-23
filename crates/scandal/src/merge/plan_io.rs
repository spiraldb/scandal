//! Sans-IO `Plan` read collection and leaf-chunk column decoding for `Merge`.

use std::borrow::Cow;
use std::ops::Range;

use rustc_hash::FxHashMap;
use vortex_array::arrays::{
    BoolArray, ChunkedArray, ConstantArray, DictArray, PrimitiveArray, StructArray,
};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType};
use vortex_array::scalar::NumericOperator;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use crate::kernel::probe::list_rows::{CompactedListMapping, ListMappingSlice, resolve_list_rows};
use crate::kernel::{ProbeKey, SortOrder, ZoneKeySpan};
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::{
    ColumnSelection, DecodeContext, FieldMask, FieldOrdinal, IoRequest, ListMapping, Plan,
    PreloadedDeletes, ReadBuffers, RowSet,
};
use crate::scan::compute::{PlanPath, PlanStep};

/// `Plan` inspection, `IoRequest` collection, and direct leaf-chunk decoding for `Merge`.
pub(crate) struct MergePlanIo;

type RunZones<K> = Vec<(Range<u64>, Option<ZoneKeySpan<K>>)>;

/// Resolved list window metadata bridging Phase 1 (offsets/validity) and Phase 2 (elements).
#[derive(Clone, Debug)]
struct ResolvedMergeList {
    elem_rows: RowSet,
    mapping: ListMapping<ArrayRef>,
    validity: Validity,
}

/// Per-window cache of resolved `Plan::List` nodes across all sources in a merge phase.
#[derive(Debug, Default)]
pub(super) struct MergeListCache {
    resolved: FxHashMap<(usize, PlanPath), Vec<(RowSet, ResolvedMergeList)>>,
    unresolved: bool,
}

impl MergeListCache {
    #[inline]
    pub(super) const fn has_unresolved(&self) -> bool {
        self.unresolved
    }

    #[inline]
    pub(super) fn clear_unresolved(&mut self) {
        self.unresolved = false;
    }

    fn get(&self, source_idx: usize, path: &PlanPath, rows: &RowSet) -> Option<&ResolvedMergeList> {
        self.resolved
            .get(&(source_idx, path.clone()))
            .and_then(|entries| entries.iter().find(|(r, _)| r == rows).map(|(_, v)| v))
    }

    fn insert(
        &mut self,
        source_idx: usize,
        path: PlanPath,
        rows: RowSet,
        resolved: ResolvedMergeList,
    ) {
        let entries = self.resolved.entry((source_idx, path)).or_default();
        if let Some((_, existing)) = entries.iter_mut().find(|(r, _)| r == &rows) {
            *existing = resolved;
        } else {
            entries.push((rows, resolved));
        }
    }
}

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
                Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => plan = data,
                Plan::Visibility {
                    data,
                    visibility: crate::plan::RowVisibility::Preloaded(restriction),
                } => {
                    restriction.validate(data)?;
                    plan = data;
                }
                Plan::Visibility {
                    data,
                    visibility: crate::plan::RowVisibility::Deferred(deletes),
                } => {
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
        cols: &ColumnSelection,
        include_struct_validity: bool,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        let mut lists = MergeListCache::default();
        Self::collect_plan_reads_with_lists(
            plan,
            rows,
            cols,
            include_struct_validity,
            0,
            &mut lists,
            out,
        )
    }

    pub(super) fn collect_plan_reads_with_lists(
        plan: &Plan,
        rows: &RowSet,
        cols: &ColumnSelection,
        include_struct_validity: bool,
        source_idx: usize,
        lists: &mut MergeListCache,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        Self::collect_plan_reads_at(
            plan,
            rows,
            cols,
            include_struct_validity,
            source_idx,
            &PlanPath::root(),
            lists,
            out,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn collect_plan_reads_at(
        plan: &Plan,
        rows: &RowSet,
        cols: &ColumnSelection,
        include_struct_validity: bool,
        source_idx: usize,
        path: &PlanPath,
        lists: &mut MergeListCache,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        match plan {
            Plan::Leaf(leaf) => leaf.collect_fetches(rows, out),
            Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Visibility { data, .. } => {
                Self::collect_plan_reads_at(
                    data,
                    rows,
                    cols,
                    include_struct_validity,
                    source_idx,
                    path,
                    lists,
                    out,
                )?;
            }
            Plan::Struct { fields, .. } => {
                let all = ColumnSelection::all();
                if include_struct_validity && let Some(val_plan) = fields.validity()? {
                    Self::collect_plan_reads_at(
                        &val_plan,
                        rows,
                        &all,
                        true,
                        source_idx,
                        &path.push(PlanStep::StructValidity),
                        lists,
                        out,
                    )?;
                }
                let masks = cols.to_field_masks(fields.dtype());
                for (idx, child) in fields.field_plans(&masks)? {
                    Self::collect_plan_reads_at(
                        &child,
                        rows,
                        &all,
                        true,
                        source_idx,
                        &path.push(PlanStep::Field(idx)),
                        lists,
                        out,
                    )?;
                }
            }
            Plan::Dict { codes, values, .. } => {
                Self::collect_plan_reads_at(
                    codes,
                    rows,
                    cols,
                    include_struct_validity,
                    source_idx,
                    &path.push(PlanStep::DictCodes),
                    lists,
                    out,
                )?;
                let val_rows = values.dictionary_value_rows()?;
                Self::collect_plan_reads_at(
                    values,
                    &val_rows,
                    cols,
                    include_struct_validity,
                    source_idx,
                    &path.push(PlanStep::DictValues),
                    lists,
                    out,
                )?;
            }
            Plan::List {
                row_count,
                mapping,
                elements,
                validity,
                ..
            } => {
                let all = ColumnSelection::all();
                if let Some(resolved) = lists.get(source_idx, path, rows).cloned() {
                    if !resolved.elem_rows.is_empty() {
                        Self::collect_plan_reads_at(
                            elements,
                            &resolved.elem_rows,
                            &all,
                            true,
                            source_idx,
                            &path.push(PlanStep::ListElements),
                            lists,
                            out,
                        )?;
                    }
                    return Ok(());
                }
                lists.unresolved = true;
                let selection = mapping.select(rows, *row_count)?;
                if selection.parents.is_empty() {
                    return Ok(());
                }
                Self::collect_plan_reads_at(
                    mapping.offsets(),
                    &selection.offsets,
                    &all,
                    true,
                    source_idx,
                    &path.push(PlanStep::ListOffsets),
                    lists,
                    out,
                )?;
                if let Some(sizes) = mapping.sizes() {
                    Self::collect_plan_reads_at(
                        sizes,
                        &selection.parents,
                        &all,
                        true,
                        source_idx,
                        &path.push(PlanStep::ListSizes),
                        lists,
                        out,
                    )?;
                }
                if let Some(val_plan) = validity {
                    Self::collect_plan_reads_at(
                        val_plan,
                        &selection.parents,
                        &all,
                        true,
                        source_idx,
                        &path.push(PlanStep::ListValidity),
                        lists,
                        out,
                    )?;
                }
            }
            Plan::Concat(seq) => {
                for part in seq.selected(rows) {
                    let part = part?;
                    let child = part.partition_plan(None)?;
                    Self::collect_plan_reads_at(
                        &child,
                        &part.local_rows,
                        cols,
                        include_struct_validity,
                        source_idx,
                        &path.push(PlanStep::Child(part.index)),
                        lists,
                        out,
                    )?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Resolves one level of `Plan::List` metadata (offsets/sizes/validity for `rows` only)
    /// into minimal element `RowSet`s and compacted list mappings stored in `lists`.
    #[expect(clippy::too_many_arguments)]
    pub(super) fn resolve_plan_lists(
        plan: &Plan,
        rows: &RowSet,
        cols: &ColumnSelection,
        source_idx: usize,
        lists: &mut MergeListCache,
        bufs: &ReadBuffers,
        canonical_slots: &CanonicalSlots,
        col_cache: &mut ColumnCache,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        Self::resolve_plan_lists_at(
            plan,
            rows,
            cols,
            source_idx,
            &PlanPath::root(),
            lists,
            bufs,
            canonical_slots,
            col_cache,
            ctx,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn resolve_plan_lists_at(
        plan: &Plan,
        rows: &RowSet,
        cols: &ColumnSelection,
        source_idx: usize,
        path: &PlanPath,
        lists: &mut MergeListCache,
        bufs: &ReadBuffers,
        canonical_slots: &CanonicalSlots,
        col_cache: &mut ColumnCache,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        if rows.is_empty() {
            return Ok(false);
        }
        match plan {
            Plan::Leaf(_) | Plan::AsyncLeaf(_) | Plan::Lazy(_) | Plan::Empty { .. } => Ok(false),
            Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Visibility { data, .. } => Self::resolve_plan_lists_at(
                data,
                rows,
                cols,
                source_idx,
                path,
                lists,
                bufs,
                canonical_slots,
                col_cache,
                ctx,
            ),
            Plan::Struct { fields, .. } => {
                let all = ColumnSelection::all();
                let masks = cols.to_field_masks(fields.dtype());
                let mut resolved_any = false;
                for (idx, child) in fields.field_plans(&masks)? {
                    resolved_any |= Self::resolve_plan_lists_at(
                        &child,
                        rows,
                        &all,
                        source_idx,
                        &path.push(PlanStep::Field(idx)),
                        lists,
                        bufs,
                        canonical_slots,
                        col_cache,
                        ctx,
                    )?;
                }
                Ok(resolved_any)
            }
            Plan::Dict { codes, values, .. } => {
                let mut resolved_any = Self::resolve_plan_lists_at(
                    codes,
                    rows,
                    cols,
                    source_idx,
                    &path.push(PlanStep::DictCodes),
                    lists,
                    bufs,
                    canonical_slots,
                    col_cache,
                    ctx,
                )?;
                let val_rows = values.dictionary_value_rows()?;
                resolved_any |= Self::resolve_plan_lists_at(
                    values,
                    &val_rows,
                    cols,
                    source_idx,
                    &path.push(PlanStep::DictValues),
                    lists,
                    bufs,
                    canonical_slots,
                    col_cache,
                    ctx,
                )?;
                Ok(resolved_any)
            }
            Plan::Concat(seq) => {
                let mut resolved_any = false;
                for part in seq.selected(rows) {
                    let part = part?;
                    col_cache.clear();
                    let child = part.partition_plan(None)?;
                    resolved_any |= Self::resolve_plan_lists_at(
                        &child,
                        &part.local_rows,
                        cols,
                        source_idx,
                        &path.push(PlanStep::Child(part.index)),
                        lists,
                        bufs,
                        canonical_slots,
                        col_cache,
                        ctx,
                    )?;
                }
                Ok(resolved_any)
            }
            Plan::List {
                row_count,
                dtype,
                mapping,
                elements,
                validity,
            } => {
                if let Some(existing) = lists.get(source_idx, path, rows).cloned() {
                    if existing.elem_rows.is_empty() {
                        return Ok(false);
                    }
                    let all = ColumnSelection::all();
                    return Self::resolve_plan_lists_at(
                        elements,
                        &existing.elem_rows,
                        &all,
                        source_idx,
                        &path.push(PlanStep::ListElements),
                        lists,
                        bufs,
                        canonical_slots,
                        col_cache,
                        ctx,
                    );
                }
                let resolved = Self::resolve_single_list(
                    *row_count,
                    dtype,
                    mapping,
                    elements,
                    validity.as_deref(),
                    rows,
                    source_idx,
                    path,
                    lists,
                    bufs,
                    canonical_slots,
                    col_cache,
                    ctx,
                )?;
                lists.insert(source_idx, path.clone(), rows.clone(), resolved);
                Ok(true)
            }
        }
    }

    #[expect(clippy::too_many_arguments)]
    fn resolve_single_list(
        row_count: u64,
        dtype: &DType,
        mapping: &ListMapping,
        elements: &Plan,
        validity: Option<&Plan>,
        rows: &RowSet,
        source_idx: usize,
        path: &PlanPath,
        lists: &MergeListCache,
        bufs: &ReadBuffers,
        canonical_slots: &CanonicalSlots,
        col_cache: &mut ColumnCache,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ResolvedMergeList> {
        let selection = mapping.select(rows, row_count)?;
        let decode_one = |col: &Plan,
                          col_rows: &RowSet,
                          step: PlanStep,
                          cache: &mut ColumnCache,
                          exec_ctx: &mut ExecutionCtx|
         -> VortexResult<ArrayRef> {
            let mut chunks = Vec::new();
            Self::decode_scalar_col_chunks_at(
                col,
                col_rows,
                source_idx,
                &path.push(step),
                lists,
                bufs,
                canonical_slots,
                cache,
                exec_ctx,
                &mut chunks,
            )?;
            match chunks.len() {
                0 => Canonical::try_empty(col.dtype()).map(IntoArray::into_array),
                1 => Ok(chunks.remove(0)),
                _ => ChunkedArray::try_new(chunks, col.dtype().clone()).map(IntoArray::into_array),
            }
        };

        let offsets_arr = decode_one(
            mapping.offsets(),
            &selection.offsets,
            PlanStep::ListOffsets,
            col_cache,
            ctx,
        )?;
        let sizes_arr = mapping
            .sizes()
            .map(|sizes| {
                decode_one(
                    sizes,
                    &selection.parents,
                    PlanStep::ListSizes,
                    col_cache,
                    ctx,
                )
            })
            .transpose()?;
        let val = match validity {
            Some(vp) => Validity::Array(decode_one(
                vp,
                &selection.parents,
                PlanStep::ListValidity,
                col_cache,
                ctx,
            )?),
            None if dtype.is_nullable() => Validity::AllValid,
            None => Validity::NonNullable,
        };

        let count = usize::try_from(selection.parents.len())
            .map_err(|_| vortex_err!("List parent count exceeds address space"))?;
        let mask = val.execute_mask(count, ctx)?;
        let valid_bits = (!mask.all_true()).then(|| mask.to_bit_buffer());

        let to_u64 = |array: &ArrayRef, expected: u64, exec_ctx: &mut ExecutionCtx| {
            vortex_ensure!(
                array.dtype().is_int()
                    && !array.dtype().is_nullable()
                    && array.len() as u64 == expected,
                "Expected {expected} non-nullable integer list indices, got {} of type {}",
                array.len(),
                array.dtype()
            );
            array
                .clone()
                .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
                .execute::<PrimitiveArray>(exec_ctx)
        };

        let offsets_u64 = to_u64(&offsets_arr, selection.offsets.len(), ctx)?;
        let sizes_u64 = sizes_arr
            .as_ref()
            .map(|s| to_u64(s, selection.parents.len(), ctx))
            .transpose()?;
        let parent_runs = selection.parents.to_runs_vec();
        let element_count = Self::physical_count(elements)?;

        let compacted = resolve_list_rows(
            &parent_runs,
            match &sizes_u64 {
                Some(sizes) => ListMappingSlice::Views {
                    offsets: offsets_u64.as_slice::<u64>(),
                    sizes: sizes.as_slice::<u64>(),
                },
                None => ListMappingSlice::Offsets(offsets_u64.as_slice::<u64>()),
            },
            valid_bits.as_ref(),
            element_count,
        )?;

        let packed_mapping = match compacted.mapping {
            CompactedListMapping::RebasedOffsets { base } => {
                if base == 0 {
                    ListMapping::Offsets(offsets_arr)
                } else {
                    let base_arr = ConstantArray::new(base, offsets_arr.len())
                        .into_array()
                        .cast(offsets_arr.dtype().clone())?;
                    ListMapping::Offsets(offsets_arr.numeric(base_arr, NumericOperator::Sub)?)
                }
            }
            CompactedListMapping::Offsets(positions) => ListMapping::Offsets(
                PrimitiveArray::from_iter(positions)
                    .into_array()
                    .cast(offsets_arr.dtype().clone())?,
            ),
            CompactedListMapping::Views { offsets, sizes } => {
                let sizes_dtype = sizes_arr
                    .as_ref()
                    .ok_or_else(|| vortex_err!("Missing list sizes array"))?
                    .dtype()
                    .clone();
                ListMapping::Views {
                    offsets: PrimitiveArray::from_iter(offsets)
                        .into_array()
                        .cast(offsets_arr.dtype().clone())?,
                    sizes: PrimitiveArray::from_iter(sizes)
                        .into_array()
                        .cast(sizes_dtype)?,
                }
            }
        };

        Ok(ResolvedMergeList {
            elem_rows: compacted.elem_rows,
            mapping: packed_mapping,
            validity: val,
        })
    }

    /// Decodes leaf chunks for a list of projected columns `proj_fids` directly into `out_cols`
    /// (`out_cols[i]` = chunks for `proj_fids[i]`), completely skipping intermediate `StructArray`
    /// and `ChunkedArray` construction and `swizzle_struct` transpositions!
    #[expect(clippy::too_many_arguments)]
    pub(super) fn decode_projected_col_chunks(
        plan: &Plan,
        rows: &RowSet,
        proj_fids: &[FieldOrdinal],
        column_selection: &ColumnSelection,
        source_idx: usize,
        lists: &MergeListCache,
        bufs: &ReadBuffers,
        canonical_slots: &CanonicalSlots,
        col_cache: &mut ColumnCache,
        ctx: &mut ExecutionCtx,
        out_cols: &mut [Vec<ArrayRef>],
    ) -> VortexResult<()> {
        Self::decode_projected_col_chunks_at(
            plan,
            rows,
            proj_fids,
            column_selection,
            source_idx,
            &PlanPath::root(),
            lists,
            bufs,
            canonical_slots,
            col_cache,
            ctx,
            out_cols,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn decode_projected_col_chunks_at(
        plan: &Plan,
        rows: &RowSet,
        proj_fids: &[FieldOrdinal],
        column_selection: &ColumnSelection,
        source_idx: usize,
        path: &PlanPath,
        lists: &MergeListCache,
        bufs: &ReadBuffers,
        canonical_slots: &CanonicalSlots,
        col_cache: &mut ColumnCache,
        ctx: &mut ExecutionCtx,
        out_cols: &mut [Vec<ArrayRef>],
    ) -> VortexResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        match plan {
            Plan::Leaf(_) | Plan::Dict { .. } | Plan::List { .. } => {
                if let Some(slot) = out_cols.first_mut() {
                    Self::decode_scalar_col_chunks_at(
                        plan,
                        rows,
                        source_idx,
                        path,
                        lists,
                        bufs,
                        canonical_slots,
                        col_cache,
                        ctx,
                        slot,
                    )?;
                }
                Ok(())
            }
            Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Visibility { data, .. } => Self::decode_projected_col_chunks_at(
                data,
                rows,
                proj_fids,
                column_selection,
                source_idx,
                path,
                lists,
                bufs,
                canonical_slots,
                col_cache,
                ctx,
                out_cols,
            ),
            Plan::Struct { fields, .. } => {
                let masks = column_selection.to_field_masks(fields.dtype());
                let projected = fields.field_plans(&masks)?;
                for (idx, child) in projected {
                    if let Some(pos) = proj_fids.iter().position(|f| f.0 == idx) {
                        Self::decode_scalar_col_chunks_at(
                            &child,
                            rows,
                            source_idx,
                            &path.push(PlanStep::Field(idx)),
                            lists,
                            bufs,
                            canonical_slots,
                            col_cache,
                            ctx,
                            &mut out_cols[pos],
                        )?;
                    }
                }
                Ok(())
            }
            Plan::Concat(seq) => {
                for part in seq.selected(rows) {
                    let part = part?;
                    // A format cache key is local to its physical partition.
                    col_cache.clear();
                    let child = part.partition_plan(None)?;
                    Self::decode_projected_col_chunks_at(
                        &child,
                        &part.local_rows,
                        proj_fids,
                        column_selection,
                        source_idx,
                        &path.push(PlanStep::Child(part.index)),
                        lists,
                        bufs,
                        canonical_slots,
                        col_cache,
                        ctx,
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

    #[cfg(test)]
    pub(crate) fn decode_scalar_col_chunks(
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
        canonical_slots: &CanonicalSlots,
        col_cache: &mut ColumnCache,
        out_chunks: &mut Vec<ArrayRef>,
    ) -> VortexResult<()> {
        let lists = MergeListCache::default();
        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        Self::decode_scalar_col_chunks_at(
            plan,
            rows,
            0,
            &PlanPath::root(),
            &lists,
            bufs,
            canonical_slots,
            col_cache,
            &mut ctx,
            out_chunks,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn decode_scalar_col_chunks_at(
        plan: &Plan,
        rows: &RowSet,
        source_idx: usize,
        path: &PlanPath,
        lists: &MergeListCache,
        bufs: &ReadBuffers,
        canonical_slots: &CanonicalSlots,
        col_cache: &mut ColumnCache,
        ctx: &mut ExecutionCtx,
        out_chunks: &mut Vec<ArrayRef>,
    ) -> VortexResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        match plan {
            Plan::Leaf(leaf) => {
                let mut cx = DecodeContext::new(canonical_slots, col_cache);
                out_chunks.push(leaf.decode(rows, bufs, &mut cx)?);
                Ok(())
            }
            Plan::Visibility { .. } => {
                vortex_bail!("Merge cannot align row restrictions nested inside a column")
            }
            Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => {
                Self::decode_scalar_col_chunks_at(
                    data,
                    rows,
                    source_idx,
                    path,
                    lists,
                    bufs,
                    canonical_slots,
                    col_cache,
                    ctx,
                    out_chunks,
                )
            }
            Plan::Dict { codes, values, .. } => {
                let mut code_chunks = Vec::new();
                Self::decode_scalar_col_chunks_at(
                    codes,
                    rows,
                    source_idx,
                    &path.push(PlanStep::DictCodes),
                    lists,
                    bufs,
                    canonical_slots,
                    col_cache,
                    ctx,
                    &mut code_chunks,
                )?;
                let val_rows = values.dictionary_value_rows()?;
                let mut val_chunks = Vec::new();
                Self::decode_scalar_col_chunks_at(
                    values,
                    &val_rows,
                    source_idx,
                    &path.push(PlanStep::DictValues),
                    lists,
                    bufs,
                    canonical_slots,
                    col_cache,
                    ctx,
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
                let field_plans = fields.field_plans(&all_masks)?;
                let mut col_arrays = Vec::with_capacity(field_plans.len());
                let mut names = Vec::with_capacity(field_plans.len());
                for (f_idx, f_plan) in field_plans {
                    let mut sub_chunks = Vec::new();
                    Self::decode_scalar_col_chunks_at(
                        &f_plan,
                        rows,
                        source_idx,
                        &path.push(PlanStep::Field(f_idx)),
                        lists,
                        bufs,
                        canonical_slots,
                        col_cache,
                        ctx,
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
                    match Self::decode_struct_validity(
                        plan,
                        rows,
                        bufs,
                        canonical_slots,
                        col_cache,
                        ctx,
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
                dtype,
                mapping,
                elements,
                validity,
            } => {
                let resolved = match lists.get(source_idx, path, rows) {
                    Some(existing) => existing.clone(),
                    None => Self::resolve_single_list(
                        *row_count,
                        dtype,
                        mapping,
                        elements,
                        validity.as_deref(),
                        rows,
                        source_idx,
                        path,
                        lists,
                        bufs,
                        canonical_slots,
                        col_cache,
                        ctx,
                    )?,
                };
                let elem_arr = if resolved.elem_rows.is_empty() {
                    Canonical::try_empty(elements.dtype())?.into_array()
                } else {
                    let mut elem_chunks = Vec::new();
                    Self::decode_scalar_col_chunks_at(
                        elements,
                        &resolved.elem_rows,
                        source_idx,
                        &path.push(PlanStep::ListElements),
                        lists,
                        bufs,
                        canonical_slots,
                        col_cache,
                        ctx,
                        &mut elem_chunks,
                    )?;
                    if elem_chunks.is_empty() {
                        Canonical::try_empty(elements.dtype())?.into_array()
                    } else if elem_chunks.len() == 1 {
                        elem_chunks.remove(0)
                    } else {
                        ChunkedArray::try_new(elem_chunks, elements.dtype().clone())?.into_array()
                    }
                };
                vortex_ensure!(
                    elem_arr.len() as u64 == resolved.elem_rows.len(),
                    "List element selection changed cardinality"
                );
                out_chunks.push(
                    resolved
                        .mapping
                        .assemble(elem_arr, resolved.validity, ctx)?,
                );
                Ok(())
            }
            Plan::Concat(seq) => {
                for part in seq.selected(rows) {
                    let part = part?;
                    // A format cache key is local to its physical partition.
                    col_cache.clear();
                    let child = part.partition_plan(None)?;
                    Self::decode_scalar_col_chunks_at(
                        &child,
                        &part.local_rows,
                        source_idx,
                        &path.push(PlanStep::Child(part.index)),
                        lists,
                        bufs,
                        canonical_slots,
                        col_cache,
                        ctx,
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
            Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Visibility { data, .. } => {
                Self::decode_struct_validity(data, rows, bufs, canonical_slots, col_cache, exec_ctx)
            }
            Plan::Struct { fields, .. } => {
                let Some(val_plan) = fields.validity()? else {
                    return Ok(None);
                };
                let mut chunks = Vec::new();
                let lists = MergeListCache::default();
                Self::decode_scalar_col_chunks_at(
                    &val_plan,
                    rows,
                    0,
                    &PlanPath::root_validity(),
                    &lists,
                    bufs,
                    canonical_slots,
                    col_cache,
                    exec_ctx,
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
            Plan::Concat(seq) => {
                let mut parts = Vec::new();
                let mut saw_validity = false;
                for part in seq.selected(rows) {
                    let part = part?;
                    // A format cache key is local to its physical partition.
                    col_cache.clear();
                    let child = part.partition_plan(None)?;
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
