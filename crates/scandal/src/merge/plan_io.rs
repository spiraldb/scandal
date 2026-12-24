//! Sans-IO `Plan` read collection and column decoding for `Merge`, delegating plan traversal
//! and two-phase `Plan::List` resolution to core [`DecodeCache`].

use std::borrow::Cow;
use std::ops::Range;

use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, Chunked, ChunkedArray, Struct};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BitBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::kernel::{ProbeKey, SortOrder, ZoneKeySpan};
use crate::plan::ordered::OrderedWindow;
use crate::plan::{
    ColumnSelection, FieldOrdinal, IoRequest, Plan, PreloadedDeletes, ReadBuffers, RowSet,
};
use crate::scan::compute::{DecodeCache, InputReads, PlanPath};

/// `Plan` inspection, `IoRequest` collection, and column decoding for `Merge`.
pub(crate) struct MergePlanIo;

type RunZones<K> = Vec<(Range<u64>, Option<ZoneKeySpan<K>>)>;

/// Per-window per-source [`DecodeCache`] pool bridging Phase 1 (list offsets/validity)
/// and Phase 2 (list elements + final column decode) across all sources in a merge phase.
#[derive(Debug, Default)]
pub(super) struct MergeListCache {
    caches: Vec<DecodeCache>,
    unresolved: bool,
    revisit: bool,
}

impl MergeListCache {
    #[inline]
    pub(super) const fn has_unresolved(&self) -> bool {
        self.unresolved || self.revisit
    }

    pub(super) fn collect<'a>(
        &mut self,
        sources: impl Iterator<Item = (usize, &'a Plan, &'a RowSet)>,
        columns: &ColumnSelection,
        include_validity: bool,
        buffers: &ReadBuffers,
    ) -> VortexResult<Vec<IoRequest>> {
        let mut requests = Vec::new();
        if include_validity || !columns.is_empty() {
            for (source, plan, rows) in sources {
                MergePlanIo::collect_plan_reads_with_lists(
                    plan,
                    rows,
                    columns,
                    include_validity && plan.dtype().is_nullable(),
                    source,
                    self,
                    buffers,
                    &mut requests,
                )?;
            }
        }
        Ok(requests)
    }

    /// Keys and winning payloads obey the same dependency ordering. Resolve
    /// resident list mappings, then let their children discover the next wave.
    pub(super) fn advance<'a>(
        &mut self,
        sources: impl Iterator<Item = (usize, &'a Plan, &'a RowSet)> + Clone,
        columns: &ColumnSelection,
        include_validity: bool,
        buffers: &mut ReadBuffers,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Vec<IoRequest>>> {
        while self.has_unresolved() {
            let before = buffers.len();
            let mut resolved = false;
            if self.unresolved {
                for (source, plan, rows) in sources.clone() {
                    resolved |= MergePlanIo::resolve_plan_lists(
                        plan, rows, columns, source, self, buffers, ctx,
                    )?;
                }
            }
            self.clear_unresolved();
            let requests = self.collect(sources.clone(), columns, include_validity, buffers)?;
            let missing = buffers.prepare_reads_in_place(requests).into_required();
            if !missing.is_empty() {
                return Ok(Some(missing));
            }
            if !resolved && buffers.len() == before && self.unresolved && !self.revisit {
                vortex_bail!("merge list resolution made no progress");
            }
        }
        Ok(None)
    }

    #[inline]
    pub(super) fn clear_unresolved(&mut self) {
        self.unresolved = false;
        self.revisit = false;
    }

    fn cache_mut(&mut self, source_idx: usize) -> &mut DecodeCache {
        if self.caches.len() <= source_idx {
            self.caches
                .resize_with(source_idx + 1, DecodeCache::default);
        }
        &mut self.caches[source_idx]
    }
}

fn push_scalar_chunks(array: ArrayRef, out: &mut Vec<ArrayRef>) {
    if let Some(chunked) = array.as_opt::<Chunked>() {
        for chunk in chunked.chunks() {
            push_scalar_chunks(chunk.clone(), out);
        }
    } else {
        out.push(array);
    }
}

fn visit_struct_chunks(
    array: &ArrayRef,
    f: &mut impl FnMut(vortex_array::ArrayView<'_, Struct>) -> VortexResult<()>,
) -> VortexResult<()> {
    if let Some(chunked) = array.as_opt::<Chunked>() {
        for chunk in chunked.chunks() {
            visit_struct_chunks(&chunk, f)?;
        }
        Ok(())
    } else if let Some(st) = array.as_opt::<Struct>() {
        f(st)
    } else {
        vortex_bail!(
            "Expected StructArray chunk in Merge decode, got {}",
            array.dtype()
        )
    }
}

impl MergePlanIo {
    pub(super) fn key_sources(
        windows: &[Option<OrderedWindow>],
    ) -> impl Iterator<Item = (usize, &Plan, &RowSet)> + Clone {
        windows.iter().enumerate().filter_map(|(index, window)| {
            window.as_ref().map(|w| (index, w.plan.as_ref(), &w.rows))
        })
    }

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
            &ReadBuffers::empty(),
            out,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn collect_plan_reads_with_lists(
        plan: &Plan,
        rows: &RowSet,
        cols: &ColumnSelection,
        include_struct_validity: bool,
        source_idx: usize,
        lists: &mut MergeListCache,
        buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let masks = cols.to_field_masks(plan.dtype());
        let mut collector = InputReads::new(buffers, out);
        collector.include_root_validity = include_struct_validity;
        lists.cache_mut(source_idx).collect_inputs(
            None,
            plan,
            rows,
            &masks,
            &PlanPath::root(),
            None,
            &mut collector,
        )?;
        lists.unresolved |= collector.lists;
        lists.revisit |= collector.revisit;
        Ok(())
    }

    /// Resolves one level of `Plan::List` metadata (offsets/sizes/validity for `rows` only)
    /// into minimal element `RowSet`s stored inside `lists` (backed by [`DecodeCache`]).
    pub(super) fn resolve_plan_lists(
        plan: &Plan,
        rows: &RowSet,
        cols: &ColumnSelection,
        source_idx: usize,
        lists: &mut MergeListCache,
        bufs: &ReadBuffers,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        if rows.is_empty() {
            return Ok(false);
        }
        let masks = cols.to_field_masks(plan.dtype());
        let cache = lists.cache_mut(source_idx);
        cache.col_cache.clear();
        cache.resolve_lists(plan, rows, &masks, bufs, ctx)
    }

    /// Decodes projected columns `proj_fids` into `out_cols` (`out_cols[i]` = chunks for
    /// `proj_fids[i]`), optionally returning the combined root struct validity when
    /// `include_struct_validity` is true and the root struct is nullable.
    #[expect(clippy::too_many_arguments)]
    pub(super) fn decode_projected_col_chunks(
        plan: &Plan,
        rows: &RowSet,
        proj_fids: &[FieldOrdinal],
        column_selection: &ColumnSelection,
        include_struct_validity: bool,
        source_idx: usize,
        lists: &mut MergeListCache,
        bufs: &ReadBuffers,
        ctx: &mut ExecutionCtx,
        out_cols: &mut [Vec<ArrayRef>],
    ) -> VortexResult<Option<BoolArray>> {
        if rows.is_empty() {
            return Ok(None);
        }
        let masks = column_selection.to_field_masks(plan.dtype());
        let cache = lists.cache_mut(source_idx);
        cache.col_cache.clear();
        let decoded = if include_struct_validity {
            cache.decode(plan, rows, &masks, bufs, ctx)?
        } else {
            cache.decode_without_root_validity(plan, rows, &masks, bufs, ctx)?
        };

        if let Some(sf) = plan.dtype().as_struct_fields_opt() {
            let need_validity = include_struct_validity && plan.dtype().is_nullable();
            let mut validity_parts: Vec<ArrayRef> = Vec::new();
            let mut saw_validity = false;
            visit_struct_chunks(&decoded, &mut |st| {
                for (pos, fid) in proj_fids.iter().enumerate() {
                    let name = sf.field_name(fid.0).ok_or_else(|| {
                        vortex_err!("Merge field ordinal {} out of bounds", fid.0)
                    })?;
                    out_cols[pos].push(st.unmasked_field_by_name(name)?.clone());
                }
                if need_validity {
                    match st.struct_validity() {
                        Validity::Array(arr) => {
                            saw_validity = true;
                            validity_parts.push(arr);
                        }
                        Validity::AllInvalid => {
                            saw_validity = true;
                            validity_parts.push(
                                BoolArray::new(
                                    BitBuffer::new_unset(st.len()),
                                    Validity::NonNullable,
                                )
                                .into_array(),
                            );
                        }
                        Validity::NonNullable | Validity::AllValid => {
                            validity_parts.push(
                                BoolArray::new(BitBuffer::new_set(st.len()), Validity::NonNullable)
                                    .into_array(),
                            );
                        }
                    }
                }
                Ok(())
            })?;
            if saw_validity && !validity_parts.is_empty() {
                let combined = if validity_parts.len() == 1 {
                    validity_parts.remove(0)
                } else {
                    ChunkedArray::try_new(validity_parts, DType::Bool(Nullability::NonNullable))?
                        .into_array()
                };
                return Ok(Some(combined.execute::<BoolArray>(ctx)?));
            }
            return Ok(None);
        }

        if let Some(slot) = out_cols.first_mut() {
            push_scalar_chunks(decoded, slot);
        }
        Ok(None)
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
}

#[cfg(test)]
mod tests;
