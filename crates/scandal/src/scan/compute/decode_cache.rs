//! Physical state for one row selection. It has no scheduler, morsel or request lifetime.
//! A scan can bind field slots. A probe can still use the same physical paths,
//! including synthesized children and list coordinate changes.
use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;
#[cfg(any(feature = "probe", feature = "merge"))]
use vortex_array::ExecutionCtx;
use vortex_array::dtype::FieldPath;
use vortex_error::VortexResult;

use crate::compile::ScanProgram;
use crate::io::IoRequest;
use crate::morsel::ColumnCache;
use crate::plan::{FieldMask, FieldOrdinal, LeafNode, Plan, ReadBuffers, ReadDiscovery, RowSet};

#[cfg(any(feature = "probe", feature = "merge"))]
use super::decode::{DecodeBindings, decode_selection};
use super::fields::ProjectedFields;
#[cfg(any(feature = "probe", feature = "merge"))]
use super::lists::resolve_lists;
use super::lists::{ListMetadata, ResolvedList};
use super::{
    AsyncLeafCacheKey, PendingAsyncLeaf, PlanPath, PlanStep, ReadCandidate, step_list_element_masks,
};

/// Consumers select which physical dependencies to retain during one traversal.
pub(crate) trait DecodeInputCollector {
    fn leaf(&mut self, _leaf: &dyn LeafNode, _rows: &RowSet, _path: &PlanPath) -> VortexResult<()> {
        Ok(())
    }
    fn async_leaf(&mut self, _node: impl FnOnce() -> PendingAsyncLeaf) {}
    fn unresolved_list(&mut self) {}
    fn include_root_validity(&self) -> bool {
        true
    }
}

/// One pass over the physical dependencies needed for decoding. Scan and merge
/// share the same synchronous reads. Only projection retains async work.
pub(crate) struct InputReads<'a> {
    buffers: &'a ReadBuffers,
    reads: &'a mut Vec<IoRequest>,
    pub(crate) lists: bool,
    pub(crate) revisit: bool,
    pub(crate) include_root_validity: bool,
    pub(super) pending_async: bool,
    pub(in crate::scan) candidates: Option<&'a mut Vec<ReadCandidate>>,
    pub(super) async_leaves: Option<&'a mut Vec<PendingAsyncLeaf>>,
}

impl<'a> InputReads<'a> {
    pub(crate) fn new(buffers: &'a ReadBuffers, reads: &'a mut Vec<IoRequest>) -> Self {
        Self {
            buffers,
            reads,
            lists: false,
            revisit: false,
            include_root_validity: true,
            pending_async: false,
            async_leaves: None,
            candidates: None,
        }
    }
}

impl DecodeInputCollector for InputReads<'_> {
    fn leaf(&mut self, leaf: &dyn LeafNode, rows: &RowSet, _: &PlanPath) -> VortexResult<()> {
        let discovery = leaf.collect_fetches_with_buffers(rows, self.buffers, self.reads)?;
        self.revisit |= discovery != ReadDiscovery::Complete;
        if let ReadDiscovery::Conditional(target) = discovery
            && let Some(candidates) = &mut self.candidates
        {
            candidates.push(ReadCandidate::Conditional(target));
        }
        Ok(())
    }

    fn async_leaf(&mut self, node: impl FnOnce() -> PendingAsyncLeaf) {
        self.pending_async = true;
        if let Some(leaves) = &mut self.async_leaves {
            leaves.push(node());
        }
    }

    fn unresolved_list(&mut self) {
        self.lists = true;
    }

    fn include_root_validity(&self) -> bool {
        self.include_root_validity
    }
}

impl DecodeInputCollector for Vec<PendingAsyncLeaf> {
    fn async_leaf(&mut self, node: impl FnOnce() -> PendingAsyncLeaf) {
        self.push(node());
    }
}

#[derive(Debug, Default)]
pub(crate) struct DecodeCache {
    pub(crate) col_cache: ColumnCache,
    async_leaf_cache: FxHashMap<PlanPath, Vec<(RowSet, Vec<FieldMask>, ArrayRef)>>,
    list_resolved: FxHashMap<PlanPath, Vec<(RowSet, ResolvedList)>>,
}

impl DecodeCache {
    pub(in crate::scan) fn is_empty(&self) -> bool {
        self.col_cache.is_empty()
            && self.async_leaf_cache.is_empty()
            && self.list_resolved.is_empty()
    }

    /// A column can be searched directly only if it is independently
    /// readable. Values hidden by parent validity need not be ordered.
    #[cfg(feature = "probe")]
    pub(crate) fn direct_column(
        plan: &Arc<Plan>,
        masks: &[FieldMask],
        col: FieldOrdinal,
    ) -> VortexResult<Option<Arc<Plan>>> {
        match plan.as_ref() {
            Plan::Leaf(_) | Plan::Concat(_) if col.0 == 0 && !plan.dtype().is_struct() => {
                Ok(Some(Arc::clone(plan)))
            }
            Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => {
                Self::direct_column(data, masks, col)
            }
            Plan::Struct { fields, row_count } if fields.validity()?.is_none() => {
                let projected =
                    ProjectedFields::resolve(fields.as_ref(), *row_count, masks, None, None)?;
                let Some((_, child)) = projected.singles.iter().find(|(i, _)| *i == col.0) else {
                    return Ok(None);
                };
                if child.dtype().is_struct() {
                    return Ok(None);
                }
                Self::direct_column(child, &[FieldMask::All], FieldOrdinal(0))
            }
            _ => Ok(None),
        }
    }

    #[cfg(any(feature = "probe", feature = "merge"))]
    pub(crate) fn decode(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        buffers: &ReadBuffers,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        decode_selection(
            self,
            DecodeBindings::positional(),
            plan,
            rows,
            buffers,
            masks,
            &PlanPath::root(),
            None,
            ctx,
        )
    }

    #[cfg(feature = "merge")]
    pub(crate) fn decode_without_root_validity(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        buffers: &ReadBuffers,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        decode_selection(
            self,
            DecodeBindings::positional().without_root_validity(),
            plan,
            rows,
            buffers,
            masks,
            &PlanPath::root(),
            None,
            ctx,
        )
    }

    #[cfg(any(feature = "probe", feature = "merge"))]
    pub(crate) fn resolve_lists(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        buffers: &ReadBuffers,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        resolve_lists(
            self,
            DecodeBindings::positional(),
            plan,
            rows,
            masks,
            &PlanPath::root(),
            false,
            buffers,
            ctx,
        )
    }

    pub(crate) fn insert_async_leaf(
        &mut self,
        (path, rows, masks): AsyncLeafCacheKey,
        array: ArrayRef,
    ) {
        self.async_leaf_cache
            .entry(path)
            .or_default()
            .push((rows, masks, array));
    }

    pub(super) fn async_leaf(
        &self,
        path: &PlanPath,
        rows: &RowSet,
        masks: &[FieldMask],
    ) -> Option<&ArrayRef> {
        self.async_leaf_cache
            .get(path)?
            .iter()
            .find(|(r, m, _)| r == rows && m.as_slice() == masks)
            .map(|(_, _, array)| array)
    }

    #[inline]
    pub(crate) fn get_resolved_list(
        &self,
        plan_path: &PlanPath,
        rows: &RowSet,
    ) -> Option<&ResolvedList> {
        self.list_resolved
            .get(plan_path)
            .and_then(|entries| entries.iter().find(|(r, _)| r == rows).map(|(_, v)| v))
    }

    #[inline]
    pub(crate) fn insert_resolved_list(
        &mut self,
        plan_path: PlanPath,
        rows: RowSet,
        resolved: ResolvedList,
    ) {
        let entries = self.list_resolved.entry(plan_path).or_default();
        if let Some((_, existing)) = entries.iter_mut().find(|(r, _)| r == &rows) {
            *existing = resolved;
        } else {
            entries.push((rows, resolved));
        }
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn collect_inputs(
        &self,
        program: Option<&ScanProgram>,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        plan_path: &PlanPath,
        cur_path: Option<&FieldPath>,
        out: &mut impl DecodeInputCollector,
    ) -> VortexResult<()> {
        let is_root = cur_path.is_some_and(FieldPath::is_root);
        match plan {
            Plan::Leaf(leaf) => {
                let cached = is_root
                    && program.is_some_and(|program| {
                        self.col_cache
                            .get(program.slot_for_field_ordinal(FieldOrdinal(0)), rows)
                            .is_some()
                    });
                if !cached && (program.is_none() || !masks.is_empty()) && !rows.is_empty() {
                    out.leaf(leaf.as_ref(), rows, plan_path)?;
                }
                Ok(())
            }
            Plan::Struct { fields, row_count } => {
                let projected = ProjectedFields::resolve(
                    fields.as_ref(),
                    *row_count,
                    masks,
                    cur_path,
                    program,
                )?;
                for (index, child) in &projected.singles {
                    let field = projected.field(*index)?;
                    if field
                        .slot
                        .is_some_and(|slot| self.col_cache.has(slot, rows))
                    {
                        continue;
                    }
                    self.collect_inputs(
                        program,
                        child,
                        rows,
                        &field.masks,
                        &plan_path.push(field.step()),
                        field.path.as_ref(),
                        out,
                    )?;
                }
                if (out.include_root_validity() || !plan_path.is_root_struct())
                    && let Some(val_plan) = fields.validity()?
                {
                    let val_plan_path = plan_path.push(PlanStep::StructValidity);
                    self.collect_inputs(
                        program,
                        &val_plan,
                        rows,
                        &[FieldMask::All],
                        &val_plan_path,
                        None,
                        out,
                    )?;
                }
                Ok(())
            }
            Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Visibility { data, .. } => {
                self.collect_inputs(program, data, rows, masks, plan_path, cur_path, out)
            }
            Plan::Concat(seq) => {
                for part in seq.selected(rows) {
                    let part = part?;
                    let child = part.partition_plan(None)?;
                    self.collect_inputs(
                        program,
                        &child,
                        &part.local_rows,
                        masks,
                        &plan_path.push(PlanStep::Child(part.index)),
                        cur_path,
                        out,
                    )?;
                }
                Ok(())
            }
            Plan::Dict { codes, values, .. } => {
                if program.is_some() && masks.is_empty() {
                    return Ok(());
                }
                let codes_path = plan_path.push(PlanStep::DictCodes);
                self.collect_inputs(
                    program,
                    codes,
                    rows,
                    &[FieldMask::All],
                    &codes_path,
                    None,
                    out,
                )?;
                let val_rows = values.dictionary_value_rows()?;
                let values_path = plan_path.push(PlanStep::DictValues);
                self.collect_inputs(program, values, &val_rows, masks, &values_path, None, out)
            }
            Plan::List {
                row_count,
                mapping,
                elements,
                validity,
                ..
            } => {
                if masks.is_empty() || rows.is_empty() {
                    return Ok(());
                }
                if let Some(resolved) = self.get_resolved_list(plan_path, rows) {
                    if !resolved.elem_rows.is_empty() {
                        let elem_rows = resolved.elem_rows.clone();
                        let elem_masks = step_list_element_masks(masks);
                        let elem_path = plan_path.push(PlanStep::ListElements);
                        return self.collect_inputs(
                            program,
                            elements,
                            &elem_rows,
                            &elem_masks,
                            &elem_path,
                            None,
                            out,
                        );
                    }
                    return Ok(());
                }
                out.unresolved_list();
                let selected = mapping.select(rows, *row_count)?;
                ListMetadata::new(mapping, &selected, validity.as_deref())
                    .collect(self, program, plan_path, out)?;
                Ok(())
            }
            Plan::AsyncLeaf(async_leaf) => {
                if self.async_leaf(plan_path, rows, masks).is_none() {
                    out.async_leaf(|| {
                        (
                            (plan_path.clone(), rows.clone(), masks.to_vec()),
                            Arc::clone(async_leaf),
                        )
                    });
                }
                Ok(())
            }
            Plan::Lazy(_) | Plan::Empty { .. } => Ok(()),
        }
    }
}
