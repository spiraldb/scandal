use vortex_array::ExecutionCtx;
use vortex_array::dtype::Nullability;
use vortex_array::validity::Validity;
use vortex_error::VortexResult;

use super::decode::{DecodeBindings, decode_selection};
use super::fields::ProjectedFields;
use super::{DecodeCache, DecodeInputCollector};
use crate::compile::ScanProgram;
use crate::io::IoRequest;
use crate::plan::{FieldMask, LeafNode, ListMapping, ListSelection, Plan, ReadBuffers, RowSet};

mod resolve;
pub(crate) use resolve::ResolvedList;

use super::{
    ComputeSnapshot, MorselExecution, PlanPath, PlanStep, dtype_contains_list,
    step_list_element_masks,
};

#[expect(clippy::too_many_arguments)]
pub(crate) fn resolve_ready_lists(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    plan: &Plan,
    rows: &RowSet,
    masks: &[FieldMask],
    is_root: bool,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let plan_path = if is_root {
        PlanPath::root()
    } else {
        PlanPath::sub_root()
    };
    resolve_ready_lists_at_plan_path(
        execution, snapshot, plan, rows, masks, &plan_path, is_root, buffers, exec_ctx,
    )
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn resolve_ready_lists_at_plan_path(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    plan: &Plan,
    rows: &RowSet,
    masks: &[FieldMask],
    plan_path: &PlanPath,
    is_root: bool,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    resolve_lists(
        &mut execution.decode_cache,
        DecodeBindings::scan(snapshot),
        plan,
        rows,
        masks,
        plan_path,
        is_root,
        buffers,
        exec_ctx,
    )
}

#[expect(clippy::too_many_arguments)]
pub(super) fn resolve_lists(
    decode_cache: &mut DecodeCache,
    bindings: DecodeBindings<'_>,
    plan: &Plan,
    rows: &RowSet,
    masks: &[FieldMask],
    plan_path: &PlanPath,
    is_root: bool,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    if masks.is_empty() || rows.is_empty() || !dtype_contains_list(plan.dtype()) {
        return Ok(false);
    }
    match plan {
        Plan::Leaf(_) | Plan::AsyncLeaf(_) | Plan::Lazy(_) | Plan::Empty { .. } => Ok(false),
        Plan::Zoned { data, .. } | Plan::Indexed { data, .. } | Plan::Visibility { data, .. } => {
            resolve_lists(
                decode_cache,
                bindings,
                data,
                rows,
                masks,
                plan_path,
                is_root,
                buffers,
                exec_ctx,
            )
        }
        Plan::Struct { fields, row_count } => {
            let root = crate::plan::FieldPath::root();
            let projection = ProjectedFields::resolve(
                fields.as_ref(),
                *row_count,
                masks,
                is_root.then_some(&root),
                bindings.program,
            )?;
            let mut resolved_any = false;
            for (idx, child) in &projection.singles {
                let field = projection.field(*idx)?;
                if field
                    .slot
                    .is_some_and(|slot| decode_cache.col_cache.has(slot, rows))
                {
                    continue;
                }
                let next_plan_path = plan_path.push(field.step());
                if resolve_lists(
                    decode_cache,
                    bindings,
                    child,
                    rows,
                    &field.masks,
                    &next_plan_path,
                    false,
                    buffers,
                    exec_ctx,
                )? {
                    resolved_any = true;
                }
            }
            Ok(resolved_any)
        }
        Plan::Concat(seq) => {
            let mut resolved_any = false;
            for part in seq.selected(rows) {
                let part = part?;
                let child = part.partition_plan(None)?;
                resolved_any |= resolve_lists(
                    decode_cache,
                    bindings,
                    &child,
                    &part.local_rows,
                    masks,
                    &plan_path.push(PlanStep::Child(part.index)),
                    is_root,
                    buffers,
                    exec_ctx,
                )?;
            }
            Ok(resolved_any)
        }
        Plan::Dict { codes, values, .. } => {
            let codes_path = plan_path.push(PlanStep::DictCodes);
            let mut resolved_any = resolve_lists(
                decode_cache,
                bindings,
                codes,
                rows,
                &[FieldMask::All],
                &codes_path,
                false,
                buffers,
                exec_ctx,
            )?;
            let val_rows = values.dictionary_value_rows()?;
            let values_path = plan_path.push(PlanStep::DictValues);
            if resolve_lists(
                decode_cache,
                bindings,
                values,
                &val_rows,
                masks,
                &values_path,
                false,
                buffers,
                exec_ctx,
            )? {
                resolved_any = true;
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
            if let Some(existing) = decode_cache.get_resolved_list(plan_path, rows) {
                if existing.elem_rows.is_empty() {
                    return Ok(false);
                }
                let elem_rows = existing.elem_rows.clone();
                let elem_masks = step_list_element_masks(masks);
                let elem_path = plan_path.push(PlanStep::ListElements);
                return resolve_lists(
                    decode_cache,
                    bindings,
                    elements,
                    &elem_rows,
                    &elem_masks,
                    &elem_path,
                    false,
                    buffers,
                    exec_ctx,
                );
            }

            let selected = mapping.select(rows, *row_count)?;
            let inputs = ListMetadata::new(mapping, &selected, validity.as_deref());
            if !inputs.ready(decode_cache, bindings.program, plan_path, buffers)? {
                return Ok(false);
            }
            let mut decode = |&(step, plan, rows): &Column<'_>| {
                decode_selection(
                    decode_cache,
                    bindings,
                    plan,
                    rows,
                    buffers,
                    &[FieldMask::All],
                    &plan_path.push(step),
                    None,
                    exec_ctx,
                )
            };
            let indices = inputs.indices.try_map(&mut decode)?;
            let validity = match inputs.validity.as_ref() {
                Some(column) => Validity::Array(decode(column)?),
                None if dtype.nullability() == Nullability::Nullable => Validity::AllValid,
                None => Validity::NonNullable,
            };
            let resolved = ResolvedList::new(
                &selected,
                indices,
                validity,
                elements.require_exact_physical_rows("List element coordinates")?,
                exec_ctx,
            )?;
            decode_cache.insert_resolved_list(plan_path.clone(), rows.clone(), resolved);
            Ok(true)
        }
    }
}

struct MetadataInputs<'a> {
    buffers: &'a ReadBuffers,
    requests: Vec<IoRequest>,
    pending: bool,
    revisit: bool,
}

impl DecodeInputCollector for MetadataInputs<'_> {
    fn leaf(&mut self, leaf: &dyn LeafNode, rows: &RowSet, _: &PlanPath) -> VortexResult<()> {
        if leaf.collect_fetches_with_buffers(rows, self.buffers, &mut self.requests)?
            == crate::plan::ReadDiscovery::Revisit
        {
            self.revisit = true;
        }
        Ok(())
    }
    fn async_leaf(&mut self, _: impl FnOnce() -> super::PendingAsyncLeaf) {
        self.pending = true;
    }
}

type Column<'a> = (PlanStep, &'a Plan, &'a RowSet);

/// Give discovery, readiness and decode the same metadata columns, positions
/// and cache identities, even when children are synthesized on demand.
pub(super) struct ListMetadata<'a> {
    indices: ListMapping<Column<'a>>,
    validity: Option<Column<'a>>,
}

impl<'a> ListMetadata<'a> {
    pub(super) fn new(
        mapping: &'a ListMapping,
        selected: &'a ListSelection,
        validity: Option<&'a Plan>,
    ) -> Self {
        let offsets = (
            PlanStep::ListOffsets,
            mapping.offsets().as_ref(),
            &selected.offsets,
        );
        let indices = match mapping.sizes() {
            Some(sizes) => ListMapping::Views {
                offsets,
                sizes: (PlanStep::ListSizes, sizes.as_ref(), &selected.parents),
            },
            None => ListMapping::Offsets(offsets),
        };
        Self {
            indices,
            validity: validity.map(|v| (PlanStep::ListValidity, v, &selected.parents)),
        }
    }

    pub(super) fn collect(
        &self,
        decode_cache: &DecodeCache,
        program: Option<&ScanProgram>,
        path: &PlanPath,
        out: &mut impl DecodeInputCollector,
    ) -> VortexResult<()> {
        for &(step, plan, rows) in self.indices.columns().chain(self.validity.iter()) {
            decode_cache.collect_inputs(
                program,
                plan,
                rows,
                &[FieldMask::All],
                &path.push(step),
                None,
                out,
            )?;
        }
        Ok(())
    }

    pub(super) fn ready(
        &self,
        decode_cache: &DecodeCache,
        program: Option<&ScanProgram>,
        path: &PlanPath,
        buffers: &ReadBuffers,
    ) -> VortexResult<bool> {
        if self.indices.offsets().2.is_empty() {
            return Ok(false);
        }
        let mut inputs = MetadataInputs {
            buffers,
            requests: Vec::new(),
            pending: false,
            revisit: false,
        };
        self.collect(decode_cache, program, path, &mut inputs)?;
        Ok(!inputs.pending
            && !inputs.revisit
            && inputs
                .requests
                .iter()
                .all(|r| buffers.get_request(r).is_some()))
    }
}
