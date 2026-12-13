use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, DictArray, StructArray};
use vortex_array::dtype::{FieldName, FieldNames, FieldPath};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::DecodeCache;
use crate::compile::ScanProgram;
use crate::morsel::CanonicalSlots;
use crate::plan::{ColMask, FieldMask, FieldMaskOps, LeafDecodeContext, Plan, ReadBuffers, RowSet};
use crate::scan::planner::expansion::DeleteAction;

use super::fields::ProjectedFields;
use super::{
    ComputeSnapshot, MorselExecution, PlanPath, PlanStep, masks_for_plan, step_list_element_masks,
};

pub(crate) fn decode_column_plan(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    plan: &Plan,
    rows: &RowSet,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    decode_plan_with_masks(
        execution,
        snapshot,
        plan,
        rows,
        buffers,
        &[FieldMask::All],
        false,
        false,
        exec_ctx,
    )
}

/// No fields are owed. Supply just the cardinality for expressions
/// such as constants that can be evaluated without physical inputs.
pub(super) fn rows_only(rows: &RowSet) -> VortexResult<ArrayRef> {
    Ok(StructArray::try_new(
        FieldNames::empty(),
        Vec::new(),
        usize::try_from(rows.len())?,
        Validity::NonNullable,
    )?
    .into_array())
}

pub(super) fn decode_plan_with_cols(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    rows: &RowSet,
    buffers: &ReadBuffers,
    project_cols: &ColMask,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let plan = execution.morsel.plan.as_ref();
    // A projected struct can still owe its parent validity. For other
    // roots an empty selection didn't request any physical inputs.
    if project_cols.is_empty() && !matches!(plan, Plan::Struct { .. }) {
        return rows_only(rows);
    }
    let masks = masks_for_plan(plan, project_cols);
    let root_path = FieldPath::root();
    let plan_path = PlanPath::root();
    decode_selection(
        &mut execution.decode_cache,
        DecodeBindings::scan(snapshot),
        plan,
        rows,
        buffers,
        &masks,
        &plan_path,
        Some(&root_path),
        true,
        exec_ctx,
    )
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn decode_plan_with_masks(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    plan: &Plan,
    rows: &RowSet,
    buffers: &ReadBuffers,
    masks: &[FieldMask],
    is_root: bool,
    canonicalize_dict_values: bool,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let root_path = FieldPath::root();
    let plan_path = if is_root {
        PlanPath::root()
    } else {
        PlanPath::sub_root()
    };
    decode_plan_at_plan_path(
        execution,
        snapshot,
        plan,
        rows,
        buffers,
        masks,
        &plan_path,
        is_root.then_some(&root_path),
        canonicalize_dict_values,
        exec_ctx,
    )
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn decode_plan_at_plan_path(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    plan: &Plan,
    rows: &RowSet,
    buffers: &ReadBuffers,
    masks: &[FieldMask],
    plan_path: &PlanPath,
    cur_path: Option<&FieldPath>,
    allow_canonicalize: bool,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    decode_selection(
        &mut execution.decode_cache,
        DecodeBindings::scan(snapshot),
        plan,
        rows,
        buffers,
        masks,
        plan_path,
        cur_path,
        allow_canonicalize,
        exec_ctx,
    )
}

/// Scans bind logical slots and expression-specific dictionary policy.
/// Positional consumers only need the physical dictionary cache.
#[derive(Clone, Copy)]
pub(super) struct DecodeBindings<'a> {
    pub(super) canonical_slots: &'a CanonicalSlots,
    pub(super) program: Option<&'a ScanProgram>,
}

impl<'a> DecodeBindings<'a> {
    pub(super) fn scan(snapshot: &'a ComputeSnapshot) -> Self {
        Self {
            canonical_slots: &snapshot.bindings.dictionaries.values,
            program: Some(&snapshot.bindings.program),
        }
    }

    fn project_leaf(
        self,
        array: ArrayRef,
        masks: &[FieldMask],
        is_root: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        if self.program.is_some() {
            return FieldMaskOps::project_leaf(array, masks, is_root, ctx);
        }
        if masks.iter().any(FieldMask::matches_all) {
            return Ok(array);
        }
        let output = FieldMaskOps::project_dtype(array.dtype(), masks);
        FieldMaskOps::project_array(array, &output, true, ctx)
    }

    pub(super) fn positional(canonical_slots: &'a CanonicalSlots) -> Self {
        Self {
            canonical_slots,
            program: None,
        }
    }
}

#[expect(clippy::too_many_arguments)]
pub(super) fn decode_selection(
    decode_cache: &mut DecodeCache,
    bindings: DecodeBindings<'_>,
    plan: &Plan,
    rows: &RowSet,
    buffers: &ReadBuffers,
    masks: &[FieldMask],
    plan_path: &PlanPath,
    cur_path: Option<&FieldPath>,
    allow_canonicalize: bool,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let is_root = cur_path.is_some_and(FieldPath::is_root);
    match plan {
        Plan::Empty { dtype } => {
            let array = Canonical::try_empty(dtype)?.into_array();
            bindings.project_leaf(array, masks, is_root, exec_ctx)
        }
        Plan::Leaf(leaf) => {
            let mut cx =
                LeafDecodeContext::new(bindings.canonical_slots, &mut decode_cache.col_cache);
            let array = leaf.decode(rows, buffers, &mut cx)?;
            bindings.project_leaf(array, masks, is_root, exec_ctx)
        }
        Plan::Struct { fields, row_count } => {
            let projected = ProjectedFields::resolve(
                fields.as_ref(),
                *row_count,
                masks,
                cur_path,
                bindings.program,
            )?;
            let mut assembled: Vec<(usize, FieldName, ArrayRef)> = Vec::new();
            for group in &projected.groups {
                let start = assembled.len();
                for field in &group.fields {
                    let Some(slot) = field.slot else { break };
                    let Some(cached) = decode_cache.col_cache.get_or_materialize(slot, rows)?
                    else {
                        break;
                    };
                    assembled.push((field.index, field.name.clone(), cached));
                }
                if assembled.len() - start == group.fields.len() {
                    continue;
                }
                assembled.truncate(start);
                let array = decode_selection(
                    decode_cache,
                    bindings,
                    &group.plan,
                    rows,
                    buffers,
                    &[FieldMask::All],
                    &plan_path.push(group.step),
                    None,
                    allow_canonicalize,
                    exec_ctx,
                )?;
                let packed = array.execute::<StructArray>(exec_ctx)?;
                // Check the actual order as well as the declared mapping before any cache writes.
                if packed.dtype() != group.plan.dtype()
                    || u64::try_from(packed.len())? != rows.len()
                {
                    vortex_bail!(
                        "Decoded FieldGroup does not match its declared schema or row count"
                    );
                }
                for (field, col) in group.fields.iter().zip(packed.iter_unmasked_fields()) {
                    let col = bindings.project_leaf(col.clone(), &field.masks, false, exec_ctx)?;
                    if is_root && let Some(slot) = field.slot {
                        decode_cache
                            .col_cache
                            .insert(slot, rows.clone(), col.clone());
                    }
                    assembled.push((field.index, field.name.clone(), col));
                }
            }
            let count = assembled.len() + projected.singles.len();
            let mut names = Vec::with_capacity(count);
            let mut cols = Vec::with_capacity(count);
            for (index, child) in &projected.singles {
                let field = projected.field(*index)?;
                let col = if let Some(slot) = field.slot
                    && let Some(cached) = decode_cache.col_cache.get_or_materialize(slot, rows)?
                {
                    cached
                } else {
                    let arr = decode_selection(
                        decode_cache,
                        bindings,
                        child,
                        rows,
                        buffers,
                        &field.masks,
                        &plan_path.push(field.step()),
                        field.path.as_ref(),
                        allow_canonicalize,
                        exec_ctx,
                    )?;
                    if is_root && let Some(slot) = field.slot {
                        decode_cache
                            .col_cache
                            .insert(slot, rows.clone(), arr.clone());
                    }
                    arr
                };
                if projected.groups.is_empty() {
                    names.push(field.name.clone());
                    cols.push(col);
                } else {
                    assembled.push((*index, field.name.clone(), col));
                }
            }
            assembled.sort_unstable_by_key(|(index, _, _)| *index);
            for (_, name, col) in assembled {
                names.push(name);
                cols.push(col);
            }
            let len = cols
                .first()
                .map_or_else(|| usize::try_from(rows.len()).unwrap_or(0), ArrayRef::len);
            let validity = if let Some(val_plan) = fields.validity()? {
                let val_plan_path = plan_path.push(PlanStep::StructValidity);
                let val_arr = decode_selection(
                    decode_cache,
                    bindings,
                    &val_plan,
                    rows,
                    buffers,
                    &[FieldMask::All],
                    &val_plan_path,
                    None,
                    false,
                    exec_ctx,
                )?;
                let bool_arr = val_arr.execute::<BoolArray>(exec_ctx)?;
                Validity::from(bool_arr.to_bit_buffer())
            } else if fields.dtype().is_nullable() {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            let field_names: FieldNames = names.into_iter().collect();
            Ok(StructArray::try_new(field_names, cols, len, validity)?.into_array())
        }
        Plan::Selected { data, restriction }
            if {
                restriction.validate(data)?;
                restriction.apply(rows).len() != rows.len()
            } =>
        {
            vortex_bail!("Nested query selection cannot shift positions within a column")
        }
        Plan::Deleted { deletes, .. }
            if !matches!(
                DeleteAction::choose(deletes.preloaded(), rows),
                DeleteAction::Keep(kept) if kept.len() == rows.len()
            ) =>
        {
            vortex_bail!("Nested deletes cannot remove or shift selected positions within a column")
        }
        Plan::WithFileMetadata { data, .. }
        | Plan::Zoned { data, .. }
        | Plan::Indexed { data, .. }
        | Plan::Selected { data, .. }
        | Plan::Deleted { data, .. } => decode_selection(
            decode_cache,
            bindings,
            data,
            rows,
            buffers,
            masks,
            plan_path,
            cur_path,
            allow_canonicalize,
            exec_ctx,
        ),
        Plan::RowSequence(seq) => {
            let single = seq.partition_count() == 1;
            // Root slots are keyed by local rows, which can coincide in adjacent partitions.
            let isolate_slots = (is_root || bindings.program.is_none()) && !single;
            let mut chunks = Vec::new();
            for part in seq.selected(rows) {
                let part = part?;
                let child = part.materialize(None)?;
                if child.is_proven_empty() {
                    vortex_bail!(
                        "cannot decode selected rows of pruned partition {}",
                        part.index
                    );
                }
                if isolate_slots {
                    decode_cache.col_cache.clear();
                }
                let chunk = decode_selection(
                    decode_cache,
                    bindings,
                    &child,
                    &part.local_rows,
                    buffers,
                    masks,
                    &plan_path.push(PlanStep::Child(part.index)),
                    cur_path,
                    allow_canonicalize,
                    exec_ctx,
                )?;
                if chunk.len() as u64 != part.local_rows.len() {
                    vortex_bail!(
                        "partition {} decoded {} rows for {} selected positions",
                        part.index,
                        chunk.len(),
                        part.local_rows.len()
                    );
                }
                if single {
                    return Ok(chunk);
                }
                if isolate_slots {
                    decode_cache.col_cache.clear();
                }
                chunks.push(chunk);
            }
            match chunks.as_slice() {
                [] => {
                    let dtype = FieldMaskOps::project_dtype(seq.dtype(), masks);
                    Canonical::try_empty(&dtype).map(IntoArray::into_array)
                }
                [_] => Ok(chunks.remove(0)),
                [first, ..] => {
                    let dtype = first.dtype().clone();
                    Ok(ChunkedArray::try_new(chunks, dtype)?.into_array())
                }
            }
        }
        Plan::Dict {
            codes,
            values,
            all_values_referenced,
            share_id,
            ..
        } => {
            let codes_path = plan_path.push(PlanStep::DictCodes);
            let codes_arr = decode_selection(
                decode_cache,
                bindings,
                codes,
                rows,
                buffers,
                &[FieldMask::All],
                &codes_path,
                None,
                false,
                exec_ctx,
            )?;
            let values_path = plan_path.push(PlanStep::DictValues);
            let mut values_arr =
                if bindings.program.is_some() && masks.iter().any(FieldMask::matches_all) {
                    bindings
                        .canonical_slots
                        .get_or_decode_values(*share_id, values, || {
                            let val_rows = values.dictionary_value_rows()?;
                            decode_selection(
                                decode_cache,
                                bindings,
                                values,
                                &val_rows,
                                buffers,
                                masks,
                                &values_path,
                                None,
                                false,
                                exec_ctx,
                            )
                        })?
                } else {
                    let val_rows = values.dictionary_value_rows()?;
                    decode_selection(
                        decode_cache,
                        bindings,
                        values,
                        &val_rows,
                        buffers,
                        masks,
                        &values_path,
                        None,
                        false,
                        exec_ctx,
                    )?
                };
            let canon_this_dict = allow_canonicalize
                && cur_path.is_none_or(|p| {
                    bindings
                        .program
                        .is_some_and(|program| program.should_canonicalize_dict_path(p))
                });
            if canon_this_dict
                && masks.iter().any(FieldMask::matches_all)
                && !values_arr.is_canonical()
                && !CanonicalSlots::should_sparse_take(codes_arr.len(), values_arr.len())
            {
                values_arr =
                    bindings
                        .canonical_slots
                        .get_or_insert_with(*share_id, &values_arr, |v| {
                            v.clone()
                                .execute::<Canonical>(exec_ctx)
                                .map(IntoArray::into_array)
                        })?;
            }
            let mut dict_arr = DictArray::try_new(codes_arr, values_arr)?;
            if *all_values_referenced
                && codes.row_domain().exact_rows() == Some(dict_arr.len() as u64)
            {
                // SAFETY: `Plan::Dict` guarantees all values are referenced on an unfiltered full read.
                dict_arr = unsafe { dict_arr.set_all_values_referenced(true) };
            }
            Ok(dict_arr.into_array())
        }
        Plan::List {
            row_count,
            dtype,
            elements,
            ..
        } => {
            let Some(bounds) = rows.bounds() else {
                let pruned = FieldMaskOps::project_dtype(dtype, masks);
                return Canonical::try_empty(&pruned).map(IntoArray::into_array);
            };
            let lo = bounds.start.min(*row_count);
            let hi = bounds.end.min(*row_count);
            if lo >= hi {
                let pruned = FieldMaskOps::project_dtype(dtype, masks);
                return Canonical::try_empty(&pruned).map(IntoArray::into_array);
            }
            let resolved = decode_cache
                .get_resolved_list(plan_path, rows)
                .cloned()
                .ok_or_else(|| {
                    vortex_err!("Internal error: unresolved Plan::List in IssuedCompute::execute")
                })?;
            let elem_masks = step_list_element_masks(masks);
            let elements_arr = if resolved.elem_rows.is_empty() {
                let elem_dtype = dtype
                    .as_list_element_opt()
                    .map(|d| FieldMaskOps::project_dtype(d.as_ref(), &elem_masks))
                    .ok_or_else(|| vortex_err!("expected List DType"))?;
                Canonical::try_empty(&elem_dtype)?.into_array()
            } else {
                let elem_path = plan_path.push(PlanStep::ListElements);
                decode_selection(
                    decode_cache,
                    bindings,
                    elements,
                    &resolved.elem_rows,
                    buffers,
                    &elem_masks,
                    &elem_path,
                    None,
                    allow_canonicalize,
                    exec_ctx,
                )?
            };
            resolved.assemble(elements_arr, exec_ctx)
        }
        Plan::Nested(_) => {
            if let Some(arr) = decode_cache.nested(plan_path, rows, masks) {
                return Ok(arr.clone());
            }
            vortex_bail!("Internal error: NestedNode cache miss in IssuedCompute::execute")
        }
        Plan::Lazy(_) => {
            vortex_bail!("A lazy child must be expanded before positional column decoding")
        }
    }
}
