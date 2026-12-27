//! Two-phase `Emit::Unnest` execution (`Plan::List` zero-`ListArray` fast path, element zone
//! pruning, late element subfield materialization, `RunEndArray` parent column encoding, and
//! `ListArray` / `ListViewArray` / `FixedSizeListArray` fallback).

use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, StructArray};
use vortex_array::dtype::{DType, Field, FieldMask, FieldNames, FieldPath};
use vortex_array::expr::BoundExpression;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;

use super::compute::{
    ComputeSnapshot, MorselExecution, PlanPath, decode_plan_at_plan_path, decode_plan_with_masks,
    eval_expr_with_dict_pushdown, resolve_path_in_struct_ref, subset_positional_mask,
};
use crate::compile::{CompiledConjunct, CompiledUnnest, EvidenceEvaluator, ScanProgram};
use crate::kernel::unnest::{
    self, Evaluation, ParentListEntry, build_unnest_final_plan, filter_elements,
    materialize_filter_preserving_encodings, synth_null_passes_elem_filter,
};
pub(crate) use crate::kernel::unnest::{UnnestResume, execute_unnest_on_decoded_batch};
use crate::plan::{
    FieldMaskExt, FieldOrdinal, IoContext, Plan, ReadBuffers, RowSet, ZoneBounds, ZoneSource,
};

pub(crate) type UnnestOffsetsPlan = unnest::UnnestOffsetsPlan<ReadBuffers>;
pub(crate) type UnnestFinalPlan = unnest::UnnestFinalPlan<ReadBuffers>;

impl Evaluation for ComputeSnapshot {
    fn program(&self) -> &ScanProgram {
        &self.bindings.program
    }
    fn row_indices(&self, start: u64, rows: &RowSet) -> VortexResult<ArrayRef> {
        self.row_indices(start, rows)
    }
    fn project(
        &self,
        expr: &BoundExpression,
        input: &ArrayRef,
        ids: Option<&ArrayRef>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        eval_expr_with_dict_pushdown(expr, input, ids, self, ctx)
    }
}

mod offsets;

pub(crate) use offsets::{
    UnnestListTarget, collect_unnest_offsets_reads, resolve_unnest_offsets,
    try_resolve_unnest_list_target,
};

/// Retains only the parent-side `ReadBuffers` needed by remaining unnest pages (dropping all
/// consumed element buffers) so multi-page unnest avoids re-reading parent columns every page.
pub(crate) fn retain_parent_buffers_for_next_page(
    execution: &MorselExecution,
    program: &ScanProgram,
    next_offsets: &mut UnnestOffsetsPlan,
    mut buffers: ReadBuffers,
) {
    let Some(cu) = program.compiled_unnest() else {
        return;
    };
    if cu.masks.parent_masks.is_empty() || buffers.is_empty() {
        next_offsets.set_retained_parent_buffers(ReadBuffers::empty());
        return;
    }
    let rem_parents = next_offsets.remaining_parent_rows();
    if rem_parents.is_empty() {
        next_offsets.set_retained_parent_buffers(ReadBuffers::empty());
        return;
    }
    let mut parent_reqs = Vec::new();
    let mut scan_reads = super::compute::InputReads::new(&buffers, &mut parent_reqs);
    if execution
        .collect_reads_with_masks(
            program,
            &execution.morsel.plan,
            &rem_parents,
            &cu.masks.parent_masks,
            true,
            &mut scan_reads,
        )
        .is_err()
    {
        next_offsets.set_retained_parent_buffers(ReadBuffers::empty());
        return;
    }
    let mut kept = Vec::with_capacity(parent_reqs.len());
    for req in &parent_reqs {
        if buffers.ensure_subrange_entry(req)
            && let Some(handle) = buffers.get_request(req)
        {
            kept.push(((req.target, req.placement()), handle.clone()));
        }
    }
    next_offsets.set_retained_parent_buffers(ReadBuffers::from_placed_entries(kept));
}

/// Reconstructing survivors from zones is safe only for a complete partition
/// in the element domain. A struct field must cover the enclosing rows too.
struct ElementZones {
    bounds: ZoneBounds,
    live: Vec<bool>,
    pruned: u64,
}

impl ElementZones {
    async fn bind(
        data: &Plan,
        enclosing: Option<u64>,
        source: &Arc<dyn ZoneSource>,
        rows: &RowSet,
        io: &IoContext<'_>,
    ) -> VortexResult<Option<Self>> {
        let Some(count) = data.row_domain().exact_rows() else {
            return Ok(None);
        };
        let source = Arc::clone(source);
        let rows = rows.clone();
        io.compute(move |_| Ok(Self::new(count, enclosing, source.zone_bounds(), &rows)))
            .await
    }

    fn new(count: u64, enclosing: Option<u64>, bounds: ZoneBounds, rows: &RowSet) -> Option<Self> {
        if !bounds.covers(count) || enclosing.is_some_and(|n| n != count) {
            return None;
        }
        let live = (0..bounds.len())
            .map(|z| {
                bounds
                    .zone_row_range(z)
                    .is_some_and(|r| rows.overlaps_range(r))
            })
            .collect();
        Some(Self {
            bounds,
            live,
            pruned: 0,
        })
    }

    fn falsify(&mut self, mask: &Mask) {
        if mask.len() != self.live.len() || mask.true_count() == 0 {
            return;
        }
        for (z, live) in self.live.iter_mut().enumerate() {
            if *live && mask.value(z) {
                *live = false;
                self.pruned += 1;
            }
        }
    }

    fn finish(self, rows: RowSet) -> (RowSet, u64) {
        if self.pruned == 0 {
            return (rows, 0);
        }
        let surviving = self
            .live
            .into_iter()
            .enumerate()
            .filter(|(_, live)| *live)
            .filter_map(|(z, _)| self.bounds.zone_row_range(z));
        (rows.intersect(&RowSet::from_ranges(surviving)), self.pruned)
    }
}

/// Traverse element evidence once, retaining the same physical position
/// and request snapshot across both resident and suspended proofs.
pub(crate) fn prune_elem_zones<'a>(
    elem_plan: &'a Plan,
    elem_rows: RowSet,
    elem_conjuncts: &'a [CompiledConjunct],
    io: &'a mut IoContext<'_>,
    exec_ctx: &'a mut ExecutionCtx,
) -> BoxFuture<'a, VortexResult<(RowSet, u64)>> {
    Box::pin(async move {
        if elem_rows.is_empty() || elem_conjuncts.is_empty() {
            return Ok((elem_rows, 0));
        }
        match elem_plan {
            Plan::Zoned {
                data,
                zones: evidence,
            } => {
                let Some(evidence) = evidence.partition(data) else {
                    return prune_elem_zones(data, elem_rows, elem_conjuncts, io, exec_ctx).await;
                };
                let Some(mut zones) =
                    ElementZones::bind(data, None, evidence, &elem_rows, io).await?
                else {
                    return prune_elem_zones(data, elem_rows, elem_conjuncts, io, exec_ctx).await;
                };
                for conj in elem_conjuncts {
                    if let Some(proof) = &conj.falsify_proof {
                        let mask = EvidenceEvaluator::eval_compiled_proof(
                            proof,
                            evidence.as_ref(),
                            &zones.bounds,
                            io,
                            exec_ctx,
                        )
                        .await?;
                        zones.falsify(&mask);
                        if zones.live.iter().all(|live| !live) {
                            break;
                        }
                    }
                }
                let (cur_rows, pruned_zones) = zones.finish(elem_rows);
                if cur_rows.is_empty() {
                    return Ok((RowSet::empty(), pruned_zones));
                }
                let (next_rows, sub_pruned) =
                    prune_elem_zones(data, cur_rows, elem_conjuncts, io, exec_ctx).await?;
                Ok((next_rows, pruned_zones + sub_pruned))
            }
            Plan::Indexed { data, .. } | Plan::Visibility { data, .. } => {
                prune_elem_zones(data, elem_rows, elem_conjuncts, io, exec_ctx).await
            }
            Plan::Struct { .. } => {
                let mut cur_rows = elem_rows;
                let mut pruned_zones = 0_u64;
                for conj in elem_conjuncts {
                    let (Some((target_path, _)), Some(proof)) =
                        (&conj.single_path_expr, &conj.single_path_falsify)
                    else {
                        continue;
                    };
                    let Some((col_plan, any_ancestor_nullable)) =
                        resolve_path_in_struct_ref(elem_plan, target_path)?
                    else {
                        continue;
                    };
                    if any_ancestor_nullable && conj.single_path_null_can_satisfy {
                        continue;
                    }
                    if let Some((data, evidence)) = col_plan.zone_partition() {
                        let Some(mut zones) = ElementZones::bind(
                            data,
                            Some(elem_plan.require_exact_physical_rows("element zones")?),
                            evidence,
                            &cur_rows,
                            io,
                        )
                        .await?
                        else {
                            continue;
                        };
                        let mask = EvidenceEvaluator::eval_compiled_proof(
                            proof,
                            evidence.as_ref(),
                            &zones.bounds,
                            io,
                            exec_ctx,
                        )
                        .await?;
                        zones.falsify(&mask);
                        let (survivors, count) = zones.finish(cur_rows);
                        cur_rows = survivors;
                        pruned_zones += count;
                        if cur_rows.is_empty() {
                            return Ok((RowSet::empty(), pruned_zones));
                        }
                    }
                }
                Ok((cur_rows, pruned_zones))
            }
            Plan::Concat(seq) => {
                let mut survivors = Vec::new();
                let mut total_pruned = 0;
                for part in seq.selected(&elem_rows) {
                    let part = part?;
                    let child = part.partition_plan(None)?;
                    if child.is_proven_empty() {
                        continue;
                    }
                    let (rows, pruned) =
                        prune_elem_zones(&child, part.local_rows, elem_conjuncts, io, exec_ctx)
                            .await?;
                    total_pruned += pruned;
                    survivors.extend(
                        rows.to_runs_vec()
                            .into_iter()
                            .map(|range| part.parent_row_span.range_to_parent(range)),
                    );
                }
                Ok((RowSet::from_ranges(survivors), total_pruned))
            }
            _ => Ok((elem_rows, 0)),
        }
    })
}

/// Evaluates `compiled_unnest.elem_conjuncts` on `target.elements` restricted to `elem_rows`
/// (decoding strictly `elem_filter_masks`), returning `Option<UnnestFinalPlan>` (`None` when 0
/// unnested rows survive).
#[expect(clippy::too_many_arguments)]
pub(crate) fn eval_unnest_elem_filter(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    target: &UnnestListTarget,
    offsets_plan: &UnnestOffsetsPlan,
    elem_rows: RowSet,
    cu: &CompiledUnnest,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<UnnestFinalPlan>> {
    if cu.elem_conjuncts.is_empty() {
        return build_unnest_final_plan(offsets_plan, elem_rows, None, true, cu);
    }
    let elem_arr = if elem_rows.is_empty() || cu.masks.elem_filter_masks.is_empty() {
        StructArray::try_new(
            FieldNames::default(),
            Vec::new(),
            usize::try_from(elem_rows.len()).unwrap_or(0),
            Validity::NonNullable,
        )?
        .into_array()
    } else {
        decode_plan_with_masks(
            execution,
            snapshot,
            &target.elements,
            &elem_rows,
            buffers,
            &cu.masks.elem_filter_masks,
            false,
            exec_ctx,
        )?
    };

    let (cur_elem_rows, filtered) = filter_elements(elem_rows, elem_arr, cu, exec_ctx)?;
    let cached_filtered_elem = if cur_elem_rows.is_empty()
        || cu.masks.elem_project_masks.is_empty()
        || cu.masks.elem_filter_masks.is_empty()
    {
        None
    } else {
        Some(materialize_filter_preserving_encodings(filtered, exec_ctx)?)
    };
    let keep_synth_nulls = if offsets_plan.has_any_synth_null {
        let raw_elem_dtype = target
            .list_dtype
            .as_list_element_opt()
            .map(|d| d.as_ref().clone())
            .ok_or_else(|| vortex_err!("expected List DType on UnnestListTarget"))?;
        synth_null_passes_elem_filter(&raw_elem_dtype, &cu.elem_conjuncts, exec_ctx)?
    } else {
        false
    };

    build_unnest_final_plan(
        offsets_plan,
        cur_elem_rows,
        cached_filtered_elem,
        keep_synth_nulls,
        cu,
    )
}

/// Collects Wave-U3 I/O requests for surviving parent columns (`parent_masks` on
/// `surviving_parent_rows`, consulting `execution.decode_cache.col_cache` on `orig_parent_rows` first!) and any
/// remaining projected element subfields (`elem_remaining_project_masks` on `final_elem_rows`).
pub(crate) fn collect_unnest_project_reads(
    execution: &MorselExecution,
    program: &ScanProgram,
    root_plan: &Plan,
    target: &UnnestListTarget,
    final_plan: &UnnestFinalPlan,
    cu: &CompiledUnnest,
    out: &mut impl crate::scan::compute::DecodeInputCollector,
) -> VortexResult<()> {
    if !cu.masks.parent_masks.is_empty() && !final_plan.surviving_parent_rows.is_empty() {
        collect_parent_reads_with_orig_cache(
            execution,
            program,
            root_plan,
            &final_plan.orig_parent_rows,
            &final_plan.surviving_parent_rows,
            &cu.masks.parent_masks,
            true,
            out,
        )?;
    }
    if !cu.masks.elem_remaining_project_masks.is_empty() && !final_plan.final_elem_rows.is_empty() {
        execution.collect_reads_with_masks(
            program,
            &target.elements,
            &final_plan.final_elem_rows,
            &cu.masks.elem_remaining_project_masks,
            false,
            out,
        )?;
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn collect_parent_reads_with_orig_cache(
    execution: &MorselExecution,
    program: &ScanProgram,
    plan: &Plan,
    orig_parent_rows: &RowSet,
    surviving_parent_rows: &RowSet,
    masks: &[FieldMask],
    is_root: bool,
    out: &mut impl crate::scan::compute::DecodeInputCollector,
) -> VortexResult<()> {
    if masks.is_empty() || surviving_parent_rows.is_empty() {
        return Ok(());
    }
    if is_root && let Plan::Struct { fields, .. } = plan {
        let sf_opt = fields.dtype().as_struct_fields_opt();
        for (idx, child) in fields.field_plans(masks)? {
            let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                Some(name) => masks.step(&Field::Name(name.clone())),
                None => vec![FieldMask::All],
            };
            let is_full_child = child_masks.iter().any(FieldMask::matches_all);
            let slot = program.slot_for_field_ordinal(FieldOrdinal(idx));
            let in_cache = is_full_child
                && (execution
                    .decode_cache
                    .col_cache
                    .has(slot, surviving_parent_rows)
                    || execution.decode_cache.col_cache.has(slot, orig_parent_rows));
            if !in_cache {
                let field_plan_path = PlanPath::root_field(idx);
                execution.collect_reads_at_plan_path(
                    program,
                    &child,
                    surviving_parent_rows,
                    &child_masks,
                    &field_plan_path,
                    None,
                    out,
                )?;
            }
        }
        if let Some(val_plan) = fields.validity()? {
            let val_plan_path = PlanPath::root_validity();
            execution.collect_reads_at_plan_path(
                program,
                &val_plan,
                surviving_parent_rows,
                &[FieldMask::All],
                &val_plan_path,
                None,
                out,
            )?;
        }
        return Ok(());
    }
    if let Plan::Zoned { data, .. } | Plan::Indexed { data, .. } | Plan::Visibility { data, .. } =
        plan
    {
        return collect_parent_reads_with_orig_cache(
            execution,
            program,
            data,
            orig_parent_rows,
            surviving_parent_rows,
            masks,
            is_root,
            out,
        );
    }
    execution.collect_reads_with_masks(program, plan, surviving_parent_rows, masks, is_root, out)
}

/// Executes Wave-U3 `Plan::List` unnest decode + `RunEndArray` parent assembly + `post_filter` + `projection`.
pub(crate) fn execute_unnest_decode(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    target: &UnnestListTarget,
    mut final_plan: UnnestFinalPlan,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let (Some(spec), Some(cu)) = (
        snapshot.bindings.program.unnest_spec(),
        snapshot.bindings.program.compiled_unnest(),
    ) else {
        vortex_bail!("Internal error: execute_unnest_decode called on non-Unnest ScanProgram");
    };

    let n = final_plan.total_unnested_rows;
    if n == 0 {
        return Ok(None);
    }

    // 1. Assemble the `N`-row unnested element column (only if `elem_project_masks` is non-empty!).
    let elem_col_opt = if cu.masks.elem_project_masks.is_empty() {
        None
    } else {
        let raw_elem_dtype = target
            .list_dtype
            .as_list_element_opt()
            .map(|d| d.as_ref().clone())
            .ok_or_else(|| vortex_err!("expected List DType on UnnestListTarget"))?;
        let projected_elem_dtype = cu.masks.elem_project_masks.project_dtype(&raw_elem_dtype);

        let k_elem_opt: Option<ArrayRef> = if final_plan.final_elem_rows.is_empty() {
            None
        } else {
            let rem_opt = if cu.masks.elem_remaining_project_masks.is_empty() {
                None
            } else {
                Some(decode_plan_with_masks(
                    execution,
                    snapshot,
                    &target.elements,
                    &final_plan.final_elem_rows,
                    buffers,
                    &cu.masks.elem_remaining_project_masks,
                    false,
                    exec_ctx,
                )?)
            };
            match (final_plan.cached_filtered_elem.take(), rem_opt) {
                (None, Some(rem)) => Some(rem),
                (Some(cached), None) => Some(project_cached_elem_to_masks(
                    cached,
                    &projected_elem_dtype,
                    &cu.masks.elem_project_masks,
                    exec_ctx,
                )?),
                (Some(cached), Some(rem)) => Some(merge_elem_structs(
                    &projected_elem_dtype,
                    cached,
                    rem,
                    exec_ctx,
                )?),
                (None, None) => None,
            }
        };

        Some(final_plan.assemble_elements(k_elem_opt, &projected_elem_dtype, spec, exec_ctx)?)
    };

    // 2. Decode surviving sibling parent columns (`P` rows) and wrap in `RunEndArray` (`N` rows)!
    let root_plan = Arc::clone(&execution.morsel.plan);
    let parent_struct_opt = if cu.masks.parent_masks.is_empty() {
        None
    } else {
        Some(decode_parent_plan_with_orig_cache(
            execution,
            snapshot,
            &root_plan,
            &final_plan.orig_parent_rows,
            &final_plan.surviving_parent_rows,
            &cu.masks.parent_masks,
            buffers,
            exec_ctx,
        )?)
    };

    final_plan.finish(
        parent_struct_opt,
        elem_col_opt,
        execution.morsel.physical_row_range().start,
        snapshot,
        exec_ctx,
    )
}

fn project_cached_elem_to_masks(
    cached: ArrayRef,
    projected_elem_dtype: &DType,
    elem_project_masks: &[FieldMask],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if elem_project_masks.iter().any(FieldMask::matches_all) {
        return Ok(cached);
    }
    crate::plan::projection::project_struct(cached, projected_elem_dtype, exec_ctx)
}

fn merge_elem_structs(
    projected_elem_dtype: &DType,
    cached: ArrayRef,
    rem: ArrayRef,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let DType::Struct(want_sf, _) = projected_elem_dtype else {
        return Ok(rem);
    };
    let cached_st = cached.execute::<StructArray>(exec_ctx)?;
    let rem_st = rem.execute::<StructArray>(exec_ctx)?;
    let len = rem_st.len();

    let mut fields = Vec::with_capacity(want_sf.nfields());
    for (idx, fname) in want_sf.names().iter().enumerate() {
        let want_ft = want_sf.field_by_index(idx);
        match (
            cached_st.unmasked_field_by_name(fname),
            rem_st.unmasked_field_by_name(fname),
        ) {
            (Ok(cf), Ok(rf)) => {
                if let Some(ft) = want_ft
                    && matches!(ft, DType::Struct(..))
                {
                    fields.push(merge_elem_structs(&ft, cf.clone(), rf.clone(), exec_ctx)?);
                } else {
                    fields.push(rf.clone());
                }
            }
            (Err(_), Ok(rf)) => fields.push(rf.clone()),
            (Ok(cf), Err(_)) => {
                if let Some(ft) = want_ft
                    && matches!(ft, DType::Struct(..))
                {
                    fields.push(crate::plan::projection::project_struct(
                        cf.clone(),
                        &ft,
                        exec_ctx,
                    )?);
                } else {
                    fields.push(cf.clone());
                }
            }
            (Err(_), Err(_)) => {
                vortex_bail!("Missing projected element subfield '{fname}' during unnest merge");
            }
        }
    }

    let validity = match (cached_st.struct_validity(), rem_st.struct_validity()) {
        (Validity::NonNullable, Validity::NonNullable) => Validity::NonNullable,
        (Validity::NonNullable, other) | (other, Validity::NonNullable) => other,
        (Validity::AllValid, other) | (other, Validity::AllValid) => other,
        (a, b) => {
            let ma = a.execute_mask(len, exec_ctx)?;
            let mb = b.execute_mask(len, exec_ctx)?;
            Validity::from(&ma.to_bit_buffer() & &mb.to_bit_buffer())
        }
    };

    Ok(StructArray::try_new(want_sf.names().clone(), fields, len, validity)?.into_array())
}

#[expect(clippy::too_many_arguments)]
fn decode_parent_plan_with_orig_cache(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    plan: &Plan,
    orig_parent_rows: &RowSet,
    surviving_parent_rows: &RowSet,
    masks: &[FieldMask],
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let mut cur = plan;
    while let Plan::Zoned { data, .. }
    | Plan::Indexed { data, .. }
    | Plan::Visibility { data, .. } = cur
    {
        cur = data;
    }
    if let Plan::Struct { fields, .. } = cur {
        let projected = fields.field_plans(masks)?;
        let mut names = Vec::with_capacity(projected.len());
        let mut cols = Vec::with_capacity(projected.len());
        let sf_opt = fields.dtype().as_struct_fields_opt();
        for (idx, child) in projected {
            let name = sf_opt
                .and_then(|sf| sf.field_name(idx).cloned())
                .unwrap_or_else(|| format!("c_{idx}").into());
            let child_masks = masks.step(&Field::Name(name.clone()));
            let is_full_child = child_masks.iter().any(FieldMask::matches_all);
            let slot = snapshot
                .bindings
                .program
                .slot_for_field_ordinal(FieldOrdinal(idx));
            let child_path = FieldPath::from_name(name.clone());
            names.push(name);
            if is_full_child
                && let Some(cached_surv) = execution
                    .decode_cache
                    .col_cache
                    .get_or_materialize(slot, surviving_parent_rows)?
            {
                cols.push(cached_surv);
            } else if is_full_child
                && surviving_parent_rows != orig_parent_rows
                && let Some(cached_orig) = execution
                    .decode_cache
                    .col_cache
                    .get_or_materialize(slot, orig_parent_rows)?
            {
                let sub_mask = subset_positional_mask(orig_parent_rows, surviving_parent_rows);
                let sub_arr = materialize_filter_preserving_encodings(
                    cached_orig.filter(sub_mask)?,
                    exec_ctx,
                )?;
                cols.push(sub_arr);
            } else {
                let field_plan_path = PlanPath::root_field(idx);
                let arr = decode_plan_at_plan_path(
                    execution,
                    snapshot,
                    &child,
                    surviving_parent_rows,
                    buffers,
                    &child_masks,
                    &field_plan_path,
                    Some(&child_path),
                    exec_ctx,
                )?;
                if is_full_child {
                    execution.decode_cache.col_cache.insert(
                        slot,
                        surviving_parent_rows.clone(),
                        arr.clone(),
                    );
                }
                cols.push(arr);
            }
        }
        let len = cols.first().map_or_else(
            || usize::try_from(surviving_parent_rows.len()).unwrap_or(0),
            ArrayRef::len,
        );
        let validity = if let Some(val_plan) = fields.validity()? {
            let val_plan_path = PlanPath::root_validity();
            let val_arr = decode_plan_at_plan_path(
                execution,
                snapshot,
                &val_plan,
                surviving_parent_rows,
                buffers,
                &[FieldMask::All],
                &val_plan_path,
                None,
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
        return Ok(StructArray::try_new(field_names, cols, len, validity)?.into_array());
    }

    decode_plan_with_masks(
        execution,
        snapshot,
        plan,
        surviving_parent_rows,
        buffers,
        masks,
        true,
        exec_ctx,
    )
}

#[cfg(test)]
mod tests;
