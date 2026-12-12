//! Two-phase `Emit::Unnest` execution (`Plan::List` zero-`ListArray` fast path, element zone
//! pruning, late element subfield materialization, `RunEndArray` parent column encoding, and
//! `ListArray` / `ListViewArray` / `FixedSizeListArray` fallback).

use std::cell::LazyCell;
use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex_array::arrays::list::ListArraySlotsExt;
use vortex_array::arrays::listview::ListViewArraySlotsExt;
use vortex_array::arrays::runend::{RunEndArrayExt, RunEndArraySlotsExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    BoolArray, ConstantArray, DictArray, Filter, PrimitiveArray, RunEnd, Slice, StructArray,
};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{
    DType, Field, FieldMask, FieldName, FieldNames, FieldPath, Nullability, PType,
};
use vortex_array::matcher::Matcher;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBuffer, BitBufferMut, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;

use crate::compile::{
    Blueprint, CompiledConjunct, CompiledUnnest, EvidenceEvaluator, apply_bound_rebound,
    rebind_bound_expr,
};
use crate::io::IoRequest;
use crate::plan::{ColMask, FieldId, FieldMaskOps, IoCx, Plan, ReadBuffers, RowSet, UnnestSpec};

use super::compute::{
    DecodedOutput, LeaseRuntime, LeaseState, PlanPath, apply_bound_with_row_idx,
    decode_plan_at_plan_path, decode_plan_with_masks, eval_expr_with_dict_pushdown,
    execute_projected_array, expr_contains_row_idx, narrow_active_rows, resolve_path_in_struct_ref,
    slice_and_shift_rows, subset_positional_mask,
};

/// Resolved `Plan::List` target at `UnnestSpec::list_path` inside a lease's root `Plan`.
#[derive(Clone, Debug)]
pub(crate) struct UnnestListTarget {
    pub(crate) list_row_count: u64,
    pub(crate) list_dtype: DType,
    pub(crate) offsets: Arc<Plan>,
    pub(crate) elements: Arc<Plan>,
    pub(crate) validity: Option<Arc<Plan>>,
    /// Validity plans of any nullable enclosing `Plan::Struct`s traversed along `list_path`.
    pub(crate) ancestor_validities: Vec<Arc<Plan>>,
}

/// Per-surviving-parent list classification before element filtering.
#[derive(Clone, Debug)]
pub(crate) enum ParentListEntry {
    Drop,
    SynthNull,
    Span(Range<u64>),
}

/// Resolved Wave-U1 offset/validity layout for surviving parent rows.
///
/// Supports bounded cursor pagination (`consumed_entries < entries.len()`) so high-fanout lists
/// (e.g. `1 -> 10,000,000` elements) process Wave-U2/U3 in `O(chunking.max_rows())` sub-pages
/// rather than materializing the entire morsel's unnested Cartesian output at once (`P1-1`).
#[derive(Clone, Debug)]
pub(crate) struct UnnestOffsetsPlan {
    pub(crate) parent_rows: RowSet,
    pub(crate) parent_ordinals: Arc<[u64]>,
    pub(crate) entries: Vec<ParentListEntry>,
    pub(crate) raw_elem_rows: RowSet,
    pub(crate) is_monotonic_disjoint: bool,
    pub(crate) has_any_synth_null: bool,
    /// Complete entries consumed from the traversal end of the parent list.
    consumed_entries: usize,
    /// Remaining span boundary (inclusive start forward, exclusive end in reverse).
    partial_span_offset: Option<u64>,
}

/// First unconsumed physical parent and, for a split list, its element boundary.
/// Keep this independent of the speculative cursor advanced by take_next_page.
#[derive(Clone, Copy, Debug)]
pub(crate) struct UnnestResume {
    parent: u64,
    partial_span_offset: Option<u64>,
}

impl UnnestResume {
    pub(crate) fn remaining(self, rows: &RowSet, reverse: bool) -> RowSet {
        let range = if reverse {
            0..self.parent + 1
        } else {
            self.parent..u64::MAX
        };
        rows.intersect(&RowSet::from_range(range))
    }
}

impl UnnestOffsetsPlan {
    pub(crate) fn resume_point(&self, reverse: bool) -> UnnestResume {
        UnnestResume {
            parent: self.parent_ordinals[self.next_index(reverse)],
            partial_span_offset: self.partial_span_offset,
        }
    }

    /// Returns `true` when all parent entries (and any split span slices) have been paged out.
    #[inline]
    pub(crate) fn is_exhausted(&self) -> bool {
        self.consumed_entries >= self.entries.len()
    }

    fn next_index(&self, reverse: bool) -> usize {
        if reverse {
            self.entries.len() - 1 - self.consumed_entries
        } else {
            self.consumed_entries
        }
    }

    /// Parent offset in delivery order. An unfinished parent remains owned by
    /// the guard until its final page, even if some earlier pages were empty.
    pub(crate) fn next_parent_offset(&self, reverse: bool, parent_count: u64) -> Option<u64> {
        if self.is_exhausted() {
            return None;
        }
        let parent = self.parent_ordinals[self.next_index(reverse)];
        if reverse {
            parent_count.checked_sub(parent)?.checked_sub(1)
        } else {
            Some(parent)
        }
    }

    /// Consume a bounded page in traversal order. Decoding always requires
    /// ascending physical parent ordinals and spans, even on a reverse scan.
    pub(crate) fn take_next_page(&mut self, max_rows: usize, reverse: bool) -> Option<Self> {
        if self.is_exhausted() {
            return None;
        }
        let budget = u64::try_from(max_rows.max(1)).unwrap_or(u64::MAX);
        if self.consumed_entries == 0 && self.partial_span_offset.is_none() {
            let synth_bound = if self.has_any_synth_null {
                u64::try_from(self.entries.len()).unwrap_or(u64::MAX)
            } else {
                0
            };
            let upper_bound = self.raw_elem_rows.len().saturating_add(synth_bound);
            if upper_bound <= budget && self.is_monotonic_disjoint {
                let page = self.clone();
                self.consumed_entries = self.entries.len();
                self.partial_span_offset = None;
                return Some(page);
            }
        }

        let mut page_ords = Vec::new();
        let mut page_entries = Vec::new();
        let mut remaining = budget;
        while remaining > 0 && !self.is_exhausted() {
            let idx = self.next_index(reverse);
            let entry = match &self.entries[idx] {
                ParentListEntry::Drop => ParentListEntry::Drop,
                ParentListEntry::SynthNull => {
                    remaining -= 1;
                    ParentListEntry::SynthNull
                }
                ParentListEntry::Span(span) => {
                    let (slice, partial) = if reverse {
                        let end = self.partial_span_offset.unwrap_or(span.end);
                        let start = end.saturating_sub(remaining).max(span.start);
                        (start..end, (start > span.start).then_some(start))
                    } else {
                        let start = self.partial_span_offset.unwrap_or(span.start);
                        let end = start.saturating_add(remaining).min(span.end);
                        (start..end, (end < span.end).then_some(end))
                    };
                    remaining -= slice.end - slice.start;
                    self.partial_span_offset = partial;
                    ParentListEntry::Span(slice)
                }
            };
            page_ords.push(self.parent_ordinals[idx]);
            page_entries.push(entry);
            if self.partial_span_offset.is_none() {
                self.consumed_entries += 1;
            }
        }
        if reverse {
            page_ords.reverse();
            page_entries.reverse();
        }

        let mut page_parent_runs = Vec::new();
        let mut raw_runs: Vec<Range<u64>> = Vec::new();
        let mut is_monotonic_disjoint = true;
        let mut has_any_synth_null = false;
        for (&parent, entry) in page_ords.iter().zip(&page_entries) {
            push_coalesced_row(&mut page_parent_runs, parent);
            match entry {
                ParentListEntry::Drop => {}
                ParentListEntry::SynthNull => has_any_synth_null = true,
                ParentListEntry::Span(span) => {
                    if let Some(last) = raw_runs.last_mut() {
                        if last.end == span.start {
                            last.end = span.end;
                            continue;
                        }
                        is_monotonic_disjoint &= last.end < span.start;
                    }
                    raw_runs.push(span.clone());
                }
            }
        }
        let raw_elem_rows = if raw_runs.is_empty() {
            RowSet::empty()
        } else if is_monotonic_disjoint {
            RowSet::from_ranges(raw_runs)
        } else {
            normalize_non_monotonic_ranges(raw_runs)
        };
        let n_entries = page_entries.len();
        Some(Self {
            parent_rows: RowSet::from_ranges(page_parent_runs),
            parent_ordinals: Arc::from(page_ords),
            entries: page_entries,
            raw_elem_rows,
            is_monotonic_disjoint,
            has_any_synth_null,
            consumed_entries: n_entries,
            partial_span_offset: None,
        })
    }
}

/// Resolved Wave-U2 surviving parent & element row mapping ready for Wave-U3 projection decode.
#[derive(Clone, Debug)]
pub(crate) struct UnnestFinalPlan {
    pub(crate) orig_parent_rows: RowSet,
    pub(crate) surviving_parent_rows: RowSet,
    pub(crate) final_elem_rows: RowSet,
    pub(crate) ends_arr: ArrayRef,
    pub(crate) total_unnested_rows: usize,
    /// Present when synthesized NULL rows or non-monotonic element spans require `take` on the
    /// `K`-element decoded array (`None` means `final_elem_rows` already matches `0..N` 1-to-1!).
    pub(crate) elem_gather_indices: Option<ArrayRef>,
    /// Filtered element array decoded during Wave-U2 `element_filter` evaluation, reused in Wave-U3
    /// so filter columns (e.g. `l_discount` in TPC-H Q6) are never decoded twice.
    pub(crate) cached_filtered_elem: Option<ArrayRef>,
    /// Remaining unconsumed pages of the parent [`UnnestOffsetsPlan`] when `chunking.max_rows()`
    /// paginated a high-fanout morsel (`None` when this is the sole or final page).
    pub(crate) remaining_offsets: Option<Box<UnnestOffsetsPlan>>,
}

/// Attempts to resolve `list_path` inside `plan` to a direct [`Plan::List`] node (traversing
/// `Plan::Struct` hops and peeling `Plan::Indexed` / `Plan::Deleted` wrappers).
///
/// Returns `Ok(None)` when `list_path` resolves to `Plan::Leaf`, `Plan::Concat`, `Plan::Sequence`,
/// or `Plan::Nested`, which cleanly take the array-level fallback path.
pub(crate) fn try_resolve_unnest_list_target(
    plan: &Arc<Plan>,
    list_path: &FieldPath,
) -> VortexResult<Option<UnnestListTarget>> {
    let mut ancestor_validities = Vec::new();
    let mut cur = Arc::clone(plan);
    for part in list_path.parts() {
        let Field::Name(fname) = part else {
            return Ok(None);
        };
        cur = peel_wrappers(cur);
        let Plan::Struct { fields, .. } = cur.as_ref() else {
            return Ok(None);
        };
        if let Some(val_plan) = fields.validity()? {
            ancestor_validities.push(val_plan);
        }
        let step_mask = [FieldMask::Exact(FieldPath::from_name(fname.clone()))];
        let mut resolved = fields.fields(&step_mask)?;
        if resolved.len() != 1 {
            return Ok(None);
        }
        cur = resolved.remove(0).1;
    }
    cur = peel_wrappers(cur);
    match cur.as_ref() {
        Plan::List {
            row_count,
            dtype,
            offsets,
            elements,
            validity,
        } => {
            if plan_contains_deleted(offsets)
                || plan_contains_deleted(elements)
                || validity.as_deref().is_some_and(plan_contains_deleted)
                || ancestor_validities.iter().any(|p| plan_contains_deleted(p))
            {
                return Ok(None);
            }
            Ok(Some(UnnestListTarget {
                list_row_count: *row_count,
                list_dtype: dtype.clone(),
                offsets: Arc::clone(offsets),
                elements: Arc::clone(elements),
                validity: validity.clone(),
                ancestor_validities,
            }))
        }
        _ => Ok(None),
    }
}

fn peel_wrappers(mut plan: Arc<Plan>) -> Arc<Plan> {
    while let Plan::Indexed { data, .. } = plan.as_ref() {
        plan = Arc::clone(data);
    }
    plan
}

fn plan_contains_deleted(plan: &Plan) -> bool {
    match plan {
        Plan::Deleted { .. } => true,
        Plan::Indexed { data, .. } => plan_contains_deleted(data),
        Plan::Dict { codes, values, .. } => {
            plan_contains_deleted(codes) || plan_contains_deleted(values)
        }
        Plan::Concat { children, .. } => children.iter().any(|c| plan_contains_deleted(c)),
        Plan::List {
            offsets,
            elements,
            validity,
            ..
        } => {
            plan_contains_deleted(offsets)
                || plan_contains_deleted(elements)
                || validity.as_deref().is_some_and(plan_contains_deleted)
        }
        _ => false,
    }
}

/// Collects Wave-U1 I/O requests for `offsets` (`lo..(hi + 1)`), `validity` (`lo..hi`), and any
/// nullable `ancestor_validities` (`lo..hi`) covering `parent_rows`.
pub(crate) fn collect_unnest_offsets_reads(
    state: &LeaseState,
    blueprint: &Blueprint,
    target: &UnnestListTarget,
    parent_rows: &RowSet,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    let Some(bounds) = parent_rows.bounds() else {
        return Ok(());
    };
    let lo = bounds.start.min(target.list_row_count);
    let hi = bounds.end.min(target.list_row_count);
    if lo >= hi {
        return Ok(());
    }
    let offsets_rows = RowSet::from_range(lo..(hi + 1));
    state.collect_reads_with_masks(
        blueprint,
        &target.offsets,
        &offsets_rows,
        &[FieldMask::All],
        false,
        out,
    )?;
    let val_rows = RowSet::from_range(lo..hi);
    if let Some(val_plan) = &target.validity {
        state.collect_reads_with_masks(
            blueprint,
            val_plan,
            &val_rows,
            &[FieldMask::All],
            false,
            out,
        )?;
    }
    for anc_val in &target.ancestor_validities {
        state.collect_reads_with_masks(
            blueprint,
            anc_val,
            &val_rows,
            &[FieldMask::All],
            false,
            out,
        )?;
    }
    Ok(())
}

/// Executes Wave-U1 pure-CPU list offset & validity resolution for `parent_rows`.
pub(crate) fn resolve_unnest_offsets(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    target: &UnnestListTarget,
    spec: &UnnestSpec,
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<UnnestOffsetsPlan> {
    let parent_rows = state.lease.live_rows.clone();
    let Some(bounds) = parent_rows.bounds() else {
        return Ok(UnnestOffsetsPlan {
            parent_rows,
            parent_ordinals: Arc::from([]),
            entries: Vec::new(),
            raw_elem_rows: RowSet::empty(),
            is_monotonic_disjoint: true,
            has_any_synth_null: false,
            consumed_entries: 0,
            partial_span_offset: None,
        });
    };
    let lo = bounds.start.min(target.list_row_count);
    let hi = bounds.end.min(target.list_row_count);
    if lo >= hi {
        return Ok(UnnestOffsetsPlan {
            parent_rows: RowSet::empty(),
            parent_ordinals: Arc::from([]),
            entries: Vec::new(),
            raw_elem_rows: RowSet::empty(),
            is_monotonic_disjoint: true,
            has_any_synth_null: false,
            consumed_entries: 0,
            partial_span_offset: None,
        });
    }

    let offsets_rows = RowSet::from_range(lo..(hi + 1));
    let offsets_raw = decode_plan_with_masks(
        state,
        runtime,
        &target.offsets,
        &offsets_rows,
        bufs,
        &[FieldMask::All],
        false,
        false,
        exec_ctx,
    )?;
    let offsets_u64 = offsets_raw
        .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
        .execute::<PrimitiveArray>(exec_ctx)?;
    let offsets_slice = offsets_u64.as_slice::<u64>();

    let val_rows = RowSet::from_range(lo..hi);
    let mut combined_valid: Option<BitBuffer> = None;
    if let Some(val_plan) = &target.validity {
        let v_arr = decode_plan_with_masks(
            state,
            runtime,
            val_plan,
            &val_rows,
            bufs,
            &[FieldMask::All],
            false,
            false,
            exec_ctx,
        )?
        .execute::<BoolArray>(exec_ctx)?;
        combined_valid = Some(v_arr.to_bit_buffer());
    }
    for anc_val in &target.ancestor_validities {
        let v_arr = decode_plan_with_masks(
            state,
            runtime,
            anc_val,
            &val_rows,
            bufs,
            &[FieldMask::All],
            false,
            false,
            exec_ctx,
        )?
        .execute::<BoolArray>(exec_ctx)?;
        let bits = v_arr.to_bit_buffer();
        combined_valid = Some(match combined_valid {
            Some(prev) => &prev & &bits,
            None => bits,
        });
    }

    let m_cap = usize::try_from(parent_rows.len()).unwrap_or(0);
    let mut parent_ords = Vec::with_capacity(m_cap);
    let mut entries = Vec::with_capacity(m_cap);
    let mut raw_runs: Vec<Range<u64>> = Vec::new();
    let mut is_monotonic_disjoint = true;
    let mut has_any_synth_null = false;
    let null_handling = spec.null_handling;

    for run in parent_rows.to_runs_vec() {
        let r_lo = run.start.max(lo);
        let r_hi = run.end.min(hi);
        for r in r_lo..r_hi {
            parent_ords.push(r);
            let rel = usize::try_from(r - lo).unwrap_or(0);
            let is_valid = combined_valid.as_ref().is_none_or(|b| b.value(rel));
            if !is_valid {
                if null_handling.preserves_nulls() {
                    has_any_synth_null = true;
                    entries.push(ParentListEntry::SynthNull);
                } else {
                    entries.push(ParentListEntry::Drop);
                }
                continue;
            }
            let e_start = offsets_slice[rel];
            let e_end = offsets_slice[rel + 1];
            if e_start >= e_end {
                if null_handling.expands_empty() {
                    has_any_synth_null = true;
                    entries.push(ParentListEntry::SynthNull);
                } else {
                    entries.push(ParentListEntry::Drop);
                }
            } else {
                if let Some(last) = raw_runs.last_mut() {
                    if last.end == e_start {
                        last.end = e_end;
                    } else if last.end < e_start {
                        raw_runs.push(e_start..e_end);
                    } else {
                        is_monotonic_disjoint = false;
                        raw_runs.push(e_start..e_end);
                    }
                } else {
                    raw_runs.push(e_start..e_end);
                }
                entries.push(ParentListEntry::Span(e_start..e_end));
            }
        }
    }

    let raw_elem_rows = if raw_runs.is_empty() {
        RowSet::empty()
    } else if is_monotonic_disjoint {
        RowSet::from_ranges(raw_runs)
    } else {
        normalize_non_monotonic_ranges(raw_runs)
    };

    // Dynamic revalidation can discard the split parent. Its element boundary
    // and any pages still buffered for it must never transfer to its successor.
    let partial_span_offset = state.unnest_resume.and_then(|resume| {
        if parent_rows.contains(resume.parent) {
            resume.partial_span_offset
        } else {
            state.pending_unnest_subpages.clear();
            None
        }
    });
    Ok(UnnestOffsetsPlan {
        parent_rows,
        parent_ordinals: Arc::from(parent_ords),
        entries,
        raw_elem_rows,
        is_monotonic_disjoint,
        has_any_synth_null,
        consumed_entries: 0,
        partial_span_offset,
    })
}

fn normalize_non_monotonic_ranges(mut runs: Vec<Range<u64>>) -> RowSet {
    runs.retain(|r| r.start < r.end);
    if runs.is_empty() {
        return RowSet::empty();
    }
    runs.sort_unstable_by_key(|r| (r.start, r.end));
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(runs.len());
    for r in runs {
        if let Some(last) = merged.last_mut()
            && r.start <= last.end
        {
            last.end = last.end.max(r.end);
        } else {
            merged.push(r);
        }
    }
    RowSet::from_ranges(merged)
}

/// Tries to prune dead element zones synchronously (`0` waits) across `Plan::Indexed`,
/// `Plan::Struct`, `Plan::Sequence`, and `Plan::Concat` inside `elem_plan`.
///
/// Returns `None` if an `EvidenceSource` requires async stats-segment I/O (`Poll::Pending`).
pub(crate) fn try_prune_elem_zones_sync(
    elem_plan: &Plan,
    elem_rows: &RowSet,
    elem_conjuncts: &[CompiledConjunct],
    io: &mut IoCx<'_>,
    exec_ctx: &mut ExecutionCtx,
) -> Option<VortexResult<(RowSet, u64)>> {
    if elem_rows.is_empty() || elem_conjuncts.is_empty() {
        return Some(Ok((elem_rows.clone(), 0)));
    }
    match elem_plan {
        Plan::Indexed { data, evidence } => {
            let bounds = evidence.zone_bounds();
            let nzones = bounds.len();
            let mut cur_rows = elem_rows.clone();
            let mut pruned_zones = 0_u64;
            if nzones > 0 {
                let mut zone_live: Vec<bool> = (0..nzones)
                    .map(|z| {
                        bounds
                            .range(z)
                            .is_some_and(|r| !cur_rows.intersect(&RowSet::from_range(r)).is_empty())
                    })
                    .collect();
                let mut pruned_any = false;
                for conj in elem_conjuncts {
                    if let Some(proof) = &conj.falsify_proof {
                        let mask = match EvidenceEvaluator::eval_compiled_proof_now(
                            proof,
                            evidence.as_ref(),
                            &bounds,
                            io,
                            exec_ctx,
                        ) {
                            Some(Ok(m)) => m,
                            Some(Err(e)) => return Some(Err(e)),
                            None => return None,
                        };
                        for (z, live_slot) in zone_live
                            .iter_mut()
                            .enumerate()
                            .take(nzones.min(mask.len()))
                        {
                            if *live_slot && mask.value(z) {
                                *live_slot = false;
                                pruned_any = true;
                                pruned_zones += 1;
                            }
                        }
                        if zone_live.iter().all(|&b| !b) {
                            return Some(Ok((RowSet::empty(), pruned_zones)));
                        }
                    }
                }
                if pruned_any {
                    let surviving: Vec<_> = (0..nzones)
                        .filter(|&z| zone_live[z])
                        .filter_map(|z| bounds.range(z))
                        .collect();
                    cur_rows = cur_rows.intersect(&RowSet::from_ranges(surviving));
                }
            }
            if cur_rows.is_empty() {
                return Some(Ok((RowSet::empty(), pruned_zones)));
            }
            let (next_rows, sub_pruned) =
                match try_prune_elem_zones_sync(data, &cur_rows, elem_conjuncts, io, exec_ctx)? {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                };
            Some(Ok((next_rows, pruned_zones + sub_pruned)))
        }
        Plan::Deleted { data, .. } => {
            try_prune_elem_zones_sync(data, elem_rows, elem_conjuncts, io, exec_ctx)
        }
        Plan::Struct { .. } => {
            let mut cur_rows = elem_rows.clone();
            let mut pruned_zones = 0_u64;
            for conj in elem_conjuncts {
                let (Some((target_path, _)), Some(proof)) =
                    (&conj.single_path_expr, &conj.single_path_falsify)
                else {
                    continue;
                };
                let resolved_opt = match resolve_path_in_struct_ref(elem_plan, target_path) {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                };
                let Some((col_plan, any_ancestor_nullable)) = resolved_opt else {
                    continue;
                };
                if any_ancestor_nullable && conj.single_path_null_can_satisfy {
                    continue;
                }
                if let Plan::Indexed { evidence, .. } = col_plan.as_ref() {
                    let bounds = evidence.zone_bounds();
                    let nzones = bounds.len();
                    if nzones == 0 {
                        continue;
                    }
                    let mut zone_live: Vec<bool> = (0..nzones)
                        .map(|z| {
                            bounds.range(z).is_some_and(|r| {
                                !cur_rows.intersect(&RowSet::from_range(r)).is_empty()
                            })
                        })
                        .collect();
                    let mask = match EvidenceEvaluator::eval_compiled_proof_now(
                        proof,
                        evidence.as_ref(),
                        &bounds,
                        io,
                        exec_ctx,
                    ) {
                        Some(Ok(m)) => m,
                        Some(Err(e)) => return Some(Err(e)),
                        None => return None,
                    };
                    let mut pruned_this_col = false;
                    for (z, live_slot) in zone_live
                        .iter_mut()
                        .enumerate()
                        .take(nzones.min(mask.len()))
                    {
                        if *live_slot && mask.value(z) {
                            *live_slot = false;
                            pruned_this_col = true;
                            pruned_zones += 1;
                        }
                    }
                    if zone_live.iter().all(|&b| !b) {
                        return Some(Ok((RowSet::empty(), pruned_zones)));
                    }
                    if pruned_this_col {
                        let surviving: Vec<_> = (0..nzones)
                            .filter(|&z| zone_live[z])
                            .filter_map(|z| bounds.range(z))
                            .collect();
                        cur_rows = cur_rows.intersect(&RowSet::from_ranges(surviving));
                        if cur_rows.is_empty() {
                            return Some(Ok((RowSet::empty(), pruned_zones)));
                        }
                    }
                }
            }
            Some(Ok((cur_rows, pruned_zones)))
        }
        Plan::Sequence(seq) => {
            let Some(bounds) = elem_rows.bounds() else {
                return Some(Ok((RowSet::empty(), 0)));
            };
            let mut acc_rows = RowSet::empty();
            let mut total_pruned = 0_u64;
            let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
            for i in start_idx..seq.len() {
                let cr = seq.child_row_range(i);
                if cr.start >= bounds.end {
                    break;
                }
                let shifted = slice_and_shift_rows(elem_rows, &bounds, cr.start, cr.end);
                if !shifted.is_empty() {
                    let child = match seq.materialize(i, None) {
                        Ok(c) => c,
                        Err(e) => return Some(Err(e)),
                    };
                    let (surv, pruned) = match try_prune_elem_zones_sync(
                        &child,
                        &shifted,
                        elem_conjuncts,
                        io,
                        exec_ctx,
                    )? {
                        Ok(v) => v,
                        Err(e) => return Some(Err(e)),
                    };
                    total_pruned += pruned;
                    if !surv.is_empty() {
                        acc_rows = acc_rows.union(&surv.shifted_forward(cr.start));
                    }
                }
            }
            Some(Ok((acc_rows, total_pruned)))
        }
        Plan::Concat { children, .. } => {
            let Some(bounds) = elem_rows.bounds() else {
                return Some(Ok((RowSet::empty(), 0)));
            };
            let mut acc_rows = RowSet::empty();
            let mut total_pruned = 0_u64;
            let mut offset = 0_u64;
            for child in children {
                let end = offset.saturating_add(child.row_count());
                if end <= bounds.start {
                    offset = end;
                    continue;
                }
                if offset >= bounds.end {
                    break;
                }
                let shifted = slice_and_shift_rows(elem_rows, &bounds, offset, end);
                if !shifted.is_empty() {
                    let (surv, pruned) = match try_prune_elem_zones_sync(
                        child,
                        &shifted,
                        elem_conjuncts,
                        io,
                        exec_ctx,
                    )? {
                        Ok(v) => v,
                        Err(e) => return Some(Err(e)),
                    };
                    total_pruned += pruned;
                    if !surv.is_empty() {
                        acc_rows = acc_rows.union(&surv.shifted_forward(offset));
                    }
                }
                offset = end;
            }
            Some(Ok((acc_rows, total_pruned)))
        }
        _ => Some(Ok((elem_rows.clone(), 0))),
    }
}

/// Asynchronous counterpart to [`try_prune_elem_zones_sync`] when a `ZonedLayout` stats segment
/// inside `Plan::List::elements` requires I/O on the first morsel.
pub(crate) fn prune_elem_zones_async<'a>(
    elem_plan: &'a Plan,
    elem_rows: RowSet,
    elem_conjuncts: &'a [CompiledConjunct],
    io: &'a mut IoCx<'_>,
    exec_ctx: &'a mut ExecutionCtx,
) -> BoxFuture<'a, VortexResult<(RowSet, u64)>> {
    Box::pin(async move {
        if elem_rows.is_empty() || elem_conjuncts.is_empty() {
            return Ok((elem_rows, 0));
        }
        match elem_plan {
            Plan::Indexed { data, evidence } => {
                let bounds = evidence.zone_bounds();
                let nzones = bounds.len();
                let mut cur_rows = elem_rows;
                let mut pruned_zones = 0_u64;
                if nzones > 0 {
                    let mut zone_live: Vec<bool> = (0..nzones)
                        .map(|z| {
                            bounds.range(z).is_some_and(|r| {
                                !cur_rows.intersect(&RowSet::from_range(r)).is_empty()
                            })
                        })
                        .collect();
                    let mut pruned_any = false;
                    for conj in elem_conjuncts {
                        if let Some(proof) = &conj.falsify_proof {
                            let mask = EvidenceEvaluator::eval_compiled_proof(
                                proof,
                                evidence.as_ref(),
                                &bounds,
                                io,
                                exec_ctx,
                            )
                            .await?;
                            for (z, live_slot) in zone_live
                                .iter_mut()
                                .enumerate()
                                .take(nzones.min(mask.len()))
                            {
                                if *live_slot && mask.value(z) {
                                    *live_slot = false;
                                    pruned_any = true;
                                    pruned_zones += 1;
                                }
                            }
                            if zone_live.iter().all(|&b| !b) {
                                return Ok((RowSet::empty(), pruned_zones));
                            }
                        }
                    }
                    if pruned_any {
                        let surviving: Vec<_> = (0..nzones)
                            .filter(|&z| zone_live[z])
                            .filter_map(|z| bounds.range(z))
                            .collect();
                        cur_rows = cur_rows.intersect(&RowSet::from_ranges(surviving));
                    }
                }
                if cur_rows.is_empty() {
                    return Ok((RowSet::empty(), pruned_zones));
                }
                let (next_rows, sub_pruned) =
                    prune_elem_zones_async(data, cur_rows, elem_conjuncts, io, exec_ctx).await?;
                Ok((next_rows, pruned_zones + sub_pruned))
            }
            Plan::Deleted { data, .. } => {
                prune_elem_zones_async(data, elem_rows, elem_conjuncts, io, exec_ctx).await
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
                    if let Plan::Indexed { evidence, .. } = col_plan.as_ref() {
                        let bounds = evidence.zone_bounds();
                        let nzones = bounds.len();
                        if nzones == 0 {
                            continue;
                        }
                        let mut zone_live: Vec<bool> = (0..nzones)
                            .map(|z| {
                                bounds.range(z).is_some_and(|r| {
                                    !cur_rows.intersect(&RowSet::from_range(r)).is_empty()
                                })
                            })
                            .collect();
                        let mask = EvidenceEvaluator::eval_compiled_proof(
                            proof,
                            evidence.as_ref(),
                            &bounds,
                            io,
                            exec_ctx,
                        )
                        .await?;
                        let mut pruned_this_col = false;
                        for (z, live_slot) in zone_live
                            .iter_mut()
                            .enumerate()
                            .take(nzones.min(mask.len()))
                        {
                            if *live_slot && mask.value(z) {
                                *live_slot = false;
                                pruned_this_col = true;
                                pruned_zones += 1;
                            }
                        }
                        if zone_live.iter().all(|&b| !b) {
                            return Ok((RowSet::empty(), pruned_zones));
                        }
                        if pruned_this_col {
                            let surviving: Vec<_> = (0..nzones)
                                .filter(|&z| zone_live[z])
                                .filter_map(|z| bounds.range(z))
                                .collect();
                            cur_rows = cur_rows.intersect(&RowSet::from_ranges(surviving));
                            if cur_rows.is_empty() {
                                return Ok((RowSet::empty(), pruned_zones));
                            }
                        }
                    }
                }
                Ok((cur_rows, pruned_zones))
            }
            Plan::Sequence(seq) => {
                let Some(bounds) = elem_rows.bounds() else {
                    return Ok((RowSet::empty(), 0));
                };
                let mut acc_rows = RowSet::empty();
                let mut total_pruned = 0_u64;
                let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(&elem_rows, &bounds, cr.start, cr.end);
                    if !shifted.is_empty() {
                        let child = seq.materialize(i, None)?;
                        let (surv, pruned) =
                            prune_elem_zones_async(&child, shifted, elem_conjuncts, io, exec_ctx)
                                .await?;
                        total_pruned += pruned;
                        if !surv.is_empty() {
                            acc_rows = acc_rows.union(&surv.shifted_forward(cr.start));
                        }
                    }
                }
                Ok((acc_rows, total_pruned))
            }
            Plan::Concat { children, .. } => {
                let Some(bounds) = elem_rows.bounds() else {
                    return Ok((RowSet::empty(), 0));
                };
                let mut acc_rows = RowSet::empty();
                let mut total_pruned = 0_u64;
                let mut offset = 0_u64;
                for child in children {
                    let end = offset.saturating_add(child.row_count());
                    if end <= bounds.start {
                        offset = end;
                        continue;
                    }
                    if offset >= bounds.end {
                        break;
                    }
                    let shifted = slice_and_shift_rows(&elem_rows, &bounds, offset, end);
                    if !shifted.is_empty() {
                        let (surv, pruned) =
                            prune_elem_zones_async(child, shifted, elem_conjuncts, io, exec_ctx)
                                .await?;
                        total_pruned += pruned;
                        if !surv.is_empty() {
                            acc_rows = acc_rows.union(&surv.shifted_forward(offset));
                        }
                    }
                    offset = end;
                }
                Ok((acc_rows, total_pruned))
            }
            _ => Ok((elem_rows, 0)),
        }
    })
}

/// Evaluates `elem_conjuncts` against a 1-row `NULL` element of `elem_dtype`.
///
/// Returns `Ok(true)` iff a synthesized `NULL` element row satisfies all `elem_conjuncts`
/// (e.g. `elem IS NULL`), or `Ok(false)` when `element_filter` rejects `NULL`.
pub(crate) fn synth_null_passes_elem_filter(
    elem_dtype: &DType,
    elem_conjuncts: &[CompiledConjunct],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    if elem_conjuncts.is_empty() {
        return Ok(true);
    }
    let null_elem = ConstantArray::new(Scalar::null(elem_dtype.as_nullable()), 1).into_array();
    for conj in elem_conjuncts {
        let live_eval = Blueprint::snapshot_dynamic_expr(&conj.eval);
        let mask = apply_bound_rebound(null_elem.clone(), &live_eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx)?;
        if mask.true_count() == 0 {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Evaluates `compiled_unnest.elem_conjuncts` on `target.elements` restricted to `elem_rows`
/// (decoding strictly `elem_filter_masks`), returning `Option<UnnestFinalPlan>` (`None` when 0
/// unnested rows survive).
#[expect(clippy::too_many_arguments)]
pub(crate) fn eval_unnest_elem_filter(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    target: &UnnestListTarget,
    offsets_plan: &UnnestOffsetsPlan,
    elem_rows: RowSet,
    cu: &CompiledUnnest,
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<UnnestFinalPlan>> {
    let mut cur_elem_rows = elem_rows;
    let mut elem_arr = if cu.masks.elem_filter_masks.is_empty() {
        StructArray::try_new(
            FieldNames::default(),
            Vec::new(),
            usize::try_from(cur_elem_rows.len()).unwrap_or(0),
            Validity::NonNullable,
        )?
        .into_array()
    } else {
        decode_plan_with_masks(
            state,
            runtime,
            &target.elements,
            &cur_elem_rows,
            bufs,
            &cu.masks.elem_filter_masks,
            false,
            true,
            exec_ctx,
        )?
    };

    for conj in &cu.elem_conjuncts {
        let len = elem_arr.len();
        if len == 0 {
            cur_elem_rows = RowSet::empty();
            break;
        }
        let live_eval = Blueprint::snapshot_dynamic_expr(&conj.eval);
        let mask = apply_bound_rebound(elem_arr.clone(), &live_eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx)?;
        let surv = mask.true_count();
        if surv == 0 {
            cur_elem_rows = RowSet::empty();
            break;
        }
        if surv < len {
            elem_arr = elem_arr.filter(mask.clone())?;
            cur_elem_rows = narrow_active_rows(&cur_elem_rows, &mask, surv);
        }
    }

    let cached_filtered_elem = if cur_elem_rows.is_empty()
        || cu.masks.elem_project_masks.is_empty()
        || cu.masks.elem_filter_masks.is_empty()
    {
        None
    } else {
        Some(materialize_filter_preserving_encodings(elem_arr, exec_ctx)?)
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
    )
}

/// Builds [`UnnestFinalPlan`] in a single $O(M + R)$ forward scan over `offsets_plan` and
/// `final_elem_rows` (`None` when `total_unnested_rows == 0`).
pub(crate) fn build_unnest_final_plan(
    offsets_plan: &UnnestOffsetsPlan,
    final_elem_rows: RowSet,
    cached_filtered_elem: Option<ArrayRef>,
    keep_synth_nulls: bool,
) -> VortexResult<Option<UnnestFinalPlan>> {
    let parent_ordinals = &offsets_plan.parent_ordinals;
    if parent_ordinals.len() != offsets_plan.entries.len() {
        vortex_bail!(
            "Internal error: unnest parent_ordinals len {} != entries len {}",
            parent_ordinals.len(),
            offsets_plan.entries.len()
        );
    }

    let effective_synth_null = offsets_plan.has_any_synth_null && keep_synth_nulls;
    let elem_runs = final_elem_rows.to_runs_vec();
    let need_gather = !offsets_plan.is_monotonic_disjoint
        || (effective_synth_null && !final_elem_rows.is_empty());

    let mut surv_parent_runs: Vec<Range<u64>> = Vec::new();
    let mut ends_u64: Vec<u64> = Vec::with_capacity(parent_ordinals.len());
    let mut cum_rows: u64 = 0;

    let mut gather_indices: BufferMut<u64> = BufferMut::empty();
    let mut gather_valid: BitBufferMut = BitBufferMut::empty();

    if offsets_plan.is_monotonic_disjoint && !need_gather {
        // Fast path (`99.9%` of queries: monotonic `Plan::List`, either `Drop` or `PreserveNulls`
        // with zero surviving synthesized NULLs, OR all-NULL with 0 real elements):
        // Single two-pointer cursor across `elem_runs` in strictly O(M + |elem_runs|)!
        let mut run_idx = 0usize;
        for (&p_ord, entry) in parent_ordinals.iter().zip(&offsets_plan.entries) {
            let k: u64 = match entry {
                ParentListEntry::Drop => 0,
                ParentListEntry::SynthNull => u64::from(keep_synth_nulls),
                ParentListEntry::Span(span) => {
                    while run_idx < elem_runs.len() && elem_runs[run_idx].end <= span.start {
                        run_idx += 1;
                    }
                    let mut c = 0_u64;
                    let mut probe = run_idx;
                    while probe < elem_runs.len() && elem_runs[probe].start < span.end {
                        let lo = elem_runs[probe].start.max(span.start);
                        let hi = elem_runs[probe].end.min(span.end);
                        c += hi.saturating_sub(lo);
                        if elem_runs[probe].end <= span.end {
                            run_idx = probe + 1;
                        }
                        probe += 1;
                    }
                    c
                }
            };
            if k > 0 {
                push_coalesced_row(&mut surv_parent_runs, p_ord);
                cum_rows = cum_rows.saturating_add(k);
                ends_u64.push(cum_rows);
            }
        }
    } else {
        // General path (`need_gather == true`): build `0..K` positional lookup over `final_elem_rows`
        // so both synthesized NULL interleaving and non-monotonic spans map to exact `0..K` offsets.
        let elem_ordinals: Vec<u64> = elem_runs.into_iter().flatten().collect();
        for (&p_ord, entry) in parent_ordinals.iter().zip(&offsets_plan.entries) {
            let mut k = 0_u64;
            match entry {
                ParentListEntry::Drop => {}
                ParentListEntry::SynthNull => {
                    if keep_synth_nulls {
                        k = 1;
                        gather_indices.push(0);
                        gather_valid.append(false);
                    }
                }
                ParentListEntry::Span(span) => {
                    let lo_pos = elem_ordinals.partition_point(|&e| e < span.start);
                    let hi_pos = elem_ordinals.partition_point(|&e| e < span.end);
                    for pos in lo_pos..hi_pos {
                        k += 1;
                        gather_indices.push(pos as u64);
                        gather_valid.append(true);
                    }
                }
            }
            if k > 0 {
                push_coalesced_row(&mut surv_parent_runs, p_ord);
                cum_rows = cum_rows.saturating_add(k);
                ends_u64.push(cum_rows);
            }
        }
    }

    if cum_rows == 0 {
        return Ok(None);
    }
    let total_unnested_rows = usize::try_from(cum_rows)
        .map_err(|_| vortex_err!("unnested row count {cum_rows} exceeds usize"))?;
    let ends_arr = build_ends_array(&ends_u64, cum_rows);
    let elem_gather_indices = if need_gather {
        let validity = if effective_synth_null {
            Validity::from(gather_valid.freeze())
        } else {
            Validity::NonNullable
        };
        Some(PrimitiveArray::new(gather_indices.freeze(), validity).into_array())
    } else {
        None
    };

    Ok(Some(UnnestFinalPlan {
        orig_parent_rows: offsets_plan.parent_rows.clone(),
        surviving_parent_rows: RowSet::from_ranges(surv_parent_runs),
        final_elem_rows,
        ends_arr,
        total_unnested_rows,
        elem_gather_indices,
        cached_filtered_elem,
        remaining_offsets: None,
    }))
}

#[inline]
fn push_coalesced_row(runs: &mut Vec<Range<u64>>, row: u64) {
    if let Some(last) = runs.last_mut()
        && last.end == row
    {
        last.end = row + 1;
    } else {
        runs.push(row..(row + 1));
    }
}

fn build_ends_array(ends_u64: &[u64], last_end: u64) -> ArrayRef {
    if last_end <= u64::try_from(i32::MAX).unwrap_or(u64::MAX) {
        let ends_u32: Vec<u32> = ends_u64.iter().map(|&e| e as u32).collect();
        PrimitiveArray::from_iter(ends_u32).into_array()
    } else {
        PrimitiveArray::from_iter(ends_u64.iter().copied()).into_array()
    }
}

/// Collects Wave-U3 I/O requests for surviving parent columns (`parent_masks` on
/// `surviving_parent_rows`, consulting `state.col_cache` on `orig_parent_rows` first!) and any
/// remaining projected element subfields (`elem_remaining_project_masks` on `final_elem_rows`).
pub(crate) fn collect_unnest_project_reads(
    state: &LeaseState,
    blueprint: &Blueprint,
    root_plan: &Plan,
    target: &UnnestListTarget,
    final_plan: &UnnestFinalPlan,
    cu: &CompiledUnnest,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    if !cu.masks.parent_masks.is_empty() && !final_plan.surviving_parent_rows.is_empty() {
        collect_parent_reads_with_orig_cache(
            state,
            blueprint,
            root_plan,
            &final_plan.orig_parent_rows,
            &final_plan.surviving_parent_rows,
            &cu.masks.parent_masks,
            true,
            out,
        )?;
    }
    if !cu.masks.elem_remaining_project_masks.is_empty() && !final_plan.final_elem_rows.is_empty() {
        state.collect_reads_with_masks(
            blueprint,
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
    state: &LeaseState,
    blueprint: &Blueprint,
    plan: &Plan,
    orig_parent_rows: &RowSet,
    surviving_parent_rows: &RowSet,
    masks: &[FieldMask],
    is_root: bool,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    if masks.is_empty() || surviving_parent_rows.is_empty() {
        return Ok(());
    }
    if is_root && let Plan::Struct { fields, .. } = plan {
        let sf_opt = fields.dtype().as_struct_fields_opt();
        for (idx, child) in fields.fields(masks)? {
            let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                None => vec![FieldMask::All],
            };
            let is_full_child = child_masks.iter().any(FieldMask::matches_all);
            let slot = blueprint.slot_for_field_id(FieldId(idx));
            let in_cache = is_full_child
                && (state.col_cache.has(slot, surviving_parent_rows)
                    || state.col_cache.has(slot, orig_parent_rows));
            if !in_cache {
                let field_plan_path = PlanPath::root_field(idx);
                state.collect_reads_at_plan_path(
                    blueprint,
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
            state.collect_reads_at_plan_path(
                blueprint,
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
    if let Plan::Indexed { data, .. } | Plan::Deleted { data, .. } = plan {
        return collect_parent_reads_with_orig_cache(
            state,
            blueprint,
            data,
            orig_parent_rows,
            surviving_parent_rows,
            masks,
            is_root,
            out,
        );
    }
    state.collect_reads_with_masks(blueprint, plan, surviving_parent_rows, masks, is_root, out)
}

/// Executes Wave-U3 `Plan::List` unnest decode + `RunEndArray` parent assembly + `post_filter` + `projection`.
pub(crate) fn execute_unnest_decode(
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    target: &UnnestListTarget,
    mut final_plan: UnnestFinalPlan,
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<DecodedOutput> {
    let (Some(spec), Some(cu)) = (
        runtime.bindings.blueprint.unnest_spec().cloned(),
        runtime.bindings.blueprint.compiled_unnest().cloned(),
    ) else {
        vortex_bail!("Internal error: execute_unnest_decode called on non-Unnest Blueprint");
    };

    let n = final_plan.total_unnested_rows;
    if n == 0 {
        return Ok(DecodedOutput::Empty);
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
        let projected_elem_dtype =
            FieldMaskOps::project_dtype(&raw_elem_dtype, &cu.masks.elem_project_masks);

        let k_elem_opt: Option<ArrayRef> = if final_plan.final_elem_rows.is_empty() {
            None
        } else {
            let rem_opt = if cu.masks.elem_remaining_project_masks.is_empty() {
                None
            } else {
                Some(decode_plan_with_masks(
                    state,
                    runtime,
                    &target.elements,
                    &final_plan.final_elem_rows,
                    bufs,
                    &cu.masks.elem_remaining_project_masks,
                    false,
                    true,
                    exec_ctx,
                )?)
            };
            match (final_plan.cached_filtered_elem.take(), rem_opt) {
                (None, Some(rem)) => Some(rem),
                (Some(cached), None) => Some(project_cached_elem_to_masks(
                    cached,
                    &projected_elem_dtype,
                    &cu.masks.elem_project_masks,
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

        let mut assembled = match (k_elem_opt, &final_plan.elem_gather_indices) {
            (None, _) => {
                ConstantArray::new(Scalar::null(projected_elem_dtype.as_nullable()), n).into_array()
            }
            (Some(k_arr), None) => k_arr,
            (Some(k_arr), Some(indices)) => {
                materialize_gather_take(&k_arr, indices.clone(), exec_ctx)?
            }
        };
        if spec.null_handling.preserves_nulls() && !assembled.dtype().is_nullable() {
            assembled = execute_projected_array(
                assembled.cast(assembled.dtype().as_nullable())?,
                exec_ctx,
            )?;
        }
        Some(assembled)
    };

    // 2. Decode surviving sibling parent columns (`P` rows) and wrap in `RunEndArray` (`N` rows)!
    let root_plan = Arc::clone(&state.lease.plan);
    let parent_struct_opt = if cu.masks.parent_masks.is_empty() {
        None
    } else {
        Some(decode_parent_plan_with_orig_cache(
            state,
            runtime,
            &root_plan,
            &final_plan.orig_parent_rows,
            &final_plan.surviving_parent_rows,
            &cu.masks.parent_masks,
            bufs,
            exec_ctx,
        )?)
    };

    // 3. Assemble the virtual-row `StructArray` of length `N` (with `RunEnd` on every sibling parent column!).
    let virtual_row = assemble_virtual_row_struct(
        parent_struct_opt,
        elem_col_opt,
        spec.list_path.parts(),
        &final_plan.ends_arr,
        n,
        exec_ctx,
    )?;

    // 4. Apply `post_filter` (preserving `RunEndArray` on parent columns) + `projection`.
    let parent_base = runtime.row_idx_base(&state.lease);
    finish_unnest_virtual_row(
        virtual_row,
        &final_plan.ends_arr,
        &final_plan.surviving_parent_rows,
        parent_base,
        &spec,
        runtime,
        exec_ctx,
    )
}

fn project_cached_elem_to_masks(
    cached: ArrayRef,
    projected_elem_dtype: &DType,
    elem_project_masks: &[FieldMask],
) -> VortexResult<ArrayRef> {
    if elem_project_masks.iter().any(FieldMask::matches_all) {
        return Ok(cached);
    }
    project_cached_elem_to_dtype(cached, projected_elem_dtype)
}

fn project_cached_elem_to_dtype(
    cached: ArrayRef,
    projected_elem_dtype: &DType,
) -> VortexResult<ArrayRef> {
    if cached.dtype() == projected_elem_dtype {
        return Ok(cached);
    }
    let Some(st) = cached.as_opt::<vortex_array::arrays::Struct>() else {
        return Ok(cached);
    };
    let DType::Struct(want_sf, _) = projected_elem_dtype else {
        return Ok(cached);
    };
    let mut fields = Vec::with_capacity(want_sf.nfields());
    for (idx, fname) in want_sf.names().iter().enumerate() {
        let f = st.unmasked_field_by_name(fname)?.clone();
        if let Some(want_ft) = want_sf.field_by_index(idx) {
            fields.push(project_cached_elem_to_dtype(f, &want_ft)?);
        } else {
            fields.push(f);
        }
    }
    Ok(StructArray::try_new(
        want_sf.names().clone(),
        fields,
        cached.len(),
        st.struct_validity(),
    )?
    .into_array())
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
                    fields.push(project_cached_elem_to_dtype(cf.clone(), &ft)?);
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
    state: &mut LeaseState,
    runtime: &LeaseRuntime,
    plan: &Plan,
    orig_parent_rows: &RowSet,
    surviving_parent_rows: &RowSet,
    masks: &[FieldMask],
    bufs: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let mut cur = plan;
    while let Plan::Indexed { data, .. } | Plan::Deleted { data, .. } = cur {
        cur = data;
    }
    if let Plan::Struct { fields, .. } = cur {
        let projected = fields.fields(masks)?;
        let mut names = Vec::with_capacity(projected.len());
        let mut cols = Vec::with_capacity(projected.len());
        let sf_opt = fields.dtype().as_struct_fields_opt();
        for (idx, child) in projected {
            let name = sf_opt
                .and_then(|sf| sf.field_name(idx).cloned())
                .unwrap_or_else(|| format!("c_{idx}").into());
            let child_masks = FieldMaskOps::step(masks, &Field::Name(name.clone()));
            let is_full_child = child_masks.iter().any(FieldMask::matches_all);
            let slot = runtime.bindings.blueprint.slot_for_field_id(FieldId(idx));
            let child_path = FieldPath::from_name(name.clone());
            names.push(name);
            if is_full_child
                && let Some(cached_surv) = state
                    .col_cache
                    .get_or_materialize(slot, surviving_parent_rows)?
            {
                cols.push(cached_surv);
            } else if is_full_child
                && surviving_parent_rows != orig_parent_rows
                && let Some(cached_orig) =
                    state.col_cache.get_or_materialize(slot, orig_parent_rows)?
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
                    state,
                    runtime,
                    &child,
                    surviving_parent_rows,
                    bufs,
                    &child_masks,
                    &field_plan_path,
                    Some(&child_path),
                    true,
                    exec_ctx,
                )?;
                if is_full_child {
                    state
                        .col_cache
                        .insert(slot, surviving_parent_rows.clone(), arr.clone());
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
                state,
                runtime,
                &val_plan,
                surviving_parent_rows,
                bufs,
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
        return Ok(StructArray::try_new(field_names, cols, len, validity)?.into_array());
    }

    decode_plan_with_masks(
        state,
        runtime,
        plan,
        surviving_parent_rows,
        bufs,
        masks,
        true,
        true,
        exec_ctx,
    )
}

fn assemble_virtual_row_struct(
    parent_struct_opt: Option<ArrayRef>,
    elem_col_opt: Option<ArrayRef>,
    list_parts: &[Field],
    ends_arr: &ArrayRef,
    total_len: usize,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if list_parts.is_empty() {
        return match elem_col_opt {
            Some(ec) => Ok(ec),
            None => Ok(StructArray::try_new(
                FieldNames::empty(),
                Vec::new(),
                total_len,
                Validity::NonNullable,
            )?
            .into_array()),
        };
    }

    let Some(Field::Name(target_name)) = list_parts.first() else {
        vortex_bail!("UnnestSpec list_path must consist of Field::Name steps");
    };
    let rest_parts = &list_parts[1..];

    let mut out_names: Vec<FieldName> = Vec::new();
    let mut out_cols: Vec<ArrayRef> = Vec::new();
    let mut out_validity = Validity::NonNullable;
    let mut inserted_target = false;

    if let Some(parent_arr) = parent_struct_opt {
        let p_st = parent_arr.execute::<StructArray>(exec_ctx)?;
        out_validity = expand_struct_validity_with_run_end(
            p_st.struct_validity(),
            ends_arr,
            total_len,
            exec_ctx,
        )?;
        for (fname, f_arr) in p_st.names().iter().zip(p_st.iter_unmasked_fields()) {
            if fname == target_name {
                inserted_target = true;
                if rest_parts.is_empty() {
                    if let Some(ec) = elem_col_opt.clone() {
                        out_names.push(fname.clone());
                        out_cols.push(ec);
                    }
                } else {
                    let nested = assemble_virtual_row_struct(
                        Some(f_arr.clone()),
                        elem_col_opt.clone(),
                        rest_parts,
                        ends_arr,
                        total_len,
                        exec_ctx,
                    )?;
                    out_names.push(fname.clone());
                    out_cols.push(nested);
                }
            } else {
                out_names.push(fname.clone());
                out_cols.push(wrap_in_run_end(ends_arr.clone(), f_arr.clone(), total_len));
            }
        }
    }

    if !inserted_target {
        if rest_parts.is_empty() {
            if let Some(ec) = elem_col_opt {
                out_names.push(target_name.clone());
                out_cols.push(ec);
            }
        } else {
            let nested = assemble_virtual_row_struct(
                None,
                elem_col_opt,
                rest_parts,
                ends_arr,
                total_len,
                exec_ctx,
            )?;
            out_names.push(target_name.clone());
            out_cols.push(nested);
        }
    }

    Ok(StructArray::try_new(
        FieldNames::from(out_names),
        out_cols,
        total_len,
        out_validity,
    )?
    .into_array())
}

#[inline]
fn wrap_in_run_end(ends: ArrayRef, values: ArrayRef, total_len: usize) -> ArrayRef {
    // SAFETY: `ends` is a non-nullable unsigned integer `PrimitiveArray` of strictly increasing
    // positive values whose length equals `values.len()` and whose last value equals `total_len`.
    unsafe { RunEnd::new_unchecked(ends, values, 0, total_len) }.into_array()
}

fn expand_struct_validity_with_run_end(
    parent_validity: Validity,
    ends_arr: &ArrayRef,
    total_len: usize,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Validity> {
    match parent_validity {
        Validity::NonNullable => Ok(Validity::NonNullable),
        Validity::AllValid => Ok(Validity::AllValid),
        Validity::AllInvalid => Ok(Validity::AllInvalid),
        Validity::Array(v_arr) => {
            let re = wrap_in_run_end(ends_arr.clone(), v_arr, total_len);
            let bools = re.execute::<BoolArray>(exec_ctx)?;
            Ok(Validity::from(bools.to_bit_buffer()))
        }
    }
}

fn finish_unnest_virtual_row(
    mut virtual_row: ArrayRef,
    ends_arr: &ArrayRef,
    surviving_parent_rows: &RowSet,
    parent_base: u64,
    spec: &UnnestSpec,
    runtime: &LeaseRuntime,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<DecodedOutput> {
    // Evaluate both expressions against the same physical parents. The
    // post-filter sees the original runs and projection sees the survivors.
    let parent_ids = LazyCell::new(|| {
        let mut parent_global_ids =
            Vec::with_capacity(usize::try_from(surviving_parent_rows.len()).unwrap_or(0));
        for run in surviving_parent_rows.to_runs_vec() {
            for parent_ord in run {
                parent_global_ids.push(parent_base.saturating_add(parent_ord));
            }
        }
        PrimitiveArray::from_iter(parent_global_ids).into_array()
    });
    let mut active_ends = ends_arr.clone();
    let mut post_run_keep: Option<Mask> = None;
    if let Some(post_expr) = &spec.post_filter {
        let live_post = Blueprint::snapshot_dynamic_expr(post_expr);
        let post = if expr_contains_row_idx(&live_post) {
            let row_ids =
                wrap_in_run_end(ends_arr.clone(), (*parent_ids).clone(), virtual_row.len());
            let rebound = rebind_bound_expr(&live_post, virtual_row.dtype())?;
            apply_bound_with_row_idx(&rebound, &virtual_row, &row_ids)?
        } else {
            apply_bound_rebound(virtual_row.clone(), &live_post)?
        };
        let post_mask = post
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx)?;
        let surv = post_mask.true_count();
        if surv == 0 {
            return Ok(DecodedOutput::Empty);
        }
        if surv < virtual_row.len() {
            let (filtered, new_ends, run_keep_mask) = filter_virtual_row_preserving_run_end(
                virtual_row,
                ends_arr,
                &post_mask,
                surv,
                exec_ctx,
            )?;
            virtual_row = filtered;
            active_ends = new_ends;
            post_run_keep = Some(run_keep_mask);
        }
    }

    let proj_expr = &spec.projection;
    let out_arr = if proj_expr.is_root() {
        virtual_row
    } else if expr_contains_row_idx(proj_expr) {
        let mut parent_ids_arr = (*parent_ids).clone();
        if let Some(keep_mask) = post_run_keep
            && !keep_mask.all_true()
        {
            parent_ids_arr = materialize_filter_preserving_encodings(
                parent_ids_arr.filter(keep_mask)?,
                exec_ctx,
            )?;
        }
        let row_ids_arr = if parent_ids_arr.len() == 1 {
            let sc = parent_ids_arr.execute_scalar(0, exec_ctx)?;
            ConstantArray::new(sc, virtual_row.len()).into_array()
        } else {
            wrap_in_run_end(active_ends, parent_ids_arr, virtual_row.len())
        };
        let rebound = rebind_bound_expr(proj_expr, virtual_row.dtype())?;
        let applied = if runtime.bindings.blueprint.has_dict_projection_pushdown() {
            eval_expr_with_dict_pushdown(
                &rebound,
                &virtual_row,
                Some(&row_ids_arr),
                runtime,
                exec_ctx,
            )?
        } else {
            apply_bound_with_row_idx(&rebound, &virtual_row, &row_ids_arr)?
        };
        execute_projected_array(applied, exec_ctx)?
    } else if runtime.bindings.blueprint.has_dict_projection_pushdown() {
        let rebound = rebind_bound_expr(proj_expr, virtual_row.dtype())?;
        let applied =
            eval_expr_with_dict_pushdown(&rebound, &virtual_row, None, runtime, exec_ctx)?;
        execute_projected_array(applied, exec_ctx)?
    } else {
        let applied = apply_bound_rebound(virtual_row, proj_expr)?;
        execute_projected_array(applied, exec_ctx)?
    };

    if out_arr.is_empty() {
        Ok(DecodedOutput::Empty)
    } else {
        Ok(DecodedOutput::Project(out_arr))
    }
}

fn filter_virtual_row_preserving_run_end(
    virtual_row: ArrayRef,
    ends_arr: &ArrayRef,
    post_mask: &Mask,
    surv_len: usize,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<(ArrayRef, ArrayRef, Mask)> {
    let ends_u64 = ends_arr
        .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
        .execute::<PrimitiveArray>(exec_ctx)?;
    let ends_slice = ends_u64.as_slice::<u64>();
    let post_bits = post_mask.to_bit_buffer();

    let mut new_ends_u64: Vec<u64> = Vec::with_capacity(ends_slice.len());
    let mut run_keep_bits = BitBufferMut::with_capacity(ends_slice.len());
    let mut prev_end = 0usize;
    let mut new_cum = 0_u64;

    for &end_u64 in ends_slice {
        let end = usize::try_from(end_u64).unwrap_or(post_bits.len());
        let kept_in_run = post_bits.slice(prev_end..end).true_count() as u64;
        if kept_in_run > 0 {
            new_cum += kept_in_run;
            new_ends_u64.push(new_cum);
            run_keep_bits.append(true);
        } else {
            run_keep_bits.append(false);
        }
        prev_end = end;
    }

    let new_ends_arr = build_ends_array(&new_ends_u64, new_cum);
    let run_keep_mask = Mask::from_buffer(run_keep_bits.freeze());

    let filtered = filter_node_preserving_run_end(
        virtual_row,
        ends_arr,
        &new_ends_arr,
        &run_keep_mask,
        post_mask,
        surv_len,
        exec_ctx,
    )?;
    Ok((filtered, new_ends_arr, run_keep_mask))
}

fn filter_node_preserving_run_end(
    arr: ArrayRef,
    orig_ends_arr: &ArrayRef,
    new_ends_arr: &ArrayRef,
    run_keep_mask: &Mask,
    post_mask: &Mask,
    surv_len: usize,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if let Some(re) = arr.as_opt::<RunEnd>()
        && re.offset() == 0
        && ArrayRef::ptr_eq(re.ends(), orig_ends_arr)
        && re.values().len() == run_keep_mask.len()
    {
        let new_vals = if run_keep_mask.all_true() {
            re.values().clone()
        } else {
            materialize_filter_preserving_encodings(
                re.values().filter(run_keep_mask.clone())?,
                exec_ctx,
            )?
        };
        return Ok(wrap_in_run_end(new_ends_arr.clone(), new_vals, surv_len));
    }

    if let Some(st) = arr.as_opt::<vortex_array::arrays::Struct>() {
        let names = st.names().clone();
        let mut new_fields = Vec::with_capacity(st.struct_fields().nfields());
        for f in st.iter_unmasked_fields() {
            new_fields.push(filter_node_preserving_run_end(
                f.clone(),
                orig_ends_arr,
                new_ends_arr,
                run_keep_mask,
                post_mask,
                surv_len,
                exec_ctx,
            )?);
        }
        let new_validity = st.struct_validity().filter(post_mask)?;
        return Ok(StructArray::try_new(names, new_fields, surv_len, new_validity)?.into_array());
    }

    materialize_filter_preserving_encodings(arr.filter(post_mask.clone())?, exec_ctx)
}

struct NonFilterNonScalarFn;

impl Matcher for NonFilterNonScalarFn {
    type Match<'a> = &'a ArrayRef;

    #[inline]
    fn matches(array: &ArrayRef) -> bool {
        !array.is::<Filter>() && !array.is::<vortex_array::arrays::scalar_fn::AnyScalarFn>()
    }

    #[inline]
    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        Self::matches(array).then_some(array)
    }
}

fn materialize_filter_preserving_encodings(
    arr: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let arr = if !NonFilterNonScalarFn::matches(&arr) {
        arr.execute_until::<NonFilterNonScalarFn>(ctx)?
    } else {
        arr
    };
    if let Some(st) = arr.as_opt::<vortex_array::arrays::Struct>() {
        let any_lazy = st
            .iter_unmasked_fields()
            .any(|f| !NonFilterNonScalarFn::matches(f));
        if !any_lazy {
            return Ok(arr);
        }
        let names = st.names().clone();
        let len = arr.len();
        let validity = st.struct_validity();
        let mut fields = Vec::with_capacity(st.struct_fields().nfields());
        for f in st.iter_unmasked_fields() {
            fields.push(materialize_filter_preserving_encodings(f.clone(), ctx)?);
        }
        return Ok(StructArray::try_new(names, fields, len, validity)?.into_array());
    }
    Ok(arr)
}

/// Executes `source.take(indices)` and materializes temporary gather `Dict` wrappers into flat
/// columns while preserving `StructArray` field non-nullability (via `TakeReduce for Struct`) and
/// any genuine underlying `DictArray` columns.
fn materialize_gather_take(
    source: &ArrayRef,
    indices: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if let Some(src_st) = source.as_opt::<vortex_array::arrays::Struct>() {
        let taken_st = source.take(indices)?.execute::<StructArray>(ctx)?;
        let len = taken_st.len();
        let names = taken_st.names().clone();
        let validity = taken_st.struct_validity();
        let mut fields = Vec::with_capacity(src_st.struct_fields().nfields());
        for (orig_f, taken_f) in src_st
            .iter_unmasked_fields()
            .zip(taken_st.iter_unmasked_fields())
        {
            fields.push(materialize_taken_child(orig_f, taken_f.clone(), ctx)?);
        }
        return Ok(StructArray::try_new(names, fields, len, validity)?.into_array());
    }
    let taken = source.take(indices)?;
    materialize_taken_child(source, taken, ctx)
}

fn materialize_taken_child(
    orig: &ArrayRef,
    taken: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if let Some(orig_st) = orig.as_opt::<vortex_array::arrays::Struct>() {
        let taken_st = taken.execute::<StructArray>(ctx)?;
        let len = taken_st.len();
        let names = taken_st.names().clone();
        let validity = taken_st.struct_validity();
        let mut fields = Vec::with_capacity(orig_st.struct_fields().nfields());
        for (of, tf) in orig_st
            .iter_unmasked_fields()
            .zip(taken_st.iter_unmasked_fields())
        {
            fields.push(materialize_taken_child(of, tf.clone(), ctx)?);
        }
        return Ok(StructArray::try_new(names, fields, len, validity)?.into_array());
    }
    if orig.is::<vortex_array::arrays::Dict>() {
        let stepped = materialize_filter_preserving_encodings(taken, ctx)?;
        if let Some(d) = stepped.as_opt::<vortex_array::arrays::Dict>() {
            let codes = d.codes().clone().execute::<Canonical>(ctx)?.into_array();
            return Ok(DictArray::try_new(codes, d.values().clone())?.into_array());
        }
        return Ok(stepped);
    }
    Ok(taken.execute::<Canonical>(ctx)?.into_array())
}

struct NonSliceNonScalarFn;

impl Matcher for NonSliceNonScalarFn {
    type Match<'a> = &'a ArrayRef;

    #[inline]
    fn matches(array: &ArrayRef) -> bool {
        !array.is::<Slice>() && !array.is::<vortex_array::arrays::scalar_fn::AnyScalarFn>()
    }

    #[inline]
    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        Self::matches(array).then_some(array)
    }
}

/// Sub-slices an emitted unnested batch according to [`crate::plan::Chunking`] while executing
/// outer `SliceArray` wrappers into direct `StructArray` / `RunEndArray` / `ConstantArray` /
/// `DictArray` / canonical representations.
pub(crate) fn slice_unnest_batch(
    arr: &ArrayRef,
    range: Range<usize>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let sliced = arr.slice(range)?;
    materialize_slice_preserving_encodings(sliced, ctx)
}

fn materialize_slice_preserving_encodings(
    arr: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let arr = if !NonSliceNonScalarFn::matches(&arr) {
        arr.execute_until::<NonSliceNonScalarFn>(ctx)?
    } else {
        arr
    };
    if let Some(st) = arr.as_opt::<vortex_array::arrays::Struct>() {
        let names = st.names().clone();
        let len = arr.len();
        let validity = st.struct_validity();
        let mut fields = Vec::with_capacity(st.struct_fields().nfields());
        for f in st.iter_unmasked_fields() {
            fields.push(materialize_slice_preserving_encodings(f.clone(), ctx)?);
        }
        return Ok(StructArray::try_new(names, fields, len, validity)?.into_array());
    }
    if let Some(re) = arr.as_opt::<RunEnd>() {
        let ends = materialize_slice_preserving_encodings(re.ends().clone(), ctx)?;
        let values = materialize_slice_preserving_encodings(re.values().clone(), ctx)?;
        if ends.len() == re.ends().len() && values.len() == re.values().len() {
            // SAFETY: `ends`, `values`, `offset`, and `len` preserve the RunEndArray invariants.
            return Ok(
                unsafe { RunEnd::new_unchecked(ends, values, re.offset(), re.len()) }.into_array(),
            );
        }
        return RunEnd::try_new(ends, values, ctx).map(IntoArray::into_array);
    }
    if let Some(dict) = arr.as_opt::<vortex_array::arrays::Dict>() {
        let codes = materialize_slice_preserving_encodings(dict.codes().clone(), ctx)?;
        return Ok(DictArray::try_new(codes, dict.values().clone())?.into_array());
    }
    Ok(arr)
}

// ---------------------------------------------------------------------------
// Array-level Fallback (`Plan::Leaf` / `ListArray` / `ListViewArray` / `FixedSizeListArray`)
// ---------------------------------------------------------------------------

struct NonLazyListLike;

impl Matcher for NonLazyListLike {
    type Match<'a> = &'a ArrayRef;

    #[inline]
    fn matches(array: &ArrayRef) -> bool {
        array.is::<vortex_array::arrays::List>()
            || array.is::<vortex_array::arrays::ListView>()
            || array.is::<vortex_array::arrays::FixedSizeList>()
    }

    #[inline]
    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        Self::matches(array).then_some(array)
    }
}

/// Executes `Emit::Unnest` over an already-decoded parent batch `decoded` (handling `ListArray`,
/// out-of-order / overlapping `ListViewArray`, and `FixedSizeListArray`, while still emitting
/// repeated parent columns as `RunEndArray`).
pub(crate) fn execute_unnest_on_decoded_batch(
    decoded: ArrayRef,
    parent_rows: &RowSet,
    parent_base: u64,
    runtime: &LeaseRuntime,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<DecodedOutput> {
    let (Some(spec), Some(cu)) = (
        runtime.bindings.blueprint.unnest_spec().cloned(),
        runtime.bindings.blueprint.compiled_unnest().cloned(),
    ) else {
        vortex_bail!(
            "Internal error: execute_unnest_on_decoded_batch called on non-Unnest Blueprint"
        );
    };

    let m = decoded.len();
    if m == 0 {
        return Ok(DecodedOutput::Empty);
    }

    let (list_arr, ancestor_valid_bits) =
        extract_list_array_and_ancestor_validity(&decoded, spec.list_path.parts(), exec_ctx)?;
    let list_resolved = if NonLazyListLike::matches(&list_arr) {
        list_arr
    } else {
        list_arr.execute_until::<NonLazyListLike>(exec_ctx)?
    };

    let (elements, spans, list_valid_mask) =
        if let Some(list) = list_resolved.as_opt::<vortex_array::arrays::List>() {
            let elems = list.elements().clone();
            let offs = list
                .offsets()
                .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
                .execute::<PrimitiveArray>(exec_ctx)?;
            let s = offs.as_slice::<u64>();
            let mut spans = Vec::with_capacity(m);
            for i in 0..m {
                let a = usize::try_from(s[i]).unwrap_or(0);
                let b = usize::try_from(s[i + 1]).unwrap_or(a);
                spans.push(a..b);
            }
            let vm = list.validity()?.execute_mask(m, exec_ctx)?;
            (elems, spans, vm)
        } else if let Some(view) = list_resolved.as_opt::<vortex_array::arrays::ListView>() {
            let elems = view.elements().clone();
            let offs = view
                .offsets()
                .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
                .execute::<PrimitiveArray>(exec_ctx)?;
            let sizes = view
                .sizes()
                .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
                .execute::<PrimitiveArray>(exec_ctx)?;
            let o_slice = offs.as_slice::<u64>();
            let z_slice = sizes.as_slice::<u64>();
            let mut spans = Vec::with_capacity(m);
            for i in 0..m {
                let a = usize::try_from(o_slice[i]).unwrap_or(0);
                let len = usize::try_from(z_slice[i]).unwrap_or(0);
                spans.push(a..a.saturating_add(len));
            }
            let vm = view.validity()?.execute_mask(m, exec_ctx)?;
            (elems, spans, vm)
        } else if let Some(fsl) = list_resolved.as_opt::<vortex_array::arrays::FixedSizeList>() {
            let elems = fsl.elements().clone();
            let stride = fsl.list_size() as usize;
            let mut spans = Vec::with_capacity(m);
            for i in 0..m {
                let a = i.saturating_mul(stride);
                spans.push(a..a.saturating_add(stride));
            }
            let vm = fsl.validity()?.execute_mask(m, exec_ctx)?;
            (elems, spans, vm)
        } else {
            vortex_bail!(
                "Emit::Unnest expected List, ListView, or FixedSizeList at {}, got {}",
                spec.list_path,
                list_resolved.encoding_id()
            );
        };

    let elem_pass_mask: Option<Mask> = if !cu.elem_conjuncts.is_empty() && !elements.is_empty() {
        let mut combined: Option<BitBuffer> = None;
        for conj in &cu.elem_conjuncts {
            let live_eval = Blueprint::snapshot_dynamic_expr(&conj.eval);
            let cm = apply_bound_rebound(elements.clone(), &live_eval)?
                .execute::<BoolArray>(exec_ctx)?
                .to_mask_fill_null_false(exec_ctx)?;
            if cm.true_count() == 0 {
                combined = Some(BitBuffer::new_unset(elements.len()));
                break;
            }
            let bits = cm.to_bit_buffer();
            combined = Some(match combined {
                Some(prev) => &prev & &bits,
                None => bits,
            });
        }
        combined.map(Mask::from_buffer)
    } else {
        None
    };

    let keep_synth_nulls = if spec.null_handling.preserves_nulls() {
        synth_null_passes_elem_filter(elements.dtype(), &cu.elem_conjuncts, exec_ctx)?
    } else {
        false
    };

    let mut parent_keep = BitBufferMut::with_capacity(m);
    let mut ends_u64: Vec<u64> = Vec::with_capacity(m);
    let mut cum_rows = 0_u64;
    let mut gather_indices: BufferMut<u64> = BufferMut::empty();
    let mut gather_valid: BitBufferMut = BitBufferMut::empty();
    let mut has_any_synth_null = false;

    for (i, span) in spans.iter().enumerate() {
        let is_valid =
            ancestor_valid_bits.as_ref().is_none_or(|b| b.value(i)) && list_valid_mask.value(i);
        let mut k = 0_u64;
        if !is_valid {
            if spec.null_handling.preserves_nulls() && keep_synth_nulls {
                k = 1;
                has_any_synth_null = true;
                gather_indices.push(0);
                gather_valid.append(false);
            }
        } else if span.is_empty() {
            if spec.null_handling.expands_empty() && keep_synth_nulls {
                k = 1;
                has_any_synth_null = true;
                gather_indices.push(0);
                gather_valid.append(false);
            }
        } else {
            let hi = span.end.min(elements.len());
            for e_idx in span.start..hi {
                let pass = elem_pass_mask.as_ref().is_none_or(|em| em.value(e_idx));
                if pass {
                    k += 1;
                    gather_indices.push(e_idx as u64);
                    gather_valid.append(true);
                }
            }
        }
        if k > 0 {
            parent_keep.append(true);
            cum_rows += k;
            ends_u64.push(cum_rows);
        } else {
            parent_keep.append(false);
        }
    }

    if cum_rows == 0 {
        return Ok(DecodedOutput::Empty);
    }
    let total_len = usize::try_from(cum_rows)
        .map_err(|_| vortex_err!("unnested row count {cum_rows} exceeds usize"))?;
    let ends_arr = build_ends_array(&ends_u64, cum_rows);
    let parent_keep_mask = Mask::from_buffer(parent_keep.freeze());
    let surviving_parent_rows = narrow_active_rows(
        parent_rows,
        &parent_keep_mask,
        parent_keep_mask.true_count(),
    );

    let elem_col_opt = if cu.masks.elem_project_masks.is_empty() {
        None
    } else {
        let mut assembled = if elements.is_empty() {
            ConstantArray::new(Scalar::null(elements.dtype().as_nullable()), total_len).into_array()
        } else {
            let validity = if has_any_synth_null {
                Validity::from(gather_valid.freeze())
            } else {
                Validity::NonNullable
            };
            let idx_arr = PrimitiveArray::new(gather_indices.freeze(), validity).into_array();
            materialize_gather_take(&elements, idx_arr, exec_ctx)?
        };
        if spec.null_handling.preserves_nulls() && !assembled.dtype().is_nullable() {
            assembled = execute_projected_array(
                assembled.cast(assembled.dtype().as_nullable())?,
                exec_ctx,
            )?;
        }
        Some(assembled)
    };

    let parent_struct_opt = if cu.masks.parent_masks.is_empty() {
        None
    } else {
        let filtered_parent = if parent_keep_mask.all_true() {
            decoded
        } else {
            materialize_filter_preserving_encodings(decoded.filter(parent_keep_mask)?, exec_ctx)?
        };
        Some(strip_list_leaf_from_parent_struct(
            filtered_parent,
            spec.list_path.parts(),
            exec_ctx,
        )?)
    };

    let virtual_row = assemble_virtual_row_struct(
        parent_struct_opt,
        elem_col_opt,
        spec.list_path.parts(),
        &ends_arr,
        total_len,
        exec_ctx,
    )?;

    finish_unnest_virtual_row(
        virtual_row,
        &ends_arr,
        &surviving_parent_rows,
        parent_base,
        &spec,
        runtime,
        exec_ctx,
    )
}

fn extract_list_array_and_ancestor_validity(
    root: &ArrayRef,
    parts: &[Field],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<(ArrayRef, Option<BitBuffer>)> {
    let mut cur = root.clone();
    let mut valid_bits: Option<BitBuffer> = None;
    let m = root.len();

    for part in parts {
        let Field::Name(fname) = part else {
            vortex_bail!("UnnestSpec list_path must consist of Field::Name steps");
        };
        let st = cur.execute::<StructArray>(exec_ctx)?;
        let st_mask = st.validity()?.execute_mask(m, exec_ctx)?;
        if !st_mask.all_true() {
            let b = st_mask.to_bit_buffer();
            valid_bits = Some(match valid_bits {
                Some(prev) => &prev & &b,
                None => b,
            });
        }
        cur = st.unmasked_field_by_name(fname)?.clone();
    }
    Ok((cur, valid_bits))
}

fn strip_list_leaf_from_parent_struct(
    arr: ArrayRef,
    parts: &[Field],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let Some((Field::Name(target_name), rest)) = parts.split_first() else {
        return Ok(arr);
    };
    let st = arr.execute::<StructArray>(exec_ctx)?;
    let len = st.len();
    let validity = st.struct_validity();
    let mut names = Vec::new();
    let mut cols = Vec::new();
    for (fname, f_arr) in st.names().iter().zip(st.iter_unmasked_fields()) {
        if fname == target_name {
            if !rest.is_empty() {
                let sub = strip_list_leaf_from_parent_struct(f_arr.clone(), rest, exec_ctx)?;
                names.push(fname.clone());
                cols.push(sub);
            }
        } else {
            names.push(fname.clone());
            cols.push(f_arr.clone());
        }
    }
    Ok(StructArray::try_new(FieldNames::from(names), cols, len, validity)?.into_array())
}

// Unused ColMask helper suppression guard: keep module self-contained.
const _: Option<fn() -> ColMask> = None;
