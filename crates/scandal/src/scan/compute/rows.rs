use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::{DType, FieldPath};
use vortex_buffer::BitBufferMut;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::plan::{ColMask, Field, FieldId, FieldMask, FieldMaskOps, Plan, RowSet, ShareId};

#[inline]
pub(crate) fn plan_dtype(plan: &Plan) -> Option<&DType> {
    match plan {
        Plan::Leaf(leaf) => Some(leaf.dtype()),
        Plan::Struct { fields, .. } => Some(fields.dtype()),
        Plan::Concat(children) => Some(children.dtype()),
        Plan::Dict { dtype, .. } | Plan::List { dtype, .. } | Plan::Empty { dtype } => Some(dtype),
        Plan::Sequence(seq) => Some(seq.dtype()),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => plan_dtype(data),
        Plan::Nested(nested) => Some(nested.dtype()),
        Plan::Lazy(lazy) => Some(lazy.dtype()),
    }
}

#[inline]
pub(crate) fn masks_for_plan(plan: &Plan, cols: &ColMask) -> Vec<FieldMask> {
    match plan_dtype(plan) {
        Some(dt) => cols.to_field_masks(dt),
        None => vec![FieldMask::All],
    }
}

/// Steps `masks` into a `Plan::List`'s element plane (`Field::ElementType`), falling back to
/// `[FieldMask::All]` when `masks` selects the whole list rather than specific element subfields.
#[inline]
pub(crate) fn step_list_element_masks(masks: &[FieldMask]) -> Vec<FieldMask> {
    let sub = FieldMaskOps::step(masks, &Field::ElementType);
    if sub.is_empty() {
        vec![FieldMask::All]
    } else {
        sub
    }
}

#[inline]
pub(crate) fn peel_dict_plan(plan: &Plan) -> Option<(&Arc<Plan>, &Arc<Plan>, ShareId)> {
    match plan {
        Plan::Dict {
            codes,
            values,
            share_id,
            ..
        } => Some((codes, values, *share_id)),
        Plan::Indexed { data, .. } => peel_dict_plan(data),
        _ => None,
    }
}

pub(crate) fn dtype_contains_list(dtype: &DType) -> bool {
    match dtype {
        DType::List(..) | DType::FixedSizeList(..) => true,
        DType::Struct(sf, _) => sf.fields().any(|f| dtype_contains_list(&f)),
        DType::Extension(ext) => dtype_contains_list(ext.storage_dtype()),
        _ => false,
    }
}

#[inline]
pub(crate) fn slice_and_shift_rows(
    rows: &RowSet,
    bounds: &Range<u64>,
    offset: u64,
    end: u64,
) -> RowSet {
    let can_shift_directly = bounds.start >= offset
        && bounds.end <= end
        && !matches!(rows, RowSet::Bitmap { base, .. } if *base < offset);
    if can_shift_directly {
        return rows.shifted_back(offset);
    }
    let local_rows = rows.intersect(&RowSet::from_range(offset..end));
    if local_rows.is_empty() {
        RowSet::Empty
    } else {
        local_rows.shifted_back(offset)
    }
}

pub(crate) fn narrow_active_rows(active_rows: &RowSet, mask: &Mask, surv: usize) -> RowSet {
    if surv == 0 {
        return RowSet::Empty;
    }
    if surv == mask.len() {
        return active_rows.clone();
    }
    match active_rows {
        RowSet::Range(range)
            if range.end.saturating_sub(range.start)
                == u64::try_from(mask.len()).unwrap_or(u64::MAX) =>
        {
            return RowSet::from_mask(range.start, mask.clone());
        }
        RowSet::Bitmap { base, mask: prev } if prev.true_count() == mask.len() => {
            return RowSet::from_mask(*base, intersect_by_rank_fast(prev, mask));
        }
        _ => {}
    }
    let runs = active_rows.to_runs_vec();
    let mut narrowed = Vec::with_capacity(surv);
    let mut run_idx = 0usize;
    let mut prefix = 0usize;
    for pos in mask.to_bit_buffer().set_indices() {
        while run_idx < runs.len() {
            let r_len = usize::try_from(runs[run_idx].end - runs[run_idx].start).unwrap_or(0);
            if pos < prefix + r_len {
                narrowed.push(runs[run_idx].start + u64::try_from(pos - prefix).unwrap_or(0));
                break;
            }
            prefix += r_len;
            run_idx += 1;
        }
    }
    RowSet::from_indices(narrowed)
}

/// Fast word-level `prev.intersect_by_rank(mask)` that skips zero words in `O(1)`
/// and only visits set bits of `prev`.
///
/// Precondition: `prev.true_count() == mask.len()`.
pub(crate) fn intersect_by_rank_fast(prev: &Mask, mask: &Mask) -> Mask {
    let prev_len = prev.len();
    if mask.all_false() || prev.all_false() {
        return Mask::new_false(prev_len);
    }
    if mask.all_true() {
        return prev.clone();
    }
    if prev.all_true() {
        return mask.clone();
    }
    let prev_bits = prev.to_bit_buffer();
    let mask_bits = mask.to_bit_buffer();
    let num_words = prev_len.div_ceil(64);
    let mut out_words = vortex_buffer::BufferMut::<u64>::with_capacity(num_words);
    let prev_offset = prev_bits.offset();
    let prev_bytes = prev_bits.inner().as_slice();
    let mut rank = 0usize;

    for word_idx in 0..num_words {
        let base = word_idx * 64;
        let pw = if prev_offset == 0 && base + 64 <= prev_len {
            let byte_off = word_idx * 8;
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&prev_bytes[byte_off..byte_off + 8]);
            u64::from_le_bytes(buf)
        } else {
            let end = (base + 64).min(prev_len);
            let mut w = 0u64;
            for i in base..end {
                if prev_bits.value(i) {
                    w |= 1u64 << (i - base);
                }
            }
            w
        };

        if pw == 0 {
            out_words.push(0);
            continue;
        }

        let mut out_w = 0u64;
        let mut rem = pw;
        while rem != 0 {
            let bit = rem.trailing_zeros() as usize;
            if mask_bits.value(rank) {
                out_w |= 1u64 << bit;
            }
            rank += 1;
            rem &= rem - 1;
        }
        out_words.push(out_w);
    }

    Mask::from_buffer(vortex_buffer::BitBuffer::new(
        out_words.freeze().into_byte_buffer(),
        prev_len,
    ))
}

pub(crate) fn subset_positional_mask(superset: &RowSet, subset: &RowSet) -> Mask {
    let total = usize::try_from(superset.len()).unwrap_or(0);
    if subset.is_empty() || total == 0 {
        return Mask::new_false(total);
    }
    if subset.len() == superset.len() {
        return Mask::new_true(total);
    }
    if let RowSet::Range(range) = superset
        && let Some(mask) = subset.slice_to_mask(range.clone())
    {
        return mask;
    }
    let sub_runs = subset.to_runs_vec();
    let mut sub_idx = 0usize;
    let mut bits = BitBufferMut::with_capacity(total);
    for run in superset.to_runs_vec() {
        for ord in run {
            while sub_idx < sub_runs.len() && sub_runs[sub_idx].end <= ord {
                sub_idx += 1;
            }
            let hit = sub_idx < sub_runs.len() && sub_runs[sub_idx].start <= ord;
            bits.append(hit);
        }
    }
    Mask::from_buffer(bits.freeze())
}

#[derive(Clone, Debug)]
pub(crate) struct ResolvedFieldPathPlan {
    pub(crate) leaf_plan: Arc<Plan>,
    pub(crate) top_field_id: FieldId,
    pub(crate) any_ancestor_nullable: bool,
    pub(crate) ancestor_validities: Vec<Arc<Plan>>,
}

/// Walks `path` down nested `Plan::Struct`s from `root_plan`, tracking whether any enclosing
/// `Plan::Struct` is nullable and collecting any explicit enclosing `Plan::Struct` validity plans.
pub(crate) fn resolve_path_in_plan(
    root_plan: &Arc<Plan>,
    path: &FieldPath,
) -> VortexResult<Option<ResolvedFieldPathPlan>> {
    if path.parts().is_empty() {
        if matches!(root_plan.as_ref(), Plan::Struct { .. }) {
            return Ok(None);
        }
        return Ok(Some(ResolvedFieldPathPlan {
            leaf_plan: Arc::clone(root_plan),
            top_field_id: FieldId(0),
            any_ancestor_nullable: false,
            ancestor_validities: Vec::new(),
        }));
    }
    resolve_struct_path(root_plan, path)
}

/// Walks a non-empty element path for unnest, retaining only the ancestor nullability.
pub(crate) fn resolve_path_in_struct_ref(
    root_plan: &Plan,
    path: &FieldPath,
) -> VortexResult<Option<(Arc<Plan>, bool)>> {
    Ok(resolve_struct_path(root_plan, path)?
        .map(|resolved| (resolved.leaf_plan, resolved.any_ancestor_nullable)))
}

fn resolve_struct_path(
    root: &Plan,
    path: &FieldPath,
) -> VortexResult<Option<ResolvedFieldPathPlan>> {
    let mut current: Option<Arc<Plan>> = None;
    let mut any_ancestor_nullable = false;
    let mut ancestor_validities = Vec::new();
    let mut top_field_id = None;
    for part in path.parts() {
        let Field::Name(name) = part else {
            return Ok(None);
        };
        // Peel only intermediate indexes. The final field's evidence belongs to the caller.
        let mut parent = current.as_deref().unwrap_or(root);
        if current.is_some() {
            while let Plan::Indexed { data, .. } = parent {
                parent = data;
            }
        }
        let Plan::Struct { fields, row_count } = parent else {
            return Ok(None);
        };
        let Some(schema) = fields.dtype().as_struct_fields_opt() else {
            return Ok(None);
        };
        let Some(index) = schema.find(name) else {
            return Ok(None);
        };
        let masks = FieldMaskOps::from_field_indices(fields.dtype(), &[index]);
        // A format may return siblings too. Never bind a proof to an unrelated or
        // ambiguous field, even when the siblings have identical types and lengths.
        let mut matches = fields
            .fields(&masks)?
            .into_iter()
            .filter(|(i, _)| *i == index);
        let Some((_, child)) = matches.next() else {
            return Ok(None);
        };
        let Some(dtype) = schema.field_by_index(index) else {
            return Ok(None);
        };
        if matches.next().is_some()
            || (child.has_exact_row_count() && child.row_count() != *row_count)
            || (!dtype.is_nullable() && child.dtype().is_nullable())
            || !dtype.eq_ignore_nullability(child.dtype())
        {
            return Ok(None);
        }
        any_ancestor_nullable |= fields.dtype().is_nullable();
        if let Some(validity) = fields.validity()? {
            if validity.has_exact_row_count() && validity.row_count() != *row_count {
                return Ok(None);
            }
            any_ancestor_nullable = true;
            ancestor_validities.push(validity);
        }
        top_field_id.get_or_insert(FieldId(index));
        current = Some(child);
    }
    let (Some(leaf_plan), Some(top_field_id)) = (current, top_field_id) else {
        return Ok(None);
    };
    Ok(Some(ResolvedFieldPathPlan {
        leaf_plan,
        top_field_id,
        any_ancestor_nullable,
        ancestor_validities,
    }))
}

#[must_use]
pub(crate) fn col_mask_contains_path(
    col_mask: &ColMask,
    path: &FieldPath,
    root_dtype: Option<&DType>,
) -> bool {
    if col_mask.is_empty() {
        return false;
    }
    if col_mask.is_all() {
        return true;
    }
    if let Some(fms) = col_mask.field_masks() {
        if path.parts().is_empty() {
            return !fms.is_empty();
        }
        let mut cur: Vec<FieldMask> = fms.to_vec();
        for part in path.parts() {
            cur = FieldMaskOps::step(&cur, part);
            if cur.is_empty() {
                return false;
            }
        }
        return true;
    }
    let top_id = match (path.parts().first(), root_dtype) {
        (None, _) => FieldId(0),
        (Some(Field::Name(name)), Some(DType::Struct(sf, _))) => {
            let Some(idx) = sf.find(name) else {
                return false;
            };
            FieldId(idx)
        }
        _ => return true,
    };
    col_mask.contains(top_id)
}

#[cfg(test)]
mod tests;
