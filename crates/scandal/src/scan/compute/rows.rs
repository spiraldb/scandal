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
        Plan::Concat { dtype, .. }
        | Plan::Dict { dtype, .. }
        | Plan::List { dtype, .. }
        | Plan::Empty { dtype } => Some(dtype),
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
        return shift_rows_left(rows, offset);
    }
    let local_rows = rows.intersect(&RowSet::from_range(offset..end));
    if local_rows.is_empty() {
        RowSet::Empty
    } else {
        shift_rows_left(&local_rows, offset)
    }
}

pub(crate) fn shift_rows_left(rows: &RowSet, offset: u64) -> RowSet {
    if offset == 0 {
        return rows.clone();
    }
    match rows {
        RowSet::Empty => RowSet::Empty,
        RowSet::Range(range) => RowSet::from_range((range.start - offset)..(range.end - offset)),
        RowSet::Bitmap { base, mask } => RowSet::Bitmap {
            base: base - offset,
            mask: mask.clone(),
        },
        RowSet::Runs(runs) => {
            let shifted: Arc<[Range<u64>]> = runs
                .iter()
                .map(|r| (r.start - offset)..(r.end - offset))
                .collect();
            RowSet::Runs(shifted)
        }
        RowSet::Indices(indices) => {
            let shifted: Arc<[u64]> = indices.iter().map(|&r| r - offset).collect();
            RowSet::Indices(shifted)
        }
        RowSet::Roaring(_) => {
            let ranges: Vec<_> = rows
                .to_runs_vec()
                .into_iter()
                .map(|r| (r.start - offset)..(r.end - offset))
                .collect();
            RowSet::from_ranges(ranges)
        }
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
            return RowSet::from_mask(*base, prev.intersect_by_rank(mask));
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
    let mut cur = Arc::clone(root_plan);
    let mut any_ancestor_nullable = false;
    let mut ancestor_validities = Vec::new();
    let mut top_field_id = None;
    for (hop, part) in path.parts().iter().enumerate() {
        let Field::Name(fname) = part else {
            return Ok(None);
        };
        if hop > 0 {
            while let Plan::Indexed { data, .. } = cur.as_ref() {
                cur = Arc::clone(data);
            }
        }
        let Plan::Struct { fields, .. } = cur.as_ref() else {
            return Ok(None);
        };
        if fields.dtype().is_nullable() {
            any_ancestor_nullable = true;
        }
        if let Some(val_plan) = fields.validity()? {
            any_ancestor_nullable = true;
            ancestor_validities.push(val_plan);
        }
        let Some(sf) = fields.dtype().as_struct_fields_opt() else {
            return Ok(None);
        };
        let Some(idx) = sf.find(fname) else {
            return Ok(None);
        };
        if hop == 0 {
            top_field_id = Some(FieldId(idx));
        }
        let step_masks = FieldMaskOps::from_field_indices(fields.dtype(), &[idx]);
        let Some((_, child)) = fields.fields(&step_masks)?.into_iter().next() else {
            return Ok(None);
        };
        cur = child;
    }
    let Some(top_field_id) = top_field_id else {
        return Ok(None);
    };
    Ok(Some(ResolvedFieldPathPlan {
        leaf_plan: cur,
        top_field_id,
        any_ancestor_nullable,
        ancestor_validities,
    }))
}

/// Walks non-empty `path` down nested `Plan::Struct`s from borrowed `&Plan` (for `unnest.rs`
/// element structs), returning `(leaf_plan, any_ancestor_nullable)`.
pub(crate) fn resolve_path_in_struct_ref(
    root_plan: &Plan,
    path: &FieldPath,
) -> VortexResult<Option<(Arc<Plan>, bool)>> {
    let Some((first, rest)) = path.parts().split_first() else {
        return Ok(None);
    };
    let Field::Name(first_name) = first else {
        return Ok(None);
    };
    let Plan::Struct { fields, .. } = root_plan else {
        return Ok(None);
    };
    let mut any_ancestor_nullable = fields.dtype().is_nullable() || fields.validity()?.is_some();
    let Some(sf) = fields.dtype().as_struct_fields_opt() else {
        return Ok(None);
    };
    let Some(first_idx) = sf.find(first_name) else {
        return Ok(None);
    };
    let first_masks = FieldMaskOps::from_field_indices(fields.dtype(), &[first_idx]);
    let Some((_, mut cur)) = fields.fields(&first_masks)?.into_iter().next() else {
        return Ok(None);
    };
    for part in rest {
        let Field::Name(fname) = part else {
            return Ok(None);
        };
        while let Plan::Indexed { data, .. } = cur.as_ref() {
            cur = Arc::clone(data);
        }
        let Plan::Struct { fields: sub_f, .. } = cur.as_ref() else {
            return Ok(None);
        };
        if sub_f.dtype().is_nullable() || sub_f.validity()?.is_some() {
            any_ancestor_nullable = true;
        }
        let Some(sub_sf) = sub_f.dtype().as_struct_fields_opt() else {
            return Ok(None);
        };
        let Some(idx) = sub_sf.find(fname) else {
            return Ok(None);
        };
        let step_masks = FieldMaskOps::from_field_indices(sub_f.dtype(), &[idx]);
        let Some((_, child)) = sub_f.fields(&step_masks)?.into_iter().next() else {
            return Ok(None);
        };
        cur = child;
    }
    Ok(Some((cur, any_ancestor_nullable)))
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
