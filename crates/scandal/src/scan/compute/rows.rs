use std::sync::Arc;

use crate::kernel::row_set::RowSetRepr;
use vortex_array::dtype::{DType, FieldPath};
use vortex_buffer::BitBufferMut;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::plan::{
    ColumnSelection, Field, FieldMask, FieldMaskOps, FieldOrdinal, Plan, RowSet, ShareId,
};

#[inline]
pub(crate) fn masks_for_plan(plan: &Plan, cols: &ColumnSelection) -> Vec<FieldMask> {
    cols.to_field_masks(plan.dtype())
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
        Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => peel_dict_plan(data),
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

pub(crate) fn subset_positional_mask(superset: &RowSet, subset: &RowSet) -> Mask {
    let total = usize::try_from(superset.len()).unwrap_or(0);
    if subset.is_empty() || total == 0 {
        return Mask::new_false(total);
    }
    if subset.len() == superset.len() {
        return Mask::new_true(total);
    }
    if let RowSetRepr::Range(range) = superset.repr()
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
    pub(crate) top_field_ordinal: FieldOrdinal,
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
            top_field_ordinal: FieldOrdinal(0),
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
    let mut top_field_ordinal = None;
    for part in path.parts() {
        let Field::Name(name) = part else {
            return Ok(None);
        };
        // Peel only intermediate indexes. The final field's evidence belongs to the caller.
        let mut parent = current.as_deref().unwrap_or(root);
        if current.is_some() {
            while let Plan::Zoned { data, .. } | Plan::Indexed { data, .. } = parent {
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
            .field_plans(&masks)?
            .into_iter()
            .filter(|(i, _)| *i == index);
        let Some((_, child)) = matches.next() else {
            return Ok(None);
        };
        let Some(dtype) = schema.field_by_index(index) else {
            return Ok(None);
        };
        if matches.next().is_some()
            || child
                .row_domain()
                .exact_rows()
                .is_some_and(|rows| rows != *row_count)
            || (!dtype.is_nullable() && child.dtype().is_nullable())
            || !dtype.eq_ignore_nullability(child.dtype())
        {
            return Ok(None);
        }
        any_ancestor_nullable |= fields.dtype().is_nullable();
        if let Some(validity) = fields.validity()? {
            if validity
                .row_domain()
                .exact_rows()
                .is_some_and(|rows| rows != *row_count)
            {
                return Ok(None);
            }
            any_ancestor_nullable = true;
            ancestor_validities.push(validity);
        }
        top_field_ordinal.get_or_insert(FieldOrdinal(index));
        current = Some(child);
    }
    let (Some(leaf_plan), Some(top_field_ordinal)) = (current, top_field_ordinal) else {
        return Ok(None);
    };
    Ok(Some(ResolvedFieldPathPlan {
        leaf_plan,
        top_field_ordinal,
        any_ancestor_nullable,
        ancestor_validities,
    }))
}

#[must_use]
pub(crate) fn selection_contains_path(
    column_selection: &ColumnSelection,
    path: &FieldPath,
    root_dtype: &DType,
) -> bool {
    if column_selection.is_empty() {
        return false;
    }
    if column_selection.is_all() {
        return true;
    }
    if let Some(fms) = column_selection.field_masks() {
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
        (None, _) => FieldOrdinal(0),
        (Some(Field::Name(name)), DType::Struct(sf, _)) => {
            let Some(idx) = sf.find(name) else {
                return false;
            };
            FieldOrdinal(idx)
        }
        _ => return true,
    };
    column_selection.may_contain(top_id)
}

#[cfg(test)]
mod tests;
