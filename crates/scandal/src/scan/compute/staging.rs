//! Physical readiness depends on the operation. Reading list offsets
//! can overlap a filter, but reconstructing the list needs their result.

use crate::plan::{Field, FieldMask, FieldMaskOps, Plan};

use super::step_list_element_masks;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::scan) enum ReadGoal {
    Collect,
    Decode,
}

impl ReadGoal {
    pub(in crate::scan) fn needs_stage(self, plan: &Plan, masks: &[FieldMask]) -> bool {
        let visit = |plan: &Plan, masks: &[FieldMask]| self.needs_stage(plan, masks);
        if masks.is_empty() {
            return false;
        }
        match plan {
            Plan::Nested(_) => true,
            Plan::Leaf(_) => false,
            Plan::WithFileMetadata { data, .. }
            | Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Selected { data, .. }
            | Plan::Deleted { data, .. } => visit(data, masks),
            Plan::Dict { codes, values, .. } => {
                visit(codes, &[FieldMask::All]) || visit(values, masks)
            }
            Plan::List { .. } if self == Self::Decode => true,
            Plan::List {
                mapping,
                elements,
                validity,
                ..
            } => {
                let elem_masks = step_list_element_masks(masks);
                mapping.columns().any(|p| visit(p, &[FieldMask::All]))
                    || visit(elements, &elem_masks)
                    || validity
                        .as_deref()
                        .is_some_and(|v| visit(v, &[FieldMask::All]))
            }
            // A descriptor may synthesize a Nested node even for primitive
            // data. Never open a directory merely to authorize a shortcut.
            Plan::Concat(sequence) => sequence.may_require_nested_stage(),
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                let child_has_nested = fields.field_plans(masks).is_ok_and(|cols| {
                    cols.into_iter().any(|(idx, p)| {
                        let sub = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                            Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                            None => vec![FieldMask::All],
                        };
                        visit(&p, &sub)
                    })
                });
                child_has_nested
                    || fields
                        .validity()
                        .ok()
                        .flatten()
                        .is_some_and(|v| visit(&v, &[FieldMask::All]))
            }
            Plan::Lazy(_) => self == Self::Decode,
            Plan::Empty { .. } => false,
        }
    }
}
