//! Optional list fusion may look through several layers of physical layout.
//! Keep that work local to one candidate. A failed preview leaves the normal
//! mapping-first read path responsible for resolving the actual selection.

#[cfg(test)]
mod tests;

use crate::io::IoRequest;
use crate::plan::{Field, FieldMask, FieldMaskOps, Plan, RowSet};

use super::step_list_element_masks;

// Limit descriptor work independently of bytes. A virtual sequence of
// constants may cost nothing to read and still be expensive to enumerate.
const MAX_NODES: usize = 64;
const MAX_REQUESTS: usize = 64;

/// Return a complete set of speculative reads and whether every column
/// fits in a single segment. Never offer a partially priced subtree.
pub(super) fn preview_elements(
    plan: &Plan,
    rows: &RowSet,
    masks: &[FieldMask],
) -> Option<(bool, Vec<IoRequest>)> {
    let mut preview = Preview {
        remaining: MAX_NODES,
        single_segment: true,
        reads: Vec::new(),
    };
    preview.visit(plan, rows, masks)?;
    Some((preview.single_segment, preview.reads))
}

struct Preview {
    remaining: usize,
    single_segment: bool,
    reads: Vec<IoRequest>,
}

impl Preview {
    fn visit(&mut self, plan: &Plan, rows: &RowSet, masks: &[FieldMask]) -> Option<()> {
        self.remaining = self.remaining.checked_sub(1)?;
        if masks.is_empty() || rows.is_empty() {
            return Some(());
        }
        match plan {
            Plan::Empty { .. } => {}
            Plan::Leaf(leaf) => {
                let start = self.reads.len();
                leaf.collect_fetches(rows, &mut self.reads);
                if self.reads.len() > MAX_REQUESTS {
                    return None;
                }
                self.single_segment &= self.reads.len() <= start + 1;
            }
            Plan::WithFileMetadata { data, .. }
            | Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Selected { data, .. }
            | Plan::Deleted { data, .. } => {
                self.visit(data, rows, masks)?;
            }
            Plan::Dict { codes, values, .. } => {
                self.visit(codes, rows, &[FieldMask::All])?;
                self.visit(values, &values.dictionary_value_rows().ok()?, masks)?;
            }
            Plan::Struct { fields, .. } => {
                // fields() lowers the projection in one call. Decline a
                // wide projection before asking a format to construct it.
                let schema = fields.dtype().as_struct_fields_opt()?;
                if masks.len() > self.remaining
                    || (masks.iter().any(FieldMask::matches_all)
                        && schema.nfields() > self.remaining)
                {
                    return None;
                }
                for (index, child) in fields.field_plans(masks).ok()? {
                    let name = schema.field_name(index)?;
                    let projected = FieldMaskOps::step(masks, &Field::Name(name.clone()));
                    self.visit(&child, rows, &projected)?;
                }
                if fields.dtype().is_nullable()
                    && let Some(validity) = fields.validity().ok()?
                {
                    self.visit(&validity, rows, &[FieldMask::All])?;
                }
            }
            Plan::Concat(seq) => {
                // Reject oversized whole-domain previews without even
                // opening the first partition. Sparse selections can seek.
                if seq.partition_count() > self.remaining
                    && rows.len() == seq.domain().exact_rows()?
                {
                    return None;
                }
                self.single_segment &= seq.partition_count() <= 1;
                for part in seq.selected(rows) {
                    if self.remaining == 0 {
                        return None;
                    }
                    let part = part.ok()?;
                    let child = part.partition_plan(None).ok()?;
                    self.visit(&child, part.local_rows(), masks)?;
                }
            }
            Plan::List {
                row_count,
                mapping,
                elements,
                validity,
                ..
            } => {
                let selection = mapping.select(rows, *row_count).ok()?;
                if selection.parents.is_empty() {
                    return Some(());
                }
                self.visit(mapping.offsets(), &selection.offsets, &[FieldMask::All])?;
                if let Some(sizes) = mapping.sizes() {
                    self.visit(sizes, &selection.parents, &[FieldMask::All])?;
                }
                if let Some(validity) = validity {
                    self.visit(validity, &selection.parents, &[FieldMask::All])?;
                }
                let all = RowSet::from_range(0..elements.row_domain().exact_rows()?);
                self.visit(elements, &all, &step_list_element_masks(masks))?;
            }
            Plan::Nested(_) | Plan::Lazy(_) => return None,
        }
        Some(())
    }
}
