//! `ListLowerer` and `ListViewLowerer` lowering Vortex `List` (`vortex.list`) and
//! `ListView` (`vortex.listview`) layouts into `scandal::Plan`.

use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_layout::{LayoutId, LayoutRef};

use scandal::plan::{ListMapping, Plan};

use super::registry::{VortexLayoutLowerer, VortexLowerCx};

/// `VortexLayoutLowerer` for Vortex `ListLayout` (`vortex.list`).
#[derive(Debug, Default)]
pub struct ListLowerer;

impl VortexLayoutLowerer for ListLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::list()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        lower_list(layout, cx, MappingKind::Offsets)
    }
}

/// `VortexLayoutLowerer` for `"vortex.listview"` layouts (`[elements, offsets, sizes, validity?]`).
#[derive(Debug, Default)]
pub struct ListViewLowerer;

impl VortexLayoutLowerer for ListViewLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::listview()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        lower_list(layout, cx, MappingKind::Views)
    }
}

enum MappingKind {
    Offsets,
    Views,
}

fn lower_list(
    layout: &LayoutRef,
    cx: &VortexLowerCx<'_>,
    kind: MappingKind,
) -> VortexResult<Arc<Plan>> {
    vortex_ensure!(
        matches!(layout.dtype(), DType::List(..)),
        "list layout requires DType::List, got {}",
        layout.dtype()
    );
    let full_rows = layout.row_count();
    let window = cx
        .row_window()
        .map(|w| w.start.min(full_rows)..w.end.min(full_rows))
        .unwrap_or(0..full_rows);
    let row_count = window.end.saturating_sub(window.start);

    // Only metadata follows the parent window. Offset boundaries need one
    // extra value, while views store an independent pair for each row.
    let child_cx = cx
        .with_row_window(None)
        .with_partitioned_struct()
        .with_skip_zone_evidence(true)
        .with_uses_zone_aggregates(false)
        .with_scan_query(None)
        .with_object_identity(None);
    let required = |slot, name: &str| {
        cx.shared_state()
            .get_or_try_slot(layout, slot)?
            .ok_or_else(|| vortex_err!("list layout missing {name} child slot {slot}"))
    };
    let elements_layout = required(0, "elements")?;
    let offsets_layout = required(1, "offsets")?;
    let parent_cx = child_cx.with_row_window(Some(window.clone()));
    let (mapping, validity_slot) = match kind {
        MappingKind::Offsets => {
            let boundaries = if window.is_empty() {
                0..0
            } else {
                let end = window
                    .end
                    .checked_add(1)
                    .ok_or_else(|| vortex_err!("list offset count overflow"))?;
                window.start..end
            };
            let offsets = child_cx
                .with_row_window(Some(boundaries))
                .lower(&offsets_layout)?;
            (ListMapping::Offsets(offsets), 2)
        }
        MappingKind::Views => (
            ListMapping::Views {
                offsets: parent_cx.lower(&offsets_layout)?,
                sizes: parent_cx.lower(&required(2, "sizes")?)?,
            },
            3,
        ),
    };
    let validity = if mapping.sizes().is_none() || layout.dtype().is_nullable() {
        cx.shared_state()
            .get_or_try_slot(layout, validity_slot)?
            .map(|child| parent_cx.lower(&child))
            .transpose()?
    } else {
        None
    };

    // Only an exhaustive, non-nullable offset list visits every element
    // exactly once. Views may overlap, skip or reorder elements.
    let exhaustive = window == (0..full_rows) || cx.is_exhaustive_morsel_split();
    let allow_aggregate = mapping.sizes().is_none() && !layout.dtype().is_nullable() && exhaustive;
    let query = cx.scan_query().map(|req| {
        Arc::new(req.narrow_list_elements_for_layout(elements_layout.dtype(), allow_aggregate))
    });
    let elements = cx
        .shared_state()
        .get_or_try_insert_list_elements_with_query(
            &elements_layout,
            cx.object_id(),
            query.as_ref(),
            || {
                child_cx
                    .with_exhaustive_morsel_split(false)
                    .with_skip_zone_evidence(cx.skip_zone_evidence_override())
                    .with_uses_zone_aggregates(cx.uses_zone_aggregates() && allow_aggregate)
                    .with_in_list_elements()
                    .with_scan_query(query.clone())
                    .lower(&elements_layout)
            },
        )?;
    Ok(Arc::new(Plan::List {
        row_count,
        dtype: layout.dtype().clone(),
        mapping,
        elements,
        validity,
    }))
}

#[cfg(test)]
mod sparse_tests;
#[cfg(test)]
mod tests;
