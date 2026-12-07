//! `ListLowerer` / `ListViewLowerer` lowering Vortex `List` layouts directly into concrete
//! [`Plan::List`].

use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};
use vortex_layout::{LayoutId, LayoutRef};
use scandal::plan::Plan;

use super::registry::{VortexLayoutLowerer, VortexLowerCx};

/// `VortexLayoutLowerer` for Vortex `ListLayout` (`vortex.list`).
#[derive(Debug, Default)]
pub struct ListLowerer;

impl VortexLayoutLowerer for ListLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::list()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        lower_list_layout(layout, cx, false)
    }
}

/// Alias `VortexLayoutLowerer` for `"vortex.listview"` custom/legacy layouts.
#[derive(Debug, Default)]
pub struct ListViewLowerer;

impl VortexLayoutLowerer for ListViewLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::listview()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        lower_list_layout(layout, cx, true)
    }
}

fn lower_list_layout(
    layout: &LayoutRef,
    cx: &VortexLowerCx<'_>,
    is_list_view: bool,
) -> VortexResult<Arc<Plan>> {
    let full_rows = layout.row_count();
    let window = cx
        .row_window()
        .map(|w| w.start.min(full_rows)..w.end.min(full_rows))
        .unwrap_or(0..full_rows);
    let row_count = window.end.saturating_sub(window.start);

    let Some(elements_layout) = cx.shared_state().get_or_try_slot(layout, 0)? else {
        vortex_bail!("ListLayout missing elements child slot 0");
    };
    let Some(offsets_layout) = cx.shared_state().get_or_try_slot(layout, 1)? else {
        vortex_bail!("ListLayout missing offsets child slot 1");
    };
    let validity_layout = cx.shared_state().get_or_try_slot(layout, 2)?;

    let offsets_window = if row_count == 0 {
        0..0
    } else {
        window.start..(window.end + 1)
    };
    let child_cx = cx
        .with_row_window(None)
        .with_partitioned_struct()
        .with_skip_zone_evidence(true)
        .with_uses_zone_aggregates(false)
        .with_scan_query(None);
    let offsets = child_cx
        .with_row_window(Some(offsets_window))
        .lower(&offsets_layout)?;
    // Elements live in element-row space `0..elements_layout.row_count()`, NOT parent row space!
    // Element-level aggregate pushdown (`ListSum -> Sum`) is sound ONLY on non-nullable `vortex.list`
    // covering all outer list rows (`0..full_rows`, either unsplit or via an exhaustive disjoint
    // morsel split where every element in `0..elements_layout.row_count()` is visited once across
    // morsels). Partial external `row_range`s, `SelectionDeletes`, `ListView`, or nullable lists
    // suppress element-level aggregate pushdown.
    let covers_all_list_rows =
        (window.start == 0 && window.end == full_rows) || cx.is_exhaustive_morsel_split();
    let allow_elem_agg_pushdown =
        !is_list_view && !layout.dtype().is_nullable() && covers_all_list_rows;
    let elem_scan_query = cx.scan_query().map(|req| {
        Arc::new(
            req.narrow_list_elements_for_layout(elements_layout.dtype(), allow_elem_agg_pushdown),
        )
    });
    let elem_uses_zone_aggs = cx.uses_zone_aggregates() && allow_elem_agg_pushdown;
    let retain_elements = elements_layout.encoding_id() == crate::layout_ids::flat();
    let elements = cx.shared_state().get_or_try_insert_list_elements_with_query(
        &elements_layout,
        cx.object_id(),
        elem_scan_query.as_ref(),
        || {
            let mut elem_cx = child_cx
                .with_row_window(None)
                .with_exhaustive_morsel_split(false)
                .with_skip_zone_evidence(cx.skip_zone_evidence_override())
                .with_uses_zone_aggregates(elem_uses_zone_aggs)
                .with_in_list_elements()
                .with_scan_query(elem_scan_query.clone());
            if retain_elements {
                elem_cx = elem_cx.with_retained_segments();
            }
            elem_cx.lower(&elements_layout)
        },
    )?;
    let validity = match validity_layout {
        Some(v_layout) => Some(child_cx.with_row_window(Some(window)).lower(&v_layout)?),
        None => None,
    };

    Ok(Arc::new(Plan::List {
        row_count,
        dtype: layout.dtype().clone(),
        offsets,
        elements,
        validity,
    }))
}
