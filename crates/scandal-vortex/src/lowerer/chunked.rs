//! `VortexLayoutLowerer` for Vortex `ChunkedLayout` (`vortex.chunked`).

use std::ops::Range;
use std::sync::Arc;

use vortex_error::VortexResult;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::{LayoutId, LayoutRef};

use scandal::kernel::ZoneGallop;
use scandal::plan::Plan;

use crate::registry::{VortexLayoutLowerer, VortexLowerCx};

/// `VortexLayoutLowerer` for Vortex `ChunkedLayout` (`vortex.chunked`).
///
/// Uses serialized child row counts to skip non-overlapping chunks in $O(C)$ without
/// materializing untouched chunk layouts from the flatbuffer!
#[derive(Debug, Default)]
pub struct ChunkedLowerer;

fn lower_chunk_child(
    child_layout: &LayoutRef,
    chunk_start: u64,
    chunk_end: u64,
    window: &Range<u64>,
    full_rows: u64,
    cx: &VortexLowerCx,
) -> VortexResult<Arc<Plan>> {
    let lo = window.start.max(chunk_start);
    let hi = window.end.min(chunk_end);
    let sub_win = if lo == chunk_start && hi == chunk_end {
        None
    } else {
        Some((lo - chunk_start)..(hi - chunk_start))
    };
    let mut sub_cx = cx.window(sub_win.clone());
    if chunk_start > 0 || chunk_end < full_rows {
        sub_cx = sub_cx.with_object_identity(None);
    }
    if sub_win.is_some()
        && !cx.is_exhaustive_morsel_split()
        && let Some(demand) = cx.demand()
        && !demand.has_opaque_filters()
    {
        sub_cx = sub_cx.with_demand(Some(Arc::new(demand.clone().under_parent_filter())));
    }
    sub_cx.lower(child_layout)
}

impl VortexLayoutLowerer for ChunkedLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::chunked()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
        let full_rows = layout.row_count();
        let window = cx
            .row_window()
            .map(|w| w.start.min(full_rows)..w.end.min(full_rows))
            .unwrap_or(0..full_rows);

        let mut children = Vec::new();
        if let Some(chunked) = layout.as_opt::<Chunked>() {
            let nchildren = chunked.nchildren();
            if window.start < window.end && nchildren > 0 {
                // Chunked already stores cumulative offsets. Its slot
                // descriptors expose them without materializing children.
                let start = |idx| {
                    chunked
                        .slot_type(idx)
                        .and_then(|t| t.row_offset())
                        .unwrap_or(0)
                };
                let first = ZoneGallop::partition_point_from(0, nchildren, |idx| {
                    start(idx) <= window.start
                });
                for idx in first.saturating_sub(1)..nchildren {
                    let chunk_start = start(idx);
                    if chunk_start >= window.end {
                        break;
                    }
                    let chunk_end = chunk_start + chunked.child_row_count(idx);
                    let lo = window.start.max(chunk_start);
                    let hi = window.end.min(chunk_end);
                    if lo < hi
                        && let Some(child_layout) =
                            cx.shared_state().get_or_try_slot(layout, idx)?
                    {
                        children.push(lower_chunk_child(
                            &child_layout,
                            chunk_start,
                            chunk_end,
                            &window,
                            full_rows,
                            cx,
                        )?);
                    }
                }
            }
        } else {
            let layout_children = layout.children()?;
            children.reserve(layout_children.len());
            let mut chunk_start = 0u64;
            for child in &layout_children {
                let chunk_end = chunk_start.saturating_add(child.row_count());
                let lo = window.start.max(chunk_start);
                let hi = window.end.min(chunk_end);
                if lo < hi {
                    children.push(lower_chunk_child(
                        child,
                        chunk_start,
                        chunk_end,
                        &window,
                        full_rows,
                        cx,
                    )?);
                }
                chunk_start = chunk_end;
            }
        }

        if children.len() == 1
            && let Some(only) = children.pop()
        {
            return Ok(only);
        }
        Plan::try_from_partitions(layout.dtype().clone(), children)
    }
}
