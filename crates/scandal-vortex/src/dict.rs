//! `DictLowerer` lowering Vortex `DictLayout` (`vortex.dict`) into `scandal::Plan::Dict`.

use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};
use vortex_layout::layouts::dict::Dict;
use vortex_layout::{LayoutId, LayoutRef};

use scandal::PinnedArcKey;
use scandal::plan::Plan;

use crate::registry::{DictCacheKey, SegmentCacheTier, VortexLayoutLowerer, VortexLowerCx};

/// `VortexLayoutLowerer` for Vortex `DictLayout` (`vortex.dict`).
///
/// Wires `Plan::Dict` with a shared `ShareId` across morsels so `values` (`slot(0)`) are
/// lowered and cached once while `codes` (`slot(1)`) are sliced to the active morsel window.
#[derive(Debug, Default)]
pub struct DictLowerer;

impl VortexLayoutLowerer for DictLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::dict()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
        let Some(values_layout) = cx.shared_state().get_or_try_slot(layout, 0)? else {
            vortex_bail!("DictLayout missing values child slot 0");
        };
        let Some(codes_layout) = cx.shared_state().get_or_try_slot(layout, 1)? else {
            vortex_bail!("DictLayout missing codes child slot 1");
        };

        let dict_key = values_layout.segment_ids().first().map_or_else(
            || DictCacheKey::Layout(cx.object_id(), PinnedArcKey::new(Arc::clone(layout))),
            |seg_id| DictCacheKey::Segment(cx.object_id(), **seg_id),
        );
        let is_full_window = cx
            .row_window()
            .is_none_or(|w| w.start == 0 && w.end >= layout.row_count());
        let single_flat_codes =
            crate::splits::is_single_flat(&codes_layout, Some(cx.shared_state()))?;
        let shared_values = !is_full_window || !single_flat_codes;
        // Multi-chunk file-wide dictionaries (`!single_flat_codes`) pin in
        // `DecodedSegmentCache::pinned`; sub-windowed single-flat `DictLayout` chunks
        // (`!is_full_window && single_flat_codes`) use the FIFO-bounded `transient` tier
        // with `scope_retain = true` so sibling sub-windows never re-read or re-decode
        // `values` without pinning gigabytes across multi-file scans.
        let cache_tier = if !single_flat_codes {
            SegmentCacheTier::Pinned
        } else if !is_full_window {
            SegmentCacheTier::Transient
        } else {
            SegmentCacheTier::None
        };
        let (share_id, values) = cx.shared_state().get_or_try_insert_dict(dict_key, || {
            // `values` live in dictionary domain `0..D` (NOT parent row_window!).
            let values_cx = cx
                .with_row_window(None)
                .with_demand(None)
                .with_object_identity(None);
            let values_cx = match cache_tier {
                SegmentCacheTier::Pinned => values_cx.with_retained_segments(),
                SegmentCacheTier::Transient => values_cx.with_transient_segments(),
                SegmentCacheTier::None => values_cx,
            };
            let vals = values_cx.lower(&values_layout)?;
            Ok((cx.alloc_share_id(), vals))
        })?;

        let codes = cx
            .with_row_window(cx.row_window())
            .with_demand(None)
            .with_object_identity(None)
            .lower(&codes_layout)?;
        let all_values_referenced = is_full_window
            && layout
                .as_opt::<Dict>()
                .is_some_and(|d| d.has_all_values_referenced());
        let plan = if all_values_referenced {
            // SAFETY: the Vortex layout attests coverage, and these are the
            // complete codes and the original values in layout order.
            unsafe { Plan::dict_with_full_coverage(codes, values, share_id) }
        } else {
            Plan::dict(codes, values, share_id)
        };
        Ok(Arc::new(plan.with_shared_values(shared_values)))
    }
}
