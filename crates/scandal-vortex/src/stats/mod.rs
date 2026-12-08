//! `EvidenceSource`, file-level 0-I/O aggregate pushdown, and per-zone `ZonedLayout` pruning for Vortex.

mod extract;
mod pruner;
mod source;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::{LayoutId, LayoutRef};

use scandal::plan::Plan;

use crate::registry::{VortexLayoutLowerer, VortexLowerCx};

pub use pruner::VortexZonePruner;
pub use source::{VortexFileZoneSource, VortexZoneSource};

/// `VortexLayoutLowerer` for Vortex `ZonedLayout` (`vortex.zoned`).
#[derive(Debug, Default)]
pub struct ZonedLowerer;

impl VortexLayoutLowerer for ZonedLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::zoned()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = cx.shared_state().get_or_try_slot(layout, 0)? else {
            vortex_bail!("ZonedLayout missing data child slot 0");
        };
        let data = cx.lower(&data_layout)?;
        if cx.should_skip_zone_evidence() {
            return Ok(data);
        }

        let zone_len = layout
            .as_opt::<Zoned>()
            .and_then(|z| z.zone_maps().first())
            .map(|zm| u64::try_from(zm.zone_len()).unwrap_or(8192))
            .unwrap_or(8192)
            .max(1);
        let row_count = data.row_count();
        let stats_layout = cx.shared_state().get_or_try_slot(layout, 1)?;
        let aggregate_fns = cx.shared_state().get_or_init_zoned_agg_fns(layout);
        let zone_base_idx = match cx.row_window() {
            None => Some(0usize),
            Some(win)
                if win.start % zone_len == 0
                    && (win.end == layout.row_count() || win.end % zone_len == 0) =>
            {
                usize::try_from(win.start / zone_len).ok()
            }
            Some(_) => None,
        };

        let evidence = Arc::new(VortexZoneSource::new(
            zone_len,
            row_count,
            layout.row_count(),
            data_layout.dtype().clone(),
            aggregate_fns,
            zone_base_idx,
            stats_layout,
            Arc::clone(cx.segments()),
            Arc::clone(cx.segment_map()),
            cx.object_id(),
            Arc::clone(cx.shared_state()),
            cx.session().clone(),
        ));

        Ok(Arc::new(Plan::Indexed { data, evidence }))
    }
}

/// `VortexLayoutLowerer` for legacy Vortex stats layouts (`vortex.stats`).
#[derive(Debug, Default)]
pub struct LegacyStatsLowerer;

impl VortexLayoutLowerer for LegacyStatsLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::stats()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = layout.slot(0)? else {
            vortex_bail!("LegacyStatsLayout missing data child slot 0");
        };
        cx.lower(&data_layout)
    }
}
