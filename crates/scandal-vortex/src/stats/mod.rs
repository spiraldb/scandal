//! `ZoneSource`, file-level 0-I/O aggregate pushdown, and per-zone `ZonedLayout` pruning for Vortex.

pub(crate) mod extract;
mod parts;
mod pruner;
mod read;
mod source;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use vortex_array::VortexSessionExecute;
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::serde::SerializedArray;
use vortex_error::{VortexResult, vortex_bail};
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use scandal::plan::Plan;

use crate::registry::{VortexLayoutLowerer, VortexLowerCx};

pub(crate) use pruner::FileZoneMaps;
pub use pruner::VortexZonePruner;

pub use source::{VortexFileZoneSource, VortexZoneSource};

/// `VortexLayoutLowerer` for Vortex `ZonedLayout` (`vortex.zoned`).
#[derive(Debug, Default)]
pub struct ZonedLowerer;

impl VortexLayoutLowerer for ZonedLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::zoned()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = cx.shared_state().get_or_try_slot(layout, 0)? else {
            vortex_bail!("ZonedLayout missing data child slot 0");
        };
        let data = cx.lower(&data_layout)?;
        if cx.should_skip_zone_evidence() {
            return Ok(data);
        }

        let Some(source) = VortexZoneSource::for_layout(layout, cx)? else {
            return Ok(data);
        };
        if data.row_domain().exact_rows() != Some(source.row_count()) {
            return Ok(data);
        }
        Ok(Arc::new(Plan::zoned(data, Arc::new(source))))
    }
}

/// `VortexLayoutLowerer` for legacy Vortex stats layouts (`vortex.stats`).
#[derive(Debug, Default)]
pub struct LegacyStatsLowerer;

impl VortexLayoutLowerer for LegacyStatsLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::stats()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = cx.shared_state().get_or_try_slot(layout, 0)? else {
            vortex_bail!("LegacyStatsLayout missing data child slot 0");
        };
        cx.lower(&data_layout)
    }
}

pub(super) fn decode_flat_stats_handle(
    sl: &LayoutRef,
    flat: &FlatLayout,
    handle: BufferHandle,
    session: &VortexSession,
) -> VortexResult<StructArray> {
    // Detach the tiny `zones_0` buffer from any scheduler `SegmentBudget` /
    // host memory accountant reservation so `VortexFileNode::zone_stats` can
    // safely cache decoded statistics across queries.
    let handle = match handle.as_host_opt() {
        Some(host) => BufferHandle::new_host(host.detach()),
        None => handle,
    };
    let nzones = usize::try_from(sl.row_count()).unwrap_or(0);
    let parts = match flat.array_tree() {
        Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
        None => SerializedArray::try_from(handle)?,
    };
    let arr = parts.decode(sl.dtype(), nzones, flat.array_ctx(), session)?;
    let mut exec_ctx = session.create_execution_ctx();
    arr.execute::<StructArray>(&mut exec_ctx)
}
