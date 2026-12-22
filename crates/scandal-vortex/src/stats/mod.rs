//! `ZoneSource`, file-level 0-I/O aggregate pushdown, and per-zone `ZonedLayout` pruning for Vortex.

pub(crate) mod extract;
mod pruner;
mod source;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::serde::SerializedArray;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::SegmentSpec;
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use scandal::io::{ByteRead, FetchPriority, FormatBatch, ObjectId, ReadBatchBuilder, ReadTarget};
use scandal::plan::{IoContext, Plan};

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

pub(super) fn stage_zone_read_batch<'s>(
    io: &mut IoContext<'s>,
    target: ReadTarget,
    retain: bool,
) -> FormatBatch<'s> {
    let mut b = ReadBatchBuilder::with_capacity(1);
    b.add_fetch_retained(target, retain);
    io.submit_batch(b, FetchPriority::Pioneer)
}

pub(super) async fn await_zone_read_batch(batch: FormatBatch<'_>) -> VortexResult<BufferHandle> {
    batch
        .wait()
        .await?
        .pop()
        .ok_or_else(|| vortex_err!("empty zone FormatBatch"))
}

pub(super) async fn resolve_preloaded_or_fetch_segment(
    raw_id: u32,
    preloaded: &FxHashMap<u32, BufferHandle>,
    segment_map: &[SegmentSpec],
    object_id: ObjectId,
    io: &mut IoContext<'_>,
) -> VortexResult<Option<BufferHandle>> {
    if let Some(pre) = preloaded.get(&raw_id) {
        return Ok(Some(pre.clone()));
    }
    let Some(spec) = usize::try_from(raw_id)
        .ok()
        .and_then(|idx| segment_map.get(idx))
    else {
        return Ok(None);
    };
    let target = ReadTarget::new(
        object_id,
        ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
    );
    await_zone_read_batch(stage_zone_read_batch(io, target, false))
        .await
        .map(Some)
}
