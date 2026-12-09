//! `EvidenceSource`, file-level 0-I/O aggregate pushdown, and per-zone `ZonedLayout` pruning for Vortex.

mod extract;
mod pruner;
mod source;
#[cfg(test)]
mod tests;

use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;

use rustc_hash::FxHashMap;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::serde::SerializedArray;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::SegmentSpec;
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use scandal::io::{
    ByteRead, ObjectId, Priority, ReadBatch, ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use scandal::plan::{IoCx, Plan};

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

        let Some(zoned) = layout.as_opt::<Zoned>() else {
            vortex_bail!(
                "expected vortex.zoned layout, got `{}`",
                layout.encoding_id()
            );
        };
        let Some(zone_map_spec) = zoned.zone_maps().first() else {
            return Ok(data);
        };
        let Ok(zone_len) = u64::try_from(zone_map_spec.zone_len()) else {
            return Ok(data);
        };
        if zone_len == 0 {
            return Ok(data);
        }
        let aggregate_fns = Arc::clone(zone_map_spec.aggregate_fns());
        let row_count = data.row_count();
        let stats_layout = cx.shared_state().get_or_try_slot(layout, 1)?;
        let zone_base_idx = compute_zone_base_idx(cx.row_window(), zone_len, layout.row_count());

        let evidence = Arc::new(VortexZoneSource::new(
            zone_len,
            row_count,
            layout.row_count(),
            data_layout.dtype().clone(),
            aggregate_fns,
            zone_base_idx,
            stats_layout,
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
        let Some(data_layout) = cx.shared_state().get_or_try_slot(layout, 0)? else {
            vortex_bail!("LegacyStatsLayout missing data child slot 0");
        };
        cx.lower(&data_layout)
    }
}

fn compute_zone_base_idx(
    row_window: Option<std::ops::Range<u64>>,
    zone_len: u64,
    full_rows: u64,
) -> Option<usize> {
    match row_window {
        None => Some(0usize),
        Some(win)
            if win.start % zone_len == 0 && (win.end == full_rows || win.end % zone_len == 0) =>
        {
            usize::try_from(win.start / zone_len).ok()
        }
        Some(_) => None,
    }
}

pub(super) fn decode_flat_stats_handle(
    sl: &LayoutRef,
    flat: &FlatLayout,
    handle: BufferHandle,
    session: &VortexSession,
) -> VortexResult<StructArray> {
    let nzones = usize::try_from(sl.row_count()).unwrap_or(0);
    let parts = match flat.array_tree() {
        Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
        None => SerializedArray::try_from(handle)?,
    };
    let arr = parts.decode(sl.dtype(), nzones, flat.array_ctx(), session)?;
    let mut exec_ctx = session.create_execution_ctx();
    arr.execute::<StructArray>(&mut exec_ctx)
}

pub(super) fn stage_zone_read_batch(
    io: &mut IoCx<'_>,
    target: ReadTarget,
    retain: bool,
) -> ReadBatch {
    let mut b = ReadBatchBuilder::with_capacity(1);
    if retain {
        b.add_fetch_retained(target, true);
    } else {
        b.add_fetch(target);
    }
    let batch = b.submit_into(io.session_mut(), Priority::Pioneer);
    io.flush();
    batch
}

pub(super) async fn await_zone_read_batch(batch: ReadBatch) -> VortexResult<BufferHandle> {
    poll_fn(|cx| {
        loop {
            match batch.poll() {
                ReadBatchStep::Ready(Ok(mut bufs)) => {
                    return match bufs.pop() {
                        Some(h) => Poll::Ready(Ok(h)),
                        None => Poll::Ready(Err(vortex_err!("empty zone ReadBatch"))),
                    };
                }
                ReadBatchStep::Ready(Err(err)) => return Poll::Ready(Err(vortex_err!("{err}"))),
                ReadBatchStep::Blocked(waiter) => {
                    if waiter.register(cx.waker().clone()) {
                        continue;
                    }
                    return Poll::Pending;
                }
            }
        }
    })
    .await
}

pub(super) async fn resolve_preloaded_or_fetch_segment(
    raw_id: u32,
    preloaded: &FxHashMap<u32, BufferHandle>,
    segment_map: &[SegmentSpec],
    object_id: ObjectId,
    io: &mut IoCx<'_>,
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
