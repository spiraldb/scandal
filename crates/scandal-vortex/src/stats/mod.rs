//! `EvidenceSource`, file-level 0-I/O aggregate pushdown, and per-zone `ZonedLayout` pruning for Vortex.

mod extract;
mod pruner;
mod source;
#[cfg(test)]
mod tests;

use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;

use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Field, FieldName, FieldPath};
use vortex_array::serde::SerializedArray;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::SegmentSpec;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::file_stats::{AggregateStats, FileStats, FileStatsLayout, FileStatsTable};
use vortex_layout::layouts::flat::FlatLayout;
use vortex_layout::layouts::struct_::Struct;
use vortex_layout::layouts::variant::Variant;
use vortex_layout::layouts::zoned::{ZoneMapSpec, Zoned};
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use scandal::io::{
    ByteRead, ObjectId, Priority, ReadBatch, ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use scandal::plan::{IoCx, Plan};

use crate::registry::{VortexLayoutLowerer, VortexLowerCx, VortexSharedState};

pub use pruner::VortexZonePruner;
pub use source::{VortexFileStatsSource, VortexFileZoneSource, VortexZoneSource};

/// `VortexLayoutLowerer` for Vortex `ZonedLayout` (`vortex.zoned`).
#[derive(Debug, Default)]
pub struct ZonedLowerer;

impl VortexLayoutLowerer for ZonedLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::zoned()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        lower_zoned_layout(layout, cx)
    }
}

/// `VortexLayoutLowerer` for multi-zone-map Vortex `ZonedLayout` (`vortex.zoned.v2`).
///
/// Iterates over all readable `zone_maps()` (`slots 1..=K`), layering whole-column zone maps
/// (`zone_len >= row_count`) outside fine-grained zone maps (`zone_len < row_count`) as nested
/// [`Plan::Indexed`] wrappers.
#[derive(Debug, Default)]
pub struct ZonedV2Lowerer;

impl VortexLayoutLowerer for ZonedV2Lowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::zoned_v2()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        lower_zoned_layout(layout, cx)
    }
}

fn lower_zoned_layout(layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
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

    // Collect all readable zone maps paired with their child slot (`idx + 1`), sorted by
    // `zone_len` ascending so fine-grained zone maps wrap `data` directly (innermost) and
    // coarser / whole-column zone maps wrap outside them (outermost).
    let mut specs: Vec<(usize, u64, &ZoneMapSpec)> = zoned
        .zone_maps()
        .iter()
        .enumerate()
        .filter(|(_, zm)| !zm.aggregate_fns().is_empty())
        .filter_map(|(idx, zm)| {
            let zl = u64::try_from(zm.zone_len()).ok()?;
            (zl > 0).then_some((idx + 1, zl, zm))
        })
        .collect();
    if specs.is_empty() {
        return Ok(data);
    }
    specs.sort_by_key(|&(_, zl, _)| zl);

    let full_rows = layout.row_count();
    let row_count = data.row_count();
    let row_window = cx.row_window();
    let mut plan = data;

    for (slot_idx, zone_len, zone_map_spec) in specs {
        let aggregate_fns = Arc::clone(zone_map_spec.aggregate_fns());
        let stats_layout = cx.shared_state().get_or_try_slot(layout, slot_idx)?;
        let zone_base_idx = compute_zone_base_idx(row_window.clone(), zone_len, full_rows);
        let is_whole_col_subwindow =
            zone_base_idx.is_none() && full_rows > 0 && zone_len >= full_rows && row_count < full_rows;

        let evidence = Arc::new(VortexZoneSource::new(
            zone_len,
            row_count,
            full_rows,
            data_layout.dtype().clone(),
            aggregate_fns,
            zone_base_idx,
            is_whole_col_subwindow,
            stats_layout,
            Arc::clone(cx.segment_map()),
            cx.object_id(),
            Arc::clone(cx.shared_state()),
            cx.session().clone(),
        ));

        plan = Arc::new(Plan::Indexed {
            data: plan,
            evidence,
        });
    }

    Ok(plan)
}

/// `VortexLayoutLowerer` for segment-backed Vortex `FileStatsLayout` (`vortex.file_stats`).
///
/// Unwraps slot 0 (data layout) and attaches a file/subtree-level [`VortexFileStatsSource`]
/// supporting top-level, nested struct, and shredded `VariantGet` statistics plus 0-I/O
/// whole-file `COUNT`/`MIN`/`MAX`/`SUM` pushdown.
#[derive(Debug, Default)]
pub struct FileStatsLowerer;

impl VortexLayoutLowerer for FileStatsLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::file_stats()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        let Some(data_layout) = cx.shared_state().get_or_try_slot(layout, 0)? else {
            vortex_bail!("FileStatsLayout missing data child slot 0");
        };
        let data = cx.lower(&data_layout)?;
        if cx.should_skip_zone_evidence() {
            return Ok(data);
        }
        let Some(file_stats) = layout.as_opt::<FileStats>() else {
            vortex_bail!(
                "expected vortex.file_stats layout, got `{}`",
                layout.encoding_id()
            );
        };
        let full_rows = layout.row_count();
        let row_count = data.row_count();
        let is_full_range = cx
            .row_window()
            .is_none_or(|w| w.start == 0 && w.end >= full_rows);
        // When lowering a single-zone sub-window of a multi-zone file, per-column `Zoned` /
        // `VortexWindowZoneStats` evidence already covers every column; wrapping every sub-window
        // in the whole-file `FileStatsLayout` adds redundant proof overhead without tightening bounds.
        if !is_full_range && matches!(data.as_ref(), Plan::Struct { .. }) {
            return Ok(data);
        }
        let evidence = Arc::new(VortexFileStatsSource::new(
            Arc::clone(layout),
            file_stats.stats_segment(),
            row_count,
            full_rows,
            is_full_range,
            Arc::clone(cx.segment_map()),
            cx.object_id(),
            Arc::clone(cx.shared_state()),
            cx.session().clone(),
        ));
        Ok(Arc::new(Plan::Indexed { data, evidence }))
    }
}

/// Unwraps any outer `vortex.file_stats` wrapper layouts to return the underlying data layout.
pub(crate) fn unwrap_file_stats_layout(layout: &LayoutRef) -> VortexResult<LayoutRef> {
    let mut cur = Arc::clone(layout);
    while cur.encoding_id() == crate::layout_ids::file_stats() {
        let Some(child) = cur.slot(0)? else {
            vortex_bail!("FileStatsLayout missing data child slot 0");
        };
        cur = child;
    }
    Ok(cur)
}

/// Selects the finest-grained readable `(slot_idx, zone_len, &ZoneMapSpec)` from a `ZonedLayout`.
pub(crate) fn finest_readable_zone_map(
    zoned: &vortex_layout::layouts::zoned::ZonedLayout,
) -> Option<(usize, u64, &ZoneMapSpec)> {
    zoned
        .zone_maps()
        .iter()
        .enumerate()
        .filter(|(_, zm)| !zm.aggregate_fns().is_empty())
        .filter_map(|(idx, zm)| {
            let zl = u64::try_from(zm.zone_len()).ok()?;
            (zl > 0).then_some((idx + 1, zl, zm))
        })
        .min_by_key(|&(_, zl, _)| zl)
}

/// Decodes (and caches in `shared_state`) the [`FileStatsTable`] segment of a [`FileStatsLayout`]
/// completely sans-IO through `preloaded` tail buffers or `io`.
pub(crate) async fn read_file_stats_table_sans_io(
    file_stats: &FileStatsLayout,
    segment_map: &[SegmentSpec],
    preloaded: Option<&FxHashMap<u32, BufferHandle>>,
    shared_state: Option<&VortexSharedState>,
    object_id: ObjectId,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<Option<Arc<FileStatsTable>>> {
    let raw_id = *file_stats.stats_segment();
    if let Some(st) = shared_state
        && let Some(cached) = st.get_decoded_file_stats_for_object(object_id, raw_id)
    {
        return Ok(Some(cached));
    }
    let handle = if let Some(st) = shared_state
        && let Some(pre) = st.get_preloaded_for_object(object_id, raw_id)
    {
        Some(pre)
    } else if let Some(pre_map) = preloaded
        && let Some(pre) = pre_map.get(&raw_id)
    {
        Some(pre.clone())
    } else {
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
        Some(await_zone_read_batch(stage_zone_read_batch(io, target, true)).await?)
    };
    let Some(handle) = handle else {
        return Ok(None);
    };
    let host = handle
        .as_host_opt()
        .cloned()
        .ok_or_else(|| vortex_err!("expected host buffer for FileStatsLayout segment {raw_id}"))?;
    let table = Arc::new(FileStatsTable::decode_segment(
        host.as_ref(),
        file_stats.dtype(),
        session,
    )?);
    if let Some(st) = shared_state {
        st.insert_decoded_file_stats_for_object(object_id, raw_id, Arc::clone(&table));
    }
    Ok(Some(table))
}

/// Sans-IO equivalent of [`vortex_layout::layouts::file_stats::resolve_layout_field_stats`]:
/// resolves `(AggregateStats, DType)` for `path` from any [`FileStatsLayout`] nodes beneath
/// `layout`, descending through `FileStats`, `Chunked` (merging partials), complete `Variant`
/// (`slot(2)` = `shredded`), and `Struct` (`slot(idx + 1)`).
#[expect(clippy::too_many_arguments)]
pub(crate) async fn resolve_layout_field_stats_sans_io(
    layout: &LayoutRef,
    path: &FieldPath,
    segment_map: &[SegmentSpec],
    preloaded: Option<&FxHashMap<u32, BufferHandle>>,
    shared_state: Option<&VortexSharedState>,
    object_id: ObjectId,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<Option<(AggregateStats, DType)>> {
    let mut parts = Vec::with_capacity(path.parts().len());
    for part in path.parts() {
        let Field::Name(name) = part else {
            return Ok(None);
        };
        parts.push(name.clone());
    }
    resolve_in_layout_sans_io(
        layout,
        &parts,
        segment_map,
        preloaded,
        shared_state,
        object_id,
        session,
        io,
    )
    .await
}

#[expect(clippy::too_many_arguments)]
fn resolve_in_layout_sans_io<'a>(
    layout: &'a LayoutRef,
    parts: &'a [FieldName],
    segment_map: &'a [SegmentSpec],
    preloaded: Option<&'a FxHashMap<u32, BufferHandle>>,
    shared_state: Option<&'a VortexSharedState>,
    object_id: ObjectId,
    session: &'a VortexSession,
    io: &'a mut IoCx<'_>,
) -> BoxFuture<'a, VortexResult<Option<(AggregateStats, DType)>>> {
    Box::pin(async move {
        if layout.row_count() == 0 {
            return Ok(None);
        }
        if let Some(file_stats) = layout.as_opt::<FileStats>() {
            if let Some(table) = read_file_stats_table_sans_io(
                file_stats,
                segment_map,
                preloaded,
                shared_state,
                object_id,
                session,
                io,
            )
            .await?
            {
                let mut rel_path = FieldPath::root();
                for name in parts {
                    rel_path = rel_path.push(name.clone());
                }
                if let Some((aggs, dt)) = table.get_by_path(&rel_path) {
                    return Ok(Some((aggs.clone(), dt.clone())));
                }
            }
            let child = file_stats.child()?;
            return resolve_in_layout_sans_io(
                &child,
                parts,
                segment_map,
                preloaded,
                shared_state,
                object_id,
                session,
                io,
            )
            .await;
        }
        if layout.is::<Chunked>() {
            let mut merged: Option<(AggregateStats, DType)> = None;
            for child in layout.children()? {
                if child.row_count() == 0 {
                    continue;
                }
                let Some((child_stats, child_dtype)) = resolve_in_layout_sans_io(
                    &child,
                    parts,
                    segment_map,
                    preloaded,
                    shared_state,
                    object_id,
                    session,
                    io,
                )
                .await?
                else {
                    return Ok(None);
                };
                merged = match merged {
                    None => Some((child_stats, child_dtype)),
                    Some((acc_stats, acc_dtype)) => {
                        if acc_dtype != child_dtype {
                            return Ok(None);
                        }
                        let combined = acc_stats.merge_partials(&child_stats, &acc_dtype)?;
                        Some((combined, acc_dtype))
                    }
                };
            }
            return Ok(merged);
        }
        if let Some(variant) = layout.as_opt::<Variant>() {
            if !variant.is_complete() {
                return Ok(None);
            }
            let Some(shredded) = variant.slot(2)? else {
                return Ok(None);
            };
            return resolve_in_layout_sans_io(
                &shredded,
                parts,
                segment_map,
                preloaded,
                shared_state,
                object_id,
                session,
                io,
            )
            .await;
        }
        let Some((first, rest)) = parts.split_first() else {
            return Ok(None);
        };
        let Some(st) = layout.as_opt::<Struct>() else {
            return Ok(None);
        };
        let Some(idx) = st.struct_fields().find(first.as_ref()) else {
            return Ok(None);
        };
        let Some(child) = st.slot(idx + 1)? else {
            return Ok(None);
        };
        resolve_in_layout_sans_io(
            &child,
            rest,
            segment_map,
            preloaded,
            shared_state,
            object_id,
            session,
            io,
        )
        .await
    })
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
